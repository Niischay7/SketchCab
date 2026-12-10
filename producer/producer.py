#!/usr/bin/env python3
"""Replay taxi trips to taxi.raw with deliberate duplicates and delayed events.

    python3 producer/producer.py [--set producer_rate=500] [--set num_events=2000] ...

Needs the broker and topics up (scripts/kafka_start.sh, scripts/topics.py).

Schedule: original event i is due at start + i / producer_rate (event-time order). Each original is
  - delayed with probability delayed_event_rate: held in a heap for 1..max_delay_seconds of real time,
    then sent (its producer_ts_ms is the actual send time, its event_time is unchanged);
  - duplicated with probability duplicate_rate: the same event (same event_id) is sent again
    DUP_GAP seconds after the original was actually sent.
Duplicates and delayed events are drawn independently; a duplicate is never itself delayed.

Rate: "actual rate" = messages sent during the main phase / main-phase seconds. The main phase runs
from the first send until the last original event has been dispatched; anything still waiting in the
heap is drained afterwards (reported separately), and startup and the final flush are not counted.

key_mode=pickup_zone keys by pickup_zone; key_mode=none sends no key and assigns partitions
round-robin explicitly (librdkafka's own default for null keys is random).

Writes results/<run_id>/producer_stats.json and producer_truth.csv (one row per message sent).
"""
import csv
import heapq
import json
import os
import random
import sys
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import pandas as pd  # noqa: E402
from confluent_kafka import KafkaException, Producer  # noqa: E402
from confluent_kafka.admin import AdminClient  # noqa: E402

from common.config import ConfigError, load_config  # noqa: E402
from common.data import load_trips  # noqa: E402

SLICE_S = 0.01              # send whatever is due every 10 ms instead of sleeping after each message
PROGRESS_S = 5.0
TIME_FORMAT = "%Y-%m-%dT%H:%M:%S"
DUP_GAP = (0.5, 5.0)        # a duplicate follows its original by this many seconds (uniform)
SEED = 42                   # fixed so a run can be repeated


def build_events(trips):
    """One dict per trip, fields in taxi.raw order. producer_ts_ms is filled in when sent."""
    def whole(col):  # 1.0 -> 1, missing -> <NA>
        return pd.to_numeric(trips[col], errors="coerce").round().astype("Int64")

    events = pd.DataFrame({
        "event_id": trips["event_id"],
        "event_time": trips["pickup_datetime"].dt.strftime(TIME_FORMAT),
        "pickup_zone": trips["PULocationID"],
        "dropoff_zone": trips["DOLocationID"],
        "trip_distance": trips["trip_distance"],
        "fare_amount": trips["fare_amount"],
        "passenger_count": whole("passenger_count"),
        "payment_type": whole("payment_type"),
        "producer_ts_ms": None,
        "dropoff_time": trips["dropoff_datetime"].dt.strftime(TIME_FORMAT),
    }).astype(object)
    return events.where(events.notna(), None).to_dict("records")  # NaN / <NA> -> null


def write_outputs(out_dir, stats, truth):
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "producer_stats.json").write_text(json.dumps(stats, indent=2) + "\n")
    with open(out_dir / "producer_truth.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["event_id", "is_duplicate", "delay_s", "send_ts_ms"])
        w.writerows(truth)


def write_interim(out_dir, run_id, rate, sent, start, now, counts):
    """Running totals while the producer is still sending, so a consumer can read producer_eps during the run.
    Replaced by the final producer_stats.json (with "final": true) when the producer finishes."""
    out_dir.mkdir(parents=True, exist_ok=True)
    stats = {"run_id": run_id, "requested_rate": rate, "actual_rate": round(sent / max(now - start, 1e-9), 1),
             "total_sent": sent, "duplicates_sent": counts["duplicates"], "final": False,
             "updated_ts_ms": int(time.time() * 1000)}
    tmp = out_dir / "producer_stats.json.tmp"
    tmp.write_text(json.dumps(stats, indent=2) + "\n")
    os.replace(tmp, out_dir / "producer_stats.json")


def main():
    cfg = load_config()
    topic, rate = cfg.topics.raw, cfg.producer_rate
    use_key = cfg.key_mode == "pickup_zone"
    out_dir = Path(cfg.results_dir)
    out_dir = (out_dir if out_dir.is_absolute() else ROOT / out_dir) / cfg.run_id

    # Check the topic exists (a metadata request for a missing topic would auto-create it with 1 partition).
    # v4 only: the broker listens on 127.0.0.1, but "localhost" also resolves to ::1 and the client
    # sometimes stalls for seconds (up to 20 s seen) before its first delivery on the IPv6 address.
    conf = {"bootstrap.servers": cfg.bootstrap_servers, "log_level": 0, "broker.address.family": "v4"}
    try:
        topics = AdminClient(conf).list_topics(timeout=10).topics
    except KafkaException:
        sys.exit(f"ERROR: cannot reach Kafka at {cfg.bootstrap_servers}. Start it with scripts/kafka_start.sh")
    if topic not in topics:
        sys.exit(f"ERROR: topic {topic} does not exist. Create it with scripts/topics.py")
    n_partitions = len(topics[topic].partitions)

    trips = load_trips(cfg.data_path, cfg.num_events)
    events = build_events(trips)
    total = len(events)
    if total == 0:
        sys.exit("ERROR: no events to send (check data_path and the cleaning rules)")
    print(f"loaded {total} events ({trips.attrs['rows_read']} rows read, {trips.attrs['rows_clean']} clean); "
          f"topic {topic} has {n_partitions} partitions; key={'pickup_zone' if use_key else 'none (round-robin)'}; "
          f"rate={rate}/s; duplicates {cfg.duplicate_rate:.0%}, delayed {cfg.delayed_event_rate:.0%} "
          f"(1-{cfg.max_delay_seconds}s); run_id={cfg.run_id}")

    rng = random.Random(SEED)
    producer = Producer({**conf, "linger.ms": 5})
    per_partition, failed = Counter(), []

    def on_delivery(err, msg):
        if err:
            failed.append(err)
        else:
            per_partition[msg.partition()] += 1

    truth = []                     # (event_id, is_duplicate, delay_s, send_ts_ms), in send order
    counts = {"originals": 0, "duplicates": 0, "delayed": 0}
    rr = 0                         # round-robin counter for key_mode=none

    def send(event, is_duplicate, delay_s):
        nonlocal rr
        ts = int(time.time() * 1000)
        event["producer_ts_ms"] = ts
        value = json.dumps(event, separators=(",", ":")).encode()
        key = str(event["pickup_zone"]).encode() if use_key else None
        part = -1 if use_key else rr % n_partitions   # -1 = let the client pick (by key hash)
        rr += 0 if use_key else 1
        while True:
            try:
                producer.produce(topic, key=key, value=value, partition=part, on_delivery=on_delivery)
                break
            except BufferError:  # local queue full: let the client drain it, then retry
                producer.poll(0.2)
        truth.append((event["event_id"], int(is_duplicate), round(delay_s, 3), ts))
        counts["duplicates" if is_duplicate else "originals"] += 1
        if delay_s > 0 and not is_duplicate:
            counts["delayed"] += 1

    heap, seq = [], 0              # (release_time, seq, event_index, is_duplicate, delay_s)

    def push(release, idx, is_duplicate, delay_s):
        nonlocal seq
        seq += 1
        heapq.heappush(heap, (release, seq, idx, is_duplicate, delay_s))

    def sent_total():
        return counts["originals"] + counts["duplicates"]

    dispatched, interrupted = 0, False
    start = time.perf_counter()
    main_end, main_messages = None, 0
    next_report, last_report_sent = start + PROGRESS_S, 0
    try:
        while dispatched < total or heap:
            now = time.perf_counter()
            # 1. originals that are due on the schedule
            due = min(total, int((now - start) * rate) + 1)
            while dispatched < due:
                idx, scheduled = dispatched, start + dispatched / rate
                if rng.random() < cfg.delayed_event_rate:
                    delay = rng.uniform(min(1.0, cfg.max_delay_seconds), cfg.max_delay_seconds)
                    push(scheduled + delay, idx, False, delay)   # held back; sent when released
                else:
                    send(events[idx], False, 0.0)
                    if rng.random() < cfg.duplicate_rate:
                        push(time.perf_counter() + rng.uniform(*DUP_GAP), idx, True, 0.0)
                dispatched += 1
            if dispatched == total and main_end is None:
                main_end, main_messages = time.perf_counter(), sent_total()
            # 2. delayed events and duplicates whose time has come
            while heap and heap[0][0] <= now:
                _, _, idx, is_duplicate, delay = heapq.heappop(heap)
                send(events[idx], is_duplicate, delay)
                if not is_duplicate and rng.random() < cfg.duplicate_rate:
                    push(time.perf_counter() + rng.uniform(*DUP_GAP), idx, True, 0.0)
            producer.poll(0)
            if now >= next_report:
                print(f"t={now - start:6.1f}s  originals {dispatched}/{total}  sent={sent_total()} "
                      f"(dup {counts['duplicates']}, delayed {counts['delayed']})  pending={len(heap)}  "
                      f"delivered={sum(per_partition.values())}  "
                      f"current={(sent_total() - last_report_sent) / PROGRESS_S:.0f}/s")
                next_report, last_report_sent = next_report + PROGRESS_S, sent_total()
                if main_end is None:                             # main phase still running: publish the rate so far
                    write_interim(out_dir, cfg.run_id, rate, sent_total(), start, now, counts)
            time.sleep(SLICE_S)
    except KeyboardInterrupt:
        interrupted = True
        print("\ninterrupted, flushing ...")
    end = time.perf_counter()
    if main_end is None:           # interrupted before all originals were dispatched
        main_end, main_messages = end, sent_total()
    producer.flush(30)

    delivered = sum(per_partition.values())
    main_seconds = max(main_end - start, 1e-9)
    actual_rate = main_messages / main_seconds
    skew = max(per_partition.values()) / delivered if delivered else 0.0
    stats = {
        "run_id": cfg.run_id,
        "requested_rate": rate,
        "actual_rate": round(actual_rate, 1),
        "total_sent": sent_total(),
        "duplicates_sent": counts["duplicates"],
        "delayed_sent": counts["delayed"],
        "messages_per_partition": {str(p): per_partition[p] for p in range(n_partitions)},
        "skew": round(skew, 4),
        "originals_sent": counts["originals"],
        "events_in_input": total,
        "key_mode": cfg.key_mode,
        "partitions": n_partitions,
        "duplicate_rate": cfg.duplicate_rate,
        "delayed_event_rate": cfg.delayed_event_rate,
        "max_delay_seconds": cfg.max_delay_seconds,
        "main_phase_seconds": round(main_seconds, 3),
        "main_phase_messages": main_messages,
        "drain_seconds": round(end - main_end, 3),
        "delivered": delivered,
        "failed": len(failed),
        "interrupted": interrupted,
        "final": True,
        "seed": SEED,
    }
    write_outputs(out_dir, stats, truth)
    print(f"done: {sent_total()} messages ({counts['duplicates']} duplicates, {counts['delayed']} delayed); "
          f"main phase {main_seconds:.2f}s = {actual_rate:.1f} messages/s (requested {rate}/s); "
          f"drain {end - main_end:.1f}s; skew {skew:.3f}; delivered {delivered}, failed {len(failed)}")
    print(f"wrote {out_dir / 'producer_stats.json'} and producer_truth.csv")
    if failed:
        sys.exit(f"ERROR: {len(failed)} deliveries failed, first: {failed[0]}")


if __name__ == "__main__":
    try:
        main()
    except FileNotFoundError as e:
        sys.exit(f"ERROR: {e}. Set data_path in config.yaml (see scripts/check_prereqs.sh)")
    except (ConfigError, ValueError) as e:
        sys.exit(f"ERROR: {e}")
