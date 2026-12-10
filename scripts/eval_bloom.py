#!/usr/bin/env python3
"""Evaluate Stage 1's bloom_seen_before flag against ground truth.

    python3 scripts/eval_bloom.py [--set run_id=P3-medium] ...

Reads taxi.clean from the beginning with a plain Kafka consumer (no Spark) and
results/<run_id>/producer_truth.csv. A "real" duplicate is the second or later time an event_id shows up:
    TP = real duplicate, flagged     FN = real duplicate, not flagged   (Bloom filters should give none)
    FP = new event, flagged          TN = new event, not flagged
    FP rate = FP / (FP + TN)         FN rate = FN / (FN + TP)

"Shows up" is judged two ways:
  arrival (primary): order in which Stage 1 processed them (stage1_ts_ms, then partition/offset). This is
      what the filter can see, so FP/FN here are the filter's own.
  send (secondary): order in which the producer sent them (producer_truth.csv). It differs from arrival only
      when a duplicate overtakes its original, e.g. key_mode=none (they sit in different partitions).
Clean records are matched to truth rows by (event_id, producer_ts_ms). Records with no truth row (for example
hand-injected test events) are skipped; a record that appears twice in taxi.clean (Stage 1 replayed a batch
after a restart) is evaluated once. m, k and the inserted count come from results/<run_id>/stage1_stats.json.

Writes results/<run_id>/bloom_eval.json.
"""
import csv
import json
import math
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from confluent_kafka import Consumer, KafkaException, TopicPartition, OFFSET_BEGINNING  # noqa: E402

from common.config import ConfigError, load_config  # noqa: E402

READ_TIMEOUT_S = 120
PRINT_EXAMPLES, SAVE_EXAMPLES = 10, 50


def read_clean(cfg):
    """All records of taxi.clean as dicts, read up to the end offsets seen at start."""
    conf = {"bootstrap.servers": cfg.bootstrap_servers, "group.id": "eval-bloom", "enable.auto.commit": False,
            "log_level": 0, "broker.address.family": "v4"}
    c = Consumer(conf)
    try:
        topics = c.list_topics(timeout=10).topics     # no topic argument: must not auto-create the topic
    except KafkaException:
        sys.exit(f"ERROR: cannot reach Kafka at {cfg.bootstrap_servers}. Start it with scripts/kafka_start.sh")
    topic = cfg.topics.clean
    if topic not in topics:
        sys.exit(f"ERROR: topic {topic} does not exist")
    parts = sorted(topics[topic].partitions)
    todo, pos = {}, {}
    for p in parts:
        low, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        if high > low:
            todo[p] = high
    c.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in parts])
    records, deadline = [], time.time() + READ_TIMEOUT_S
    while any(pos.get(p, -1) < high - 1 for p, high in todo.items()):
        if time.time() > deadline:
            sys.exit(f"ERROR: timed out reading {topic} (got {len(records)} records)")
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        pos[m.partition()] = m.offset()
        try:
            v = json.loads(m.value())
        except ValueError:
            continue
        v["_partition"], v["_offset"] = m.partition(), m.offset()
        records.append(v)
    c.close()
    return records, len(parts)


def confusion(rows, is_dup_key):
    """rows: dicts with 'flagged' plus the label under is_dup_key. Returns counts and rates."""
    tp = sum(1 for r in rows if r[is_dup_key] and r["flagged"])
    fn = sum(1 for r in rows if r[is_dup_key] and not r["flagged"])
    fp = sum(1 for r in rows if not r[is_dup_key] and r["flagged"])
    tn = sum(1 for r in rows if not r[is_dup_key] and not r["flagged"])
    return {"TP": tp, "FP": fp, "TN": tn, "FN": fn,
            "new_events": fp + tn, "real_duplicates": tp + fn,
            "fp_rate": fp / (fp + tn) if fp + tn else None,
            "fn_rate": fn / (fn + tp) if fn + tp else None}


def expected_fp_over_run(rows, m, k):
    """Mean expected FP rate over the run's new events. The filter fills as events arrive, so this is lower than
    the end-of-run rate. It mirrors Stage 1: the inserted count only grows for events that were not flagged."""
    n, total, new = 0, 0.0, 0
    for r in rows:                                   # arrival order
        if not r["dup_arrival"]:
            total += (1 - math.exp(-k * n / m)) ** k
            new += 1
        if not r["flagged"]:
            n += 1
    return total / new if new else None


def pct(x):
    return "n/a" if x is None else f"{100 * x:.3f}%"


def main():
    cfg = load_config()
    out_dir = Path(cfg.results_dir)
    out_dir = (out_dir if out_dir.is_absolute() else ROOT / out_dir) / cfg.run_id
    truth_path, stats_path = out_dir / "producer_truth.csv", out_dir / "stage1_stats.json"
    if not truth_path.exists():
        sys.exit(f"ERROR: {truth_path} not found. Run the producer with the same run_id first")

    # ---- ground truth in producer send order ----
    with open(truth_path, newline="") as f:
        truth = [(r["event_id"], int(r["is_duplicate"]), int(r["send_ts_ms"])) for r in csv.DictReader(f)]
    seen, send_dup, send_flag = set(), {}, {}
    for eid, flag, ts in sorted(truth, key=lambda t: t[2]):    # stable: ties keep file order
        send_dup[(eid, ts)] = eid in seen
        send_flag[(eid, ts)] = flag
        seen.add(eid)

    # ---- taxi.clean ----
    records, n_parts = read_clean(cfg)
    first_copy = {}
    for r in records:
        key = (r.get("event_id"), r.get("producer_ts_ms"))
        order = (r.get("stage1_ts_ms", 0), r["_partition"], r["_offset"])
        if key not in first_copy or order < first_copy[key][0]:
            first_copy[key] = (order, r)
    replayed = len(records) - len(first_copy)
    matched = [(o, r) for k, (o, r) in first_copy.items() if k in send_dup]
    not_in_truth = len(first_copy) - len(matched)
    matched.sort(key=lambda x: x[0])                           # arrival order at Stage 1

    rows, seen_arrival = [], set()
    for _, r in matched:
        key = (r["event_id"], r["producer_ts_ms"])
        rows.append({"event_id": r["event_id"], "flagged": bool(r.get("bloom_seen_before")),
                     "dup_arrival": r["event_id"] in seen_arrival, "dup_send": send_dup[key],
                     "partition": r["_partition"], "offset": r["_offset"],
                     "stage1_ts_ms": r.get("stage1_ts_ms"), "producer_ts_ms": r["producer_ts_ms"]})
        seen_arrival.add(r["event_id"])
    by_arrival, by_send = confusion(rows, "dup_arrival"), confusion(rows, "dup_send")
    order_disagreements = sum(1 for r in rows if r["dup_arrival"] != r["dup_send"])
    flag_mismatch = sum(1 for r in rows if r["dup_send"] != bool(send_flag[(r["event_id"], r["producer_ts_ms"])]))
    fp_examples = [r for r in rows if r["flagged"] and not r["dup_arrival"]]

    bloom = None
    if stats_path.exists():
        bloom = json.loads(stats_path.read_text()).get("bloom")
        if bloom:
            bloom["expected_fp_over_run"] = expected_fp_over_run(rows, bloom["m"], bloom["k"])
    else:
        print(f"WARNING: {stats_path} not found; m, k and inserted count unavailable", file=sys.stderr)

    result = {
        "run_id": cfg.run_id, "topic": cfg.topics.clean, "partitions": n_parts,
        "records_read": len(records), "records_evaluated": len(rows),
        "replayed_copies_ignored": replayed, "records_not_in_truth": not_in_truth,
        "truth_rows": len(truth), "truth_rows_missing_from_clean": len(truth) - len(matched),
        "m": bloom and bloom["m"], "k": bloom and bloom["k"], "n_inserted": bloom and bloom["n_inserted"],
        "bloom_memory_bytes": bloom and bloom["memory_bytes"],
        "bloom_n_expected": bloom and bloom["n_expected"],
        "target_fp_rate": bloom and bloom["target_fp_rate"],
        "theoretical_fp_rate": bloom and bloom["theoretical_fp_rate"],
        "expected_fp_rate_over_run": bloom and bloom["expected_fp_over_run"],
        "by_arrival_order": by_arrival, "by_send_order": by_send,
        "order_disagreements": order_disagreements, "truth_flag_mismatches": flag_mismatch,
        "false_positive_examples": [{k: r[k] for k in ("event_id", "partition", "offset", "stage1_ts_ms", "producer_ts_ms")}
                                    for r in fp_examples[:SAVE_EXAMPLES]],
        "false_positive_examples_total": len(fp_examples),
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "bloom_eval.json").write_text(json.dumps(result, indent=2) + "\n")

    a = by_arrival
    print(f"run {cfg.run_id}: read {len(records)} records from {cfg.topics.clean} ({n_parts} partitions); "
          f"evaluated {len(rows)} (replayed copies ignored {replayed}, not in truth {not_in_truth}, "
          f"truth rows missing from clean {len(truth) - len(matched)})")
    if bloom:
        print(f"Bloom: m={bloom['m']} bits, k={bloom['k']}, inserted={bloom['n_inserted']} "
              f"(sized for {bloom['n_expected']} at p={bloom['target_fp_rate']}), "
              f"theoretical FP rate at the end of the run {pct(bloom['theoretical_fp_rate'])}")
    print(f"By arrival order at Stage 1:  TP={a['TP']}  FP={a['FP']}  TN={a['TN']}  FN={a['FN']}")
    print(f"  FP rate = FP/(FP+TN) = {a['FP']}/{a['new_events']} = {pct(a['fp_rate'])}"
          + (f"   (expected over this run, as the filter filled: {pct(bloom['expected_fp_over_run'])})" if bloom else ""))
    print(f"  FN rate = FN/(FN+TP) = {a['FN']}/{a['real_duplicates']} = {pct(a['fn_rate'])}")
    if order_disagreements:
        s = by_send
        print(f"By producer send order:       TP={s['TP']}  FP={s['FP']}  TN={s['TN']}  FN={s['FN']}   "
              f"({order_disagreements} records where a duplicate arrived before its original)")
    else:
        print("By producer send order:       identical (no duplicate overtook its original)")
    if fp_examples:
        print(f"False positive examples ({len(fp_examples)} total, first {min(len(fp_examples), PRINT_EXAMPLES)}): "
              f"new events that were flagged as seen before")
        for r in fp_examples[:PRINT_EXAMPLES]:
            print(f"  {r['event_id']}  partition {r['partition']} offset {r['offset']}  stage1_ts_ms {r['stage1_ts_ms']}")
    else:
        print("False positive examples: none")
    print(f"wrote {out_dir / 'bloom_eval.json'}")


if __name__ == "__main__":
    try:
        main()
    except ConfigError as e:
        sys.exit(f"ERROR: {e}")
