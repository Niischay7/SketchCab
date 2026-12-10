#!/usr/bin/env python3
"""Stage 3: taxi.clean -> MinHash-LSH similar pickup zones per 60-minute window -> taxi.lsh (PySpark foreachBatch).

    python3 stage3_lsh/stage3.py [--set run_id=P3-medium] [--set allowed_lateness_seconds=7200] ...

Windows and watermark are the same as Stage 2: 60-minute tumbling event-time windows, watermark = max event_time seen
- allowed_lateness_seconds, a window closes when the watermark passes its end, and an event whose window had already
been closed when its batch started is counted as late_dropped (and logged to results/<run_id>/stage3_late_events.jsonl).
Duplicates marked by Stage 1 are counted like any other event (as in Stage 2); they do not change the drop-off sets.

When a window closes (evaluate_window):
  1. S(P) = set of drop-off zones of every pickup zone P that has at least lsh_min_trips (20) trips in the window.
  2. MinHash signatures with lsh_num_hashes (100) hashes, built ONCE and shared by both banding settings.
  3. For each setting (lsh_bands x lsh_rows_per_band = 20x5, and lsh_alt_bands x lsh_alt_rows = 25x4): candidate pairs from
     the shared buckets, then the exact Jaccard of the candidates only; pairs with Jaccard >= jaccard_threshold are the
     pairs LSH found.
  4. Ground truth (evaluation only): exact Jaccard of ALL pairs of active zones.
  5. Metrics per setting: candidates, true_pairs (ground truth), found_pairs, recall = found / true,
     candidate_precision = found / candidates, candidate_reduction = 1 - candidates / all possible pairs,
     lsh_latency_ms = signatures + candidates + exact check, exact_latency_ms = the all-pairs baseline.
The report goes to taxi.lsh with the candidate pairs and their exact Jaccard, and the true pairs LSH missed.

State (open windows, watermark, counters) is one pickled object, checkpoint_dir/stage3_state.pkl (previous copy kept
as stage3_state.prev.pkl for a replayed batch); Spark's own checkpoint, checkpoint_dir/stage3, holds the Kafka offsets.
Delete checkpoint_dir whenever the topics are recreated. As in Stage 2, a window that the watermark has not passed by
the end of the stream is never reported (Q33).
"""
import json
import os
import pickle
import signal
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.config import ConfigError, load_config  # noqa: E402
from common.lsh import (all_pairs_exact, approx_threshold, exact_jaccard, lsh_candidates,  # noqa: E402
                        minhash_signatures)
from common.sparkutil import build_spark  # noqa: E402

TIME_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"
TRIGGER = "1 second"
LSH_SEED = 42                  # seed of the MinHash functions (same for every window and setting)
MAX_LISTED_PAIRS = 3000        # candidate / missed pairs listed per setting; the counts are always complete


def iso(epoch):
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def ms(seconds):
    return round(seconds * 1000, 3)


def rnd(x, digits=4):
    return None if x is None else round(x, digits)


# ------------------------------------------------------------------------------------------------ the LSH evaluation
def evaluate_window(zone_dropoffs, zone_trips, min_trips, num_hashes, settings, threshold, seed=LSH_SEED,
                    max_listed=MAX_LISTED_PAIRS):
    """MinHash + LSH + exact verification + all-pairs ground truth for one closed window.

    zone_dropoffs: {pickup_zone: set of drop-off zones}; zone_trips: {pickup_zone: number of trips};
    settings: [(name, bands, rows), ...], each with bands * rows == num_hashes.
    """
    sets = {z: d for z, d in zone_dropoffs.items() if zone_trips[z] >= min_trips}
    n = len(sets)
    possible = n * (n - 1) // 2

    t = perf_counter()
    signatures = minhash_signatures(sets, num_hashes, seed)             # shared by every setting
    signature_s = perf_counter() - t

    t = perf_counter()
    truth = all_pairs_exact(sets, threshold)                            # evaluation only: every pair, exactly
    exact_s = perf_counter() - t

    results = []
    for name, bands, rows in settings:
        t = perf_counter()
        candidates = lsh_candidates(signatures, bands, rows)
        candidate_s = perf_counter() - t
        t = perf_counter()
        scored = {pair: exact_jaccard(sets[pair[0]], sets[pair[1]]) for pair in candidates}   # exact check, candidates only
        verify_s = perf_counter() - t
        found = {pair for pair, j in scored.items() if j >= threshold}
        assert found <= set(truth), "LSH returned a pair the ground truth does not have"
        missed = sorted(((p, truth[p]) for p in truth if p not in found), key=lambda x: (-x[1], x[0]))
        listed = sorted(scored.items(), key=lambda x: (-x[1], x[0]))
        results.append({
            "name": name, "bands": bands, "rows": rows, "approx_threshold": rnd(approx_threshold(bands, rows), 3),
            "candidates": len(candidates), "true_pairs": len(truth), "found_pairs": len(found),
            "recall": rnd(len(found) / len(truth)) if truth else None,
            "candidate_precision": rnd(len(found) / len(candidates)) if candidates else None,
            "candidate_reduction": rnd(1 - len(candidates) / possible) if possible else None,
            "lsh_latency_ms": ms(signature_s + candidate_s + verify_s),
            "candidate_ms": ms(candidate_s), "verify_ms": ms(verify_s),
            "exact_latency_ms": ms(exact_s),
            "candidate_pairs": [[a, b, rnd(j)] for (a, b), j in listed[:max_listed]],
            "candidate_pairs_truncated": len(listed) > max_listed,
            "missed_pairs": [[a, b, rnd(j)] for (a, b), j in missed[:max_listed]],
            "missed_pairs_truncated": len(missed) > max_listed})
    return {"zones_active": n, "possible_pairs": possible, "true_pairs": len(truth),
            "signature_ms": ms(signature_s), "exact_latency_ms": ms(exact_s), "settings": results}


# ------------------------------------------------------------------------------------------------ state
class LshWindow:
    """One open window: how many trips each pickup zone has and which drop-off zones it reached."""

    def __init__(self, start, end):
        self.start, self.end = start, end
        self.events = 0
        self.duplicates_marked = 0
        self.zone_trips = Counter()
        self.zone_dropoffs = {}


class Stage3State:
    def __init__(self, cfg):
        self.signature = {"window_minutes": cfg.window_minutes}
        self.last_batch = -1
        self.windows = {}                # window start (epoch s) -> LshWindow
        self.windows_closed = 0
        self.max_event_time = None
        self.watermark = None
        self.events_processed = 0
        self.late_dropped = 0
        self.duplicates_marked = 0
        self.bad_rows = 0


def apply_batch(state, rows, cfg, late_log, batch_id):
    win_s = cfg.window_minutes * 60
    watermark_at_start, batch_max_et, accepted = state.watermark, None, 0
    for r in rows:
        et = r["et"]
        if et is None or r["event_id"] is None or r["pickup_zone"] is None or r["dropoff_zone"] is None:
            state.bad_rows += 1
            continue
        batch_max_et = et if batch_max_et is None else max(batch_max_et, et)
        start = et - et % win_s
        if watermark_at_start is not None and start + win_s <= watermark_at_start:
            state.late_dropped += 1                                    # its window is already closed
            late_log.append({"event_id": r["event_id"], "event_time": iso(et), "window_start": iso(start),
                             "watermark": iso(watermark_at_start), "batch_id": batch_id})
            continue
        w = state.windows.get(start)
        if w is None:
            w = state.windows[start] = LshWindow(start, start + win_s)
        w.events += 1
        w.zone_trips[r["pickup_zone"]] += 1
        w.zone_dropoffs.setdefault(r["pickup_zone"], set()).add(r["dropoff_zone"])
        if r["bloom_seen_before"]:
            w.duplicates_marked += 1
            state.duplicates_marked += 1
        state.events_processed += 1
        accepted += 1
    if batch_max_et is not None and (state.max_event_time is None or batch_max_et > state.max_event_time):
        state.max_event_time = batch_max_et
    if state.max_event_time is not None:
        state.watermark = state.max_event_time - cfg.allowed_lateness_seconds
    return accepted


def close_windows(state):
    if state.watermark is None:
        return []
    closing = sorted((w for w in state.windows.values() if w.end <= state.watermark), key=lambda w: w.start)
    for w in closing:
        del state.windows[w.start]
        state.windows_closed += 1
    return closing


def build_report(state, cfg, w, batch_id, settings):
    ev = evaluate_window(w.zone_dropoffs, w.zone_trips, cfg.lsh_min_trips, cfg.lsh_num_hashes, settings,
                         cfg.jaccard_threshold)
    report = {
        "report_id": f"{cfg.run_id}-lsh-{w.start}", "report_type": "lsh_window", "run_id": cfg.run_id, "stage": "stage3",
        "ts_ms": int(time.time() * 1000), "batch_id": batch_id,
        "window_start": iso(w.start), "window_end": iso(w.end),
        "watermark": iso(state.watermark), "max_event_time": iso(state.max_event_time),
        "allowed_lateness_seconds": cfg.allowed_lateness_seconds,
        "window_events": w.events, "window_duplicates_marked": w.duplicates_marked,
        "zones_total": len(w.zone_trips), "min_trips": cfg.lsh_min_trips,
        "num_hashes": cfg.lsh_num_hashes, "jaccard_threshold": cfg.jaccard_threshold, "seed": LSH_SEED,
        "events_processed": state.events_processed, "late_dropped": state.late_dropped,
        "open_windows": len(state.windows), "closed_windows": state.windows_closed}
    report.update(ev)
    return report


def main():
    cfg = load_config()
    settings = [(f"{cfg.lsh_bands}x{cfg.lsh_rows_per_band}", cfg.lsh_bands, cfg.lsh_rows_per_band)]
    if (cfg.lsh_alt_bands, cfg.lsh_alt_rows) != (cfg.lsh_bands, cfg.lsh_rows_per_band):
        settings.append((f"{cfg.lsh_alt_bands}x{cfg.lsh_alt_rows}", cfg.lsh_alt_bands, cfg.lsh_alt_rows))
    spark = build_spark("stage3", cfg.consumers)
    from pyspark.sql import functions as F, types as T

    def under_root(p):
        p = Path(p)
        return p if p.is_absolute() else ROOT / p

    cp_dir = under_root(cfg.checkpoint_dir)
    spark_cp = cp_dir / "stage3"
    state_path, prev_path = cp_dir / "stage3_state.pkl", cp_dir / "stage3_state.prev.pkl"
    results_dir = under_root(cfg.results_dir) / cfg.run_id
    results_dir.mkdir(parents=True, exist_ok=True)
    cp_dir.mkdir(parents=True, exist_ok=True)
    stats_path, late_path = results_dir / "stage3_stats.json", results_dir / "stage3_late_events.jsonl"

    holder = {"state": None}
    if state_path.exists() and spark_cp.exists():
        with open(state_path, "rb") as f:
            holder["state"] = pickle.load(f)
        if holder["state"].signature != {"window_minutes": cfg.window_minutes}:
            sys.exit(f"ERROR: window_minutes differs from the saved state. Delete {cp_dir} to start fresh")
        print(f"restored state from {state_path.name} (batch {holder['state'].last_batch}, "
              f"{holder['state'].events_processed} events)")
    else:
        for stale in (state_path, prev_path):
            if stale.exists():
                stale.unlink()                                          # no Spark checkpoint: a fresh run
        holder["state"] = Stage3State(cfg)

    schema = T.StructType([
        T.StructField("event_id", T.StringType()), T.StructField("event_time", T.StringType()),
        T.StructField("pickup_zone", T.LongType()), T.StructField("dropoff_zone", T.LongType()),
        T.StructField("bloom_seen_before", T.BooleanType())])
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", cfg.bootstrap_servers)
           .option("subscribe", cfg.topics.clean).option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false").load())
    rt = {"first_batch_t": None, "events": 0}

    def publish(reports):
        if reports:
            rows = [(r["report_id"], json.dumps(r, separators=(",", ":"))) for r in reports]
            (spark.createDataFrame(rows, "key string, value string").coalesce(1).write.format("kafka")
             .option("kafka.bootstrap.servers", cfg.bootstrap_servers).option("topic", cfg.topics.lsh).save())

    def save_state(state):
        if state_path.exists():
            os.replace(state_path, prev_path)                           # keep the previous batch's state for a replay
        tmp = state_path.with_suffix(".tmp")
        with open(tmp, "wb") as f:
            pickle.dump(state, f, protocol=pickle.HIGHEST_PROTOCOL)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, state_path)
        stats = {"run_id": cfg.run_id, "stage": "stage3", "updated_ts_ms": int(time.time() * 1000),
                 "last_batch_id": state.last_batch, "events_processed": state.events_processed,
                 "late_dropped": state.late_dropped, "bad_rows": state.bad_rows,
                 "duplicates_marked": state.duplicates_marked, "windows_closed": state.windows_closed,
                 "open_windows": len(state.windows),
                 "watermark": iso(state.watermark) if state.watermark is not None else None,
                 "eps": rnd(rt["events"] / max(perf_counter() - rt["first_batch_t"], 1e-9), 1) if rt["first_batch_t"] else None}
        tmp = stats_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(stats, indent=2) + "\n")
        os.replace(tmp, stats_path)

    def process(batch_df, batch_id):
        t0 = perf_counter()
        if rt["first_batch_t"] is None:
            rt["first_batch_t"] = t0
        state = holder["state"]
        if state.last_batch >= batch_id:                                # replay of a batch already in the state
            if prev_path.exists():
                with open(prev_path, "rb") as f:
                    holder["state"] = state = pickle.load(f)
                print(f"batch {batch_id} is being replayed: state rolled back to batch {state.last_batch}")
            else:
                print(f"WARNING: batch {batch_id} replayed but {prev_path.name} is missing; counts may double", file=sys.stderr)
        parsed = batch_df.select(F.from_json(F.col("value").cast("string"), schema).alias("e"), "partition", "offset")
        rows = (parsed.select(
            F.col("e.event_id").alias("event_id"),
            F.unix_timestamp(F.to_timestamp(F.col("e.event_time"), TIME_FORMAT)).alias("et"),
            F.col("e.pickup_zone").alias("pickup_zone"), F.col("e.dropoff_zone").alias("dropoff_zone"),
            F.col("e.bloom_seen_before").alias("bloom_seen_before"), "partition", "offset")
            .orderBy("offset", "partition").collect())
        rows = [r.asDict() for r in rows]
        late_log = []
        accepted = apply_batch(state, rows, cfg, late_log, batch_id)
        state.last_batch = batch_id
        rt["events"] += len(rows)
        closing = close_windows(state)
        reports = [build_report(state, cfg, w, batch_id, settings) for w in closing]
        publish(reports)                                                # reports first, then the state
        save_state(state)
        if late_log:
            with open(late_path, "a") as f:
                for entry in late_log:
                    f.write(json.dumps(entry) + "\n")
        for rep in reports:
            s = rep["settings"]
            print(f"  window {rep['window_start']}: {rep['zones_active']} active zones, {rep['true_pairs']} true pairs; "
                  + "; ".join(f"{x['name']}: {x['candidates']} candidates, recall {x['recall']}, lsh {x['lsh_latency_ms']} ms"
                              for x in s) + f"; exact {rep['exact_latency_ms']} ms", flush=True)
        print(f"batch {batch_id}: {len(rows)} rows, accepted {accepted}, late {len(late_log)}, windows closed {len(closing)}, "
              f"open windows {len(state.windows)}, {perf_counter() - t0:.2f}s @{int(time.time() * 1000)}", flush=True)

    query = (raw.writeStream.foreachBatch(process).option("checkpointLocation", str(spark_cp))
             .trigger(processingTime=TRIGGER).start())
    stop_requested = []
    signal.signal(signal.SIGINT, lambda *_: stop_requested.append(1))
    signal.signal(signal.SIGTERM, lambda *_: stop_requested.append(1))
    print(f"stage3 running: {cfg.topics.clean} -> {cfg.topics.lsh}, local[{cfg.consumers}], settings "
          f"{', '.join(s[0] for s in settings)} on {cfg.lsh_num_hashes} shared hashes, threshold {cfg.jaccard_threshold}, "
          f"min trips {cfg.lsh_min_trips}, lateness {cfg.allowed_lateness_seconds}s, state {state_path}", flush=True)
    try:
        while query.isActive and not stop_requested:
            query.awaitTermination(1)
        if stop_requested:
            print("stopping ...", flush=True)
    finally:
        if query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    try:
        main()
    except ConfigError as e:
        sys.exit(f"ERROR: {e}")
