#!/usr/bin/env python3
"""Check one Stage 2 "window_final" report against the same window recomputed from the data file with pandas.

    python3 scripts/check_window.py --list                          # windows available in taxi.metrics
    python3 scripts/check_window.py                                  # the latest window
    python3 scripts/check_window.py --window 2026-01-01T08:00:00    # a specific window (its window_start)
    python3 scripts/check_window.py --report-id demo-window-1767254400
Pass the same --set values as the producer run (data_path, num_events, run_id, ...). Offline evaluation only: no
pipeline stage reads the data file, this script does it to produce the baseline.

What is recomputed (data file -> pandas), so that it is the SAME window the pipeline saw:
  - the events of the window by pickup time, after Stage 1's validation rules (mirrored below);
  - plus the duplicates the producer deliberately sent (results/<run_id>/producer_truth.csv), because Stage 2
    counts them as events;
  - minus the events Stage 2 dropped as late (results/<run_id>/stage2_late_events.jsonl).
Exact rows must match to the digit (window events, distinct routes, diverse fraction, mean fare). The "slow trips
in the last k events" rows are approximate: Stage 2 counts the last k events in processing order, the script takes
the last k events by pickup time up to the report's max_event_time, so delayed events and duplicates can shift them
by a few. The exit status is 1 if any exact row differs.
"""
import argparse
import csv
import json
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from confluent_kafka import Consumer, TopicPartition, OFFSET_BEGINNING  # noqa: E402

from common.config import ConfigError, load_config  # noqa: E402
from common.data import load_trips  # noqa: E402

MAX_DISTANCE_MILES, MAX_DURATION_MIN = 100.0, 300      # mirror stage1.py's validation
TOL_FRACTION, TOL_MEAN = 6e-5, 6e-5                      # reports round to 4 decimals


def read_window_reports(cfg):
    c = Consumer({"bootstrap.servers": cfg.bootstrap_servers, "group.id": "check-window", "enable.auto.commit": False,
                  "log_level": 0, "broker.address.family": "v4"})
    topic = cfg.topics.metrics
    topics = c.list_topics(timeout=10).topics            # no topic argument: never auto-creates
    if topic not in topics:
        sys.exit(f"ERROR: topic {topic} does not exist")
    parts = sorted(topics[topic].partitions)
    ends = {}
    for p in parts:
        low, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        if high > low:
            ends[p] = high
    c.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in parts])
    pos, reports = {}, []
    while any(pos.get(p, -1) < high - 1 for p, high in ends.items()):
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        pos[m.partition()] = m.offset()
        try:
            r = json.loads(m.value())
        except ValueError:
            continue
        if r.get("report_type") == "window_final" and r.get("run_id") == cfg.run_id:
            reports.append(r)
    c.close()
    by_window = {}
    for r in reports:                                    # a replayed batch can publish a window twice: keep the first
        by_window.setdefault(r["window_start"], r)
    return [by_window[k] for k in sorted(by_window)]


def fmt(x, digits=4):
    if x is None:
        return "n/a"
    return f"{x:,}" if isinstance(x, int) else f"{x:,.{digits}f}"


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--window", help="window_start of the report to check, e.g. 2026-01-01T08:00:00 (default: latest)")
    ap.add_argument("--report-id")
    ap.add_argument("--list", action="store_true", help="list the window_final reports in taxi.metrics and exit")
    args, _ = ap.parse_known_args()
    cfg = load_config()

    reports = read_window_reports(cfg)
    if not reports:
        sys.exit(f"ERROR: no window_final report for run_id={cfg.run_id} in {cfg.topics.metrics}")
    if args.list:
        for r in reports:
            print(f"{r['window_start']}  events {r['window_events']:>7}  {r['report_id']}")
        return
    if args.report_id:
        pick = [r for r in reports if r["report_id"] == args.report_id]
    elif args.window:
        pick = [r for r in reports if r["window_start"] == args.window]
    else:
        pick = reports[-1:]
    if not pick:
        sys.exit("ERROR: no such window. Use --list to see the available ones")
    rep = pick[0]
    ws, we = pd.Timestamp(rep["window_start"]), pd.Timestamp(rep["window_end"])

    # ---- the data file, with Stage 1's rules ----
    trips = load_trips(cfg.data_path, cfg.num_events)
    dur = ((trips["dropoff_datetime"] - trips["pickup_datetime"]).dt.total_seconds() / 60).round(2)
    ok = (trips["fare_amount"].notna() & (trips["fare_amount"] >= 0) & trips["trip_distance"].notna()
          & (trips["trip_distance"] >= 0) & (trips["trip_distance"] <= MAX_DISTANCE_MILES)
          & (dur > 0) & (dur <= MAX_DURATION_MIN))
    trips = trips[ok].assign(duration=dur[ok])

    out_dir = Path(cfg.results_dir)
    out_dir = (out_dir if out_dir.is_absolute() else ROOT / out_dir) / cfg.run_id
    dups, late = Counter(), Counter()
    if (out_dir / "producer_truth.csv").exists():
        with open(out_dir / "producer_truth.csv", newline="") as f:
            dups = Counter(r["event_id"] for r in csv.DictReader(f) if r["is_duplicate"] == "1")
    if (out_dir / "stage2_late_events.jsonl").exists():
        for line in open(out_dir / "stage2_late_events.jsonl"):
            e = json.loads(line)
            if e["window_start"] == rep["window_start"]:
                late[e["event_id"]] += 1

    w = trips[(trips["pickup_datetime"] >= ws) & (trips["pickup_datetime"] < we)].copy()
    w["weight"] = [1 + dups.get(i, 0) - late.get(i, 0) for i in w["event_id"]]
    w = w[w["weight"] > 0]
    n_events = int(w["weight"].sum())
    mean_fare = float(np.average(w["fare_amount"], weights=w["weight"])) if len(w) else None
    mean_dist = float(np.average(w["trip_distance"], weights=w["weight"])) if len(w) else None
    routes = int((w["PULocationID"].astype(str) + "-" + w["DOLocationID"].astype(str)).nunique())
    per_zone = w.groupby("PULocationID")["DOLocationID"].nunique()
    min_d = rep["diverse_fraction"]["min_dropoffs"]
    n_active, n_div = int(len(per_zone)), int((per_zone >= min_d).sum())
    frac = n_div / n_active if n_active else None

    # ---- slow trips in the last k events (approximate, see the docstring) ----
    seen = trips[trips["pickup_datetime"] <= pd.Timestamp(rep["max_event_time"])]
    slow_bits = (seen["duration"] > cfg.slow_trip_minutes).astype(int).to_numpy()

    # ---- print ----
    r_means, hll, dv, dg = rep.get("window_means"), rep["hll"], rep["diverse_fraction"], rep["dgim"]
    print(f"run {rep['run_id']}  report {rep['report_id']}  (batch {rep['batch_id']})")
    print(f"window {rep['window_start']} .. {rep['window_end']}   watermark {rep['watermark']}   max_event_time {rep['max_event_time']}")
    print(f"data file {cfg.data_path}  (num_events {cfg.num_events}): window rows after Stage 1 rules {len(w)}, "
          f"producer duplicates added {sum(dups.get(i, 0) for i in w['event_id'])}, "
          f"late-dropped removed {sum(late.values())}\n")
    rows, failed = [], 0

    def row(name, report_val, file_val, exact, tol=0.0, digits=4, note=""):
        nonlocal failed
        if report_val is None or file_val is None:
            diff, status = None, "n/a"
        else:
            diff = report_val - file_val
            if exact:
                good = abs(diff) <= tol
                status = "MATCH" if good else "DIFF"
                failed += not good
            else:
                status = "approx"
        rows.append((name, fmt(report_val, digits), fmt(file_val, digits), "n/a" if diff is None else f"{diff:+,.{digits}f}", status, note))

    row("window events (incl. duplicates)", rep["window_events"], n_events, True, 0, 0)
    row("exact mean fare", r_means and r_means["fare"], mean_fare, True, TOL_MEAN,
        note="" if r_means else "report has no window_means (older Stage 2)")
    row("exact mean distance", r_means and r_means["distance"], mean_dist, True, TOL_MEAN)
    row("distinct routes (exact)", hll["exact_routes"], routes, True, 0, 0)
    row("distinct routes: HLL estimate", hll["estimate"], routes, False, digits=1, note=f"HLL error {hll['error_pct']}% vs its own exact")
    row("diverse fraction (exact)", dv["exact"]["fraction"], frac, True, TOL_FRACTION)
    row("diverse zones", dv["exact"]["diverse_zones"], n_div, True, 0, 0)
    row("active zones", dv["exact"]["active_zones"], n_active, True, 0, 0)
    row("diverse fraction: event sampling", dv["event_sampling"]["fraction"], frac, False,
        note=f"q {dv['event_sampling']['q']}, stored {dv['event_sampling']['stored_events']}")
    row("diverse fraction: entity sampling", dv["entity_sampling"]["fraction"], frac, False,
        note=f"q {dv['entity_sampling']['q']}, stored {dv['entity_sampling']['stored_events']}")
    for q in dg["queries"]:
        k = q["k"]
        file_ones = int(slow_bits[-k:].sum()) if len(slow_bits) else None
        row(f"slow trips in last {k}: DGIM exact", q["exact_ones"], file_ones, False, digits=0,
            note="report: exact deque over processing order")
        row(f"slow trips in last {k}: DGIM estimate", q["estimate"], file_ones, False, digits=1,
            note=f"DGIM error {q['error_pct']}% vs its own exact")

    head = ("metric", "report (Stage 2)", "data file (pandas)", "difference", "check", "note")
    widths = [max(len(head[i]), *(len(r[i]) for r in rows)) for i in range(5)]
    line = "  ".join(h.ljust(widths[i]) if i == 0 else h.rjust(widths[i]) for i, h in enumerate(head[:5])) + "  " + head[5]
    print(line)
    print("-" * len(line))
    for r in rows:
        print("  ".join(r[i].ljust(widths[i]) if i == 0 else r[i].rjust(widths[i]) for i in range(5)) + ("  " + r[5] if r[5] else ""))
    print(f"\n{'ALL EXACT ROWS MATCH' if not failed else f'{failed} EXACT ROW(S) DIFFER'}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    try:
        main()
    except ConfigError as e:
        sys.exit(f"ERROR: {e}")
