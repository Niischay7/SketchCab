#!/usr/bin/env python3
"""Pick one delayed event and say what Stage 2 did with it (spec 8.1: included, updated a previous result, or discarded).

    python3 scripts/find_late_event.py [--set run_id=P3 ...] [--outcome dropped|included] [--event_id ID]

Reads results/<run_id>/producer_truth.csv (which events the producer held back, and when it finally sent them) and
results/<run_id>/stage2_late_events.jsonl (events Stage 2 dropped because their window had already closed). Pass the same --set
values as the run (run_id, results_dir, data_path, num_events, allowed_lateness_seconds).

By default it picks a delayed original that was dropped (the interesting case), else an included one, and prefers events that
were not also sent as a duplicate, because the late log names the event_id but not which copy was dropped.
Printed: event_id, event_time, the watermark when it arrived, its window, and the outcome:
  dropped   its window had closed (watermark >= window end) when its batch started. Exact: the late log records the watermark.
  included  it arrived while its window was still open and was counted in that window's result. No log records the watermark
            for included events, so it is reconstructed as (highest event_time the producer had sent by then) - allowed lateness.
            That ignores the ~2 s the pipeline needs, so it is slightly low.
  rejected  Stage 1 rejected it (validation), so Stage 2 never saw it.
"Updated a previous result" never happens here: a closed window is final and is not reopened, so an event for it is dropped.
An event that arrives while its window is open changes that window's still-open result, which is the "included" case.
"""
import argparse
import bisect
import csv
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.config import ConfigError, load_config  # noqa: E402

MAX_DISTANCE_MILES, MAX_DURATION_MIN = 100.0, 300      # mirror stage1.py's validation


def iso(epoch):
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def clock(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%H:%M:%S.%f")[:-3] + " UTC"


def load_event_times(cfg):
    """{event_id: (pickup epoch seconds, rejected_by_stage1)} for the events of this run, from the data file."""
    import numpy as np
    from common.data import load_trips

    trips = load_trips(cfg.data_path, cfg.num_events)
    dur = ((trips["dropoff_datetime"] - trips["pickup_datetime"]).dt.total_seconds() / 60).round(2)
    ok = (trips["fare_amount"].notna() & (trips["fare_amount"] >= 0) & trips["trip_distance"].notna()
          & (trips["trip_distance"] >= 0) & (trips["trip_distance"] <= MAX_DISTANCE_MILES) & (dur > 0) & (dur <= MAX_DURATION_MIN))
    epoch = (trips["pickup_datetime"] - np.datetime64("1970-01-01T00:00:00")).dt.total_seconds().astype("int64")
    return {eid: (int(t), not bool(good)) for eid, t, good in zip(trips["event_id"], epoch, ok)}


def main():
    ap = argparse.ArgumentParser(description="Show what happened to one delayed event")
    ap.add_argument("--outcome", choices=["dropped", "included"], help="pick an event with this outcome (default: dropped if any)")
    ap.add_argument("--event_id", help="describe this event instead of picking one")
    args, _ = ap.parse_known_args()
    cfg = load_config()
    results = Path(cfg.results_dir)
    run_dir = (results if results.is_absolute() else ROOT / results) / cfg.run_id
    truth_path, late_path = run_dir / "producer_truth.csv", run_dir / "stage2_late_events.jsonl"
    if not truth_path.exists():
        sys.exit(f"ERROR: {truth_path} not found (run the experiment first; use the same --set run_id / results_dir)")

    with open(truth_path, newline="") as f:
        truth = [(r["event_id"], int(r["is_duplicate"]), float(r["delay_s"]), int(r["send_ts_ms"])) for r in csv.DictReader(f)]
    sends = {}
    for eid, dup, delay, ts in truth:
        sends.setdefault(eid, []).append((dup, delay, ts))
    delayed = [eid for eid, rows in sends.items() if any(d == 0 and delay > 0 for d, delay, _ in rows)]
    late_log = {}
    if late_path.exists():
        for line in open(late_path):
            try:
                e = json.loads(line)
            except ValueError:
                continue
            late_log.setdefault(e["event_id"], []).append(e)
    if not delayed:
        sys.exit("no delayed events in this run (delayed_event_rate was 0, or the stream was too short)")
    print(f"run {cfg.run_id}: {len(delayed)} delayed events, {sum(1 for e in delayed if e in late_log)} of them in Stage 2's late log "
          f"({sum(len(v) for v in late_log.values())} late-log entries in total)")

    def has_dup(eid):
        return any(d == 1 for d, _, _ in sends[eid])

    if args.event_id:
        if args.event_id not in sends:
            sys.exit(f"ERROR: {args.event_id} is not in {truth_path}")
        chosen = args.event_id
    else:
        dropped = [e for e in delayed if e in late_log]
        included = [e for e in delayed if e not in late_log]
        pool = dropped if (args.outcome == "dropped" or (args.outcome is None and dropped)) else included
        if args.outcome == "included":
            pool = included
        if not pool:
            sys.exit(f"no delayed event with outcome '{args.outcome or 'dropped'}' in this run")
        pool.sort(key=lambda e: (has_dup(e), -max(delay for d, delay, _ in sends[e] if d == 0)))   # unambiguous first, longest delay first
        chosen = pool[0]

    dup_rows = [r for r in sends[chosen] if r[0] == 1]
    orig = next(r for r in sends[chosen] if r[0] == 0)
    _, delay_s, send_ms = orig
    win_s = cfg.window_minutes * 60
    lateness = cfg.allowed_lateness_seconds
    entries = late_log.get(chosen, [])

    et = rejected = None
    times = None
    if entries:
        et = int(datetime.fromisoformat(entries[0]["event_time"]).replace(tzinfo=timezone.utc).timestamp())
    else:
        print("loading the data file to get event times (about 15 s for a month of taxi data) ...", flush=True)
        times = load_event_times(cfg)
        if chosen not in times:
            sys.exit(f"ERROR: {chosen} not found in {cfg.data_path} with num_events={cfg.num_events}; pass the same --set data_path / num_events")
        et, rejected = times[chosen]
    w_start = et - et % win_s
    w_end = w_start + win_s

    print("\n" + "=" * 100)
    print(f"event_id        : {chosen}")
    print(f"event_time      : {iso(et)}   (the taxi pickup time)")
    print(f"window          : {iso(w_start)} .. {iso(w_end)}   ({cfg.window_minutes}-minute tumbling window)")
    print(f"delay           : held back {delay_s:.2f} s by the producer, sent at {clock(send_ms)}"
          + (f"; also sent again as a duplicate {len(dup_rows)} time(s)" if dup_rows else ""))
    if entries:
        e = entries[0]
        wm = int(datetime.fromisoformat(e["watermark"]).replace(tzinfo=timezone.utc).timestamp())
        print(f"watermark       : {e['watermark']}   when it arrived (batch {e['batch_id']}; exact, from Stage 2's late log)")
        print(f"outcome         : DROPPED (late_dropped)")
        print(f"why             : the watermark ({iso(wm)}) was {wm - w_end} s past the window end ({iso(w_end)}) = {(wm - w_end) / 3600:.2f} h, "
              f"so the window had already closed and its final report was published without this event.")
        print(f"                  Closed windows are final: the event is counted in late_dropped and written to the late log, "
              f"it does not reopen or update the published result.")
        if dup_rows:
            print(f"note            : this id was also sent as a duplicate, and the late log only names the id, so the dropped copy may be the duplicate "
                  f"({len(entries)} log entr{'y' if len(entries) == 1 else 'ies'} for {1 + len(dup_rows)} copies).")
    elif rejected:
        print("watermark       : n/a")
        print("outcome         : REJECTED by Stage 1 (validation), so Stage 2 never saw it")
    else:
        if times is None:
            times = load_event_times(cfg)
        order = sorted((ts, times[e][0]) for e, rs in sends.items() if e in times for _, _, ts in rs)
        send_times = [o[0] for o in order]
        running, best = [], -1
        for _, t in order:
            best = max(best, t)
            running.append(best)
        idx = bisect.bisect_right(send_times, send_ms) - 1
        max_et = running[idx] if idx >= 0 else et
        wm = max_et - lateness
        print(f"watermark       : about {iso(wm)}   when it arrived (reconstructed: highest event_time sent by then {iso(max_et)} - "
              f"allowed lateness {lateness} s; approximate, slightly low)")
        print(f"outcome         : INCLUDED")
        print(f"why             : at that moment the watermark was {w_end - wm} s ({(w_end - wm) / 3600:.2f} h) BEFORE the window end ({iso(w_end)}), "
              f"so the window was still open and the event was counted in it")
        print(f"                  ({iso(max_et)} is {max_et - et} s ahead of this event on the event-time clock, i.e. it arrived out of order by that much).")
        print(f"                  It changed that window's still-open result; the window's final report includes it.")
    print("=" * 100)
    print(f"(allowed_lateness_seconds = {lateness} s; a window closes when the watermark, max event_time seen - allowed lateness, reaches its end)")


if __name__ == "__main__":
    try:
        main()
    except ConfigError as e:
        sys.exit(f"ERROR: {e}")
