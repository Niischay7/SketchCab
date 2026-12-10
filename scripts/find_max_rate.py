#!/usr/bin/env python3
"""Find how many events/s the pipeline can sustain, to pick the low / medium / high rates.

    python3 scripts/find_max_rate.py [--events 30000] [--rate 50000] [--partitions 4] [--consumers 4] [--set key=value ...]

Runs scripts/run_experiment.py once (run_id "probe", replaced every time) with a very high requested rate, a short stream,
no duplicates and no delayed events. The producer finishes in about a second, so every stage faces a backlog. A Spark
stage takes everything that is waiting as one micro-batch, and each batch line in its log says how many rows it handled,
how long it took and when it ended. For each stage the script looks at its ACTIVE period (from the start of its first
non-empty batch to the end of its last one):
  utilisation  share of that period spent inside batches. A stage that is behind runs batches back to back (about 100%);
               one that keeps up idles between batches (the 1 s trigger leaves it around 60-70%)
  throughput   rows handled / active period: what the stage actually achieved
A stage at >= 90% utilisation was saturated and its throughput is its capacity when it has the machine to itself.
Otherwise it just followed the stage before it and its throughput is only a lower bound. The slowest saturated stage is the
bottleneck. Stage 2 and Stage 3 handle accepted events, so their figures are scaled by (Stage 1 in / Stage 1 out) to the
producer's units.

These per-stage figures are what each stage can do ALONE: under a backlog the stages run one after the other, while in a real
run the three Spark jobs, the producer and the final consumer share the same CPU. So the rate to plan with is the END TO END
throughput: all messages / (time from the producer's first send to the end of the last stage's last batch). In the checks done
for this script it was about half of the best single stage, and it matched where lag started to show up.

Suggested rates are rules of thumb on the end-to-end throughput: low 50%, medium 80% and high 150%. The probe is a pointer, not
a measurement of steady state: across runs its end-to-end figure varied by about +-30% (1,100 to 1,500 events/s here), because a
30,000-event run is dominated by start-up (the first Spark batches are slow while the JVMs warm up). When it was checked against
100,000-event runs (M5, 4 partitions, 2 consumers) the lag at window close and the median latency were:
    500/s  lag ~900,      p50 ~2.0 s      1,500/s  lag ~2,800-4,000,  p50 ~5.0 s      3,000/s  lag ~8,400-14,800,  p50 ~9.2 s
    1,000/s lag ~1,500,   p50 ~2.1 s      2,000/s  lag ~4,400-6,300,  p50 ~6.0 s
so the pipeline was comfortable up to ~1,000/s, queued from ~1,500/s and was far behind at 2,000/s and above, which is where
the probe's suggestions (750 / 1,200 / 2,250) land. With 4 consumers the same check disagreed: the probe said ~3,100 events/s end to
end, but 100,000-event runs showed lag of about one second of data up to 4,000/s (p50 2.2 s), queueing at 6,000/s (p50 3.1 s) and clear
lag at 9,000/s (p50 5.7 s). So treat the probe as a rough LOWER bound that can be off by a factor of 2 or more, and always confirm the
three rates you pick with full-length runs. Capacity depends on the settings: give the same --partitions /
--consumers / --key_mode (or --set) as the experiments you want to pick rates for.
"""
import argparse
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.config import ConfigError, load_config  # noqa: E402

SATURATED_UTILISATION = 0.90      # share of its active period a stage must spend inside batches to count as saturated
MIN_ROWS = 1000                   # a stage must have handled at least this many rows to be judged
STAGE1_LINE = re.compile(r"^batch (\d+): in (\d+), out (\d+), .*?, ([0-9.]+)s \(\d+ ev/s\) @(\d+)\s*$")
STAGE23_LINE = re.compile(r"^batch (\d+): (\d+) rows, .*, ([0-9.]+)s @(\d+)\s*$")


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None


def batches(log_path, stage):
    """[(rows, seconds, end_ms)] for the non-empty batches in the stage's log."""
    out = []
    try:
        lines = Path(log_path).read_text(errors="replace").splitlines()
    except OSError:
        return out
    for line in lines:
        if stage == 1:
            m = STAGE1_LINE.match(line)
            item = (int(m.group(2)), float(m.group(4)), int(m.group(5))) if m else None
        else:
            m = STAGE23_LINE.match(line)
            item = (int(m.group(2)), float(m.group(3)), int(m.group(4))) if m else None
        if item and item[0] > 0:
            out.append(item)
    return out


def analyse(batch_list):
    """-> dict(rows, busy, span, utilisation, throughput, saturated); None values if there is nothing to measure."""
    if not batch_list:
        return {"rows": 0, "busy": 0.0, "span": None, "utilisation": None, "throughput": None, "saturated": False,
                "batches": 0, "largest": 0}
    rows, busy = sum(r for r, _, _ in batch_list), sum(s for _, s, _ in batch_list)
    first_rows, first_secs, first_end = batch_list[0]
    span = (batch_list[-1][2] - (first_end - first_secs * 1000)) / 1000.0
    util = min(busy / span, 1.0) if span > 0 else None
    return {"rows": rows, "busy": busy, "span": span, "utilisation": util,
            "throughput": rows / span if span > 0 else None, "batches": len(batch_list),
            "largest": max(r for r, _, _ in batch_list),
            "saturated": bool(util is not None and util >= SATURATED_UTILISATION and rows >= MIN_ROWS)}


def first_send_ms(truth_csv):
    """send_ts_ms of the producer's first message, or None."""
    try:
        with open(truth_csv) as f:
            next(f)
            return int(next(f).rsplit(",", 1)[1])
    except (OSError, StopIteration, ValueError, IndexError):
        return None


def round_nice(x):
    return int(round(x / 50.0) * 50) if x >= 100 else int(round(x))


def main():
    ap = argparse.ArgumentParser(description="Find the maximum sustainable rate of the pipeline")
    ap.add_argument("--events", type=int, default=30000, help="stream length (default 30000)")
    ap.add_argument("--rate", type=int, default=50000, help="requested producer rate, far above what the pipeline can do")
    ap.add_argument("--run_id", default="probe")
    ap.add_argument("--partitions", type=int)
    ap.add_argument("--consumers", type=int)
    ap.add_argument("--key_mode", choices=["pickup_zone", "none"])
    ap.add_argument("--set", dest="sets", action="append", default=[], metavar="KEY=VALUE")
    ap.add_argument("--timeout", type=float, default=600)
    args = ap.parse_args()

    cmd = [sys.executable, str(ROOT / "scripts/run_experiment.py"), "--run_id", args.run_id, "--overwrite",
           "--rate", str(args.rate), "--events", str(args.events), "--timeout", str(args.timeout),
           "--set", "duplicate_rate=0", "--set", "delayed_event_rate=0"]
    overrides = [f"run_id={args.run_id}"]
    for flag, key, val in (("--partitions", "partitions", args.partitions), ("--consumers", "consumers", args.consumers),
                           ("--key_mode", "key_mode", args.key_mode)):
        if val is not None:
            cmd += [flag, str(val)]
            overrides.append(f"{key}={val}")
    for s in args.sets:
        cmd += ["--set", s]
    try:
        cfg = load_config(argv=[a for o in args.sets + overrides for a in ("--set", o)])
    except ConfigError as e:
        sys.exit(f"ERROR: {e}")
    results = Path(cfg.results_dir)
    run_dir = (results if results.is_absolute() else ROOT / results) / args.run_id

    out = tempfile.NamedTemporaryFile("w+", suffix=".log", prefix="probe_", delete=False)
    print(f"probe: {args.events} events requested at {args.rate}/s, {cfg.partitions} partitions, {cfg.consumers} consumers "
          f"(takes about a minute; run_experiment output: {out.name})", flush=True)
    proc = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, cwd=ROOT)
    try:
        rc = proc.wait()
    except KeyboardInterrupt:                      # run_experiment got the same Ctrl-C and stops everything itself
        print("\ninterrupted: waiting for run_experiment to stop everything ...", flush=True)
        proc.wait()
        sys.exit(130)
    if rc != 0:
        print(f"probe did not complete (run_experiment exit code {rc}). Its output:\n" + Path(out.name).read_text()[-1500:])
        sys.exit(rc)

    prod = read_json(run_dir / "producer_stats.json") or {}
    s1 = read_json(run_dir / "stage1_stats.json") or {}
    scale = (s1["events_in"] / s1["events_out"]) if s1.get("events_out") else 1.0      # raw messages per accepted event
    rows = []
    for stage, factor in ((1, 1.0), (2, scale), (3, scale)):
        a = analyse(batches(run_dir / f"stage{stage}.log", stage))
        a.update(stage=stage, capacity=a["throughput"] * factor if a["throughput"] else None)
        rows.append(a)

    print(f"\nProbe finished. The producer sent {prod.get('total_sent', 0):,} messages in {prod.get('main_phase_seconds')} s "
          f"({prod.get('actual_rate', 0):,.0f}/s actual, requested {args.rate:,}/s).")
    print(f"{'':>9}{'throughput':>13}{'active':>9}{'utilisation':>13}{'batches':>9}{'largest':>9}   verdict")
    for r in rows:
        thr = f"{r['capacity']:,.0f}/s" if r["capacity"] else "n/a"
        act = f"{r['span']:.1f} s" if r["span"] else "n/a"
        util = f"{100 * r['utilisation']:.0f}%" if r["utilisation"] is not None else "n/a"
        if r["rows"] < MIN_ROWS:
            verdict = f"too little data ({r['rows']} rows) to judge"
        elif r["saturated"]:
            verdict = "SATURATED: this is its capacity"
        else:
            verdict = "kept up with the stage before it: capacity is at least this"
        print(f"  stage {r['stage']}{thr:>13}{act:>9}{util:>13}{r['batches']:>9}{r['largest']:>9,}   {verdict}")
    sat = [r for r in rows if r["saturated"] and r["capacity"]]
    if not sat:
        print(f"\nNo stage was behind: the producer ({prod.get('actual_rate', 0):,.0f}/s) is the limit, or --events is too small "
              f"to build a backlog. Try a larger --events.")
        return
    bottleneck = min(sat, key=lambda r: r["capacity"])
    print(f"\nSlowest stage on its own: stage {bottleneck['stage']}, about {bottleneck['capacity']:,.0f} events/s.")
    t_first = first_send_ms(run_dir / "producer_truth.csv")
    t_last = max((b[-1][2] for b in (batches(run_dir / f"stage{i}.log", i) for i in (1, 2, 3)) if b), default=None)
    total = prod.get("total_sent")
    if not (t_first and t_last and total and t_last > t_first):
        print("Could not work out the end-to-end throughput (missing producer_truth.csv or stage log timestamps).")
        return
    e2e = total / ((t_last - t_first) / 1000.0)
    print(f"End to end: {total:,} messages from the producer's first send to the last stage finishing took "
          f"{(t_last - t_first) / 1000.0:.1f} s = {e2e:,.0f} events/s with {cfg.partitions} partitions and {cfg.consumers} consumers.")
    print("   (all stages share the CPU, so this is what the pipeline sustains; the plan-with number)")
    print(f"Suggested producer_rate: low {round_nice(0.5 * e2e):,} (comfortable), medium {round_nice(0.8 * e2e):,} "
          f"(close to capacity), high {round_nice(1.5 * e2e):,} (lag builds up).")
    print("   (the probe is a pointer: its end-to-end figure varies by about +-30% between runs and short runs are dominated by")
    print("    start-up lag. Confirm each rate with a full-length run and look at consumer_lag per window.)")
    print(f"Run folder (logs, stats): {run_dir}")


if __name__ == "__main__":
    main()
