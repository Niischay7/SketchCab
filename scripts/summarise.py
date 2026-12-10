#!/usr/bin/env python3
"""Collect every run into results/experiment_summary.csv, one row per run.

    python3 scripts/summarise.py [--set results_dir=...] [--out path.csv] [--include-incomplete]

Reads every <results_dir>/<run_id>/ folder and <results_dir>/results.jsonl. A folder counts as a run if it has a
producer_stats.json; a run whose producer did not finish (Ctrl-C, crash) is skipped with a warning unless
--include-incomplete is given. Blank cells mean the source was missing. Rows are sorted by run_id.

Columns and where they come from:
  run_id, partitions, key_mode, requested_rate, produced_eps, skew   producer_stats.json (produced_eps = actual_rate)
  consumers                  run_summary.json (written by run_experiment.py), else "local[N]" in a stage log, else blank
  stage1_eps, stage2_eps     stage1_stats.json eps_overall, stage2_stats.json eps (events consumed / seconds since the
                             process's first batch, so the idle tail at the end is included)
  max_lag_raw, max_lag_clean largest consumer_lag_max_raw / _clean in the run's results.jsonl lines (peak lag seen)
  p50_ms, p95_ms             the windows' latency_p50_ms / latency_p95_ms averaged, weighted by window_events. Percentiles
                             per window are all the pipeline keeps, so these are an approximation of the run-level values
  hll_err_pct                mean over windows of hll.error_pct (absolute error)
  dgim_err_pct_k<k>          mean over windows of the DGIM error for each query k (default 1000, 5000, 10000)
  sampling_err_pct           mean over windows of sampling.error_pct (mean fare of the largest reservoir)
  lsh_recall_20x5, _alt      pooled recall: pairs found / true pairs summed over the run's windows, for the first
                             (lsh_bands x lsh_rows) and the second (lsh_alt_bands x lsh_alt_rows) setting
  late_dropped               stage2_stats.json late_dropped (events dropped because their window had already closed)
Only windows that closed are in results.jsonl; windows still open at the end of the stream are not counted.
"""
import argparse
import csv
import json
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.config import ConfigError, load_config  # noqa: E402

BASE_COLUMNS = ["run_id", "partitions", "consumers", "key_mode", "requested_rate", "produced_eps", "stage1_eps",
                "stage2_eps", "max_lag_raw", "max_lag_clean", "p50_ms", "p95_ms", "skew", "hll_err_pct"]
TAIL_COLUMNS = ["sampling_err_pct", "lsh_recall_20x5", "lsh_recall_alt", "late_dropped"]


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None


def mean(values):
    values = [v for v in values if v is not None]
    return sum(values) / len(values) if values else None


def weighted_mean(pairs):
    pairs = [(v, w) for v, w in pairs if v is not None and w]
    total = sum(w for _, w in pairs)
    return sum(v * w for v, w in pairs) / total if total else None


def consumers_of(run_dir, summary):
    if summary and (summary.get("settings") or {}).get("consumers") is not None:
        return summary["settings"]["consumers"]
    for log in ("stage2.log", "stage1.log", "stage3.log"):
        try:
            m = re.search(r"local\[(\d+)\]", (run_dir / log).read_text(errors="replace"))
        except OSError:
            continue
        if m:
            return int(m.group(1))
    return None


def pooled_recall(lines, index):
    found = true = 0
    for l in lines:
        settings = l.get("lsh_settings") or []
        if len(settings) > index and settings[index].get("true_pairs") is not None:
            found += settings[index].get("found_pairs") or 0
            true += settings[index]["true_pairs"]
    return found / true if true else None


def build_row(run_dir, lines, dgim_ks):
    prod = read_json(run_dir / "producer_stats.json") or {}
    summary = read_json(run_dir / "run_summary.json")
    s1, s2 = read_json(run_dir / "stage1_stats.json") or {}, read_json(run_dir / "stage2_stats.json") or {}
    weights = [(l.get("window_events") or 0) for l in lines]
    row = {
        "run_id": run_dir.name, "partitions": prod.get("partitions"), "consumers": consumers_of(run_dir, summary),
        "key_mode": prod.get("key_mode"), "requested_rate": prod.get("requested_rate"),
        "produced_eps": prod.get("actual_rate"), "stage1_eps": s1.get("eps_overall"), "stage2_eps": s2.get("eps"),
        "max_lag_raw": max((l["consumer_lag_max_raw"] for l in lines if l.get("consumer_lag_max_raw") is not None), default=None),
        "max_lag_clean": max((l["consumer_lag_max_clean"] for l in lines if l.get("consumer_lag_max_clean") is not None), default=None),
        "p50_ms": weighted_mean(zip([l.get("latency_p50_ms") for l in lines], weights)),
        "p95_ms": weighted_mean(zip([l.get("latency_p95_ms") for l in lines], weights)),
        "skew": prod.get("skew"), "hll_err_pct": mean([(l.get("hll") or {}).get("error_pct") for l in lines]),
        "sampling_err_pct": mean([(l.get("sampling") or {}).get("error_pct") for l in lines]),
        "lsh_recall_20x5": pooled_recall(lines, 0), "lsh_recall_alt": pooled_recall(lines, 1),
        "late_dropped": s2.get("late_dropped")}
    if row["late_dropped"] is None and lines:
        row["late_dropped"] = lines[-1].get("late_dropped")
    for k in dgim_ks:
        errs = [q["error_pct"] for l in lines for q in (l.get("dgim_all") or []) if q.get("k") == k]
        row[f"dgim_err_pct_k{k}"] = mean(errs)
    return row


def fmt(v):
    if v is None:
        return ""
    return f"{v:.4f}".rstrip("0").rstrip(".") if isinstance(v, float) else v


def main():
    ap = argparse.ArgumentParser(description="results/<run_id>/ folders + results.jsonl -> results/experiment_summary.csv")
    ap.add_argument("--out", help="CSV to write (default: <results_dir>/experiment_summary.csv)")
    ap.add_argument("--include-incomplete", action="store_true", help="also summarise runs whose producer did not finish")
    args, _ = ap.parse_known_args()
    cfg = load_config()
    results_dir = Path(cfg.results_dir)
    results_dir = results_dir if results_dir.is_absolute() else ROOT / results_dir
    out_path = Path(args.out) if args.out else results_dir / "experiment_summary.csv"

    by_run = {}
    jsonl = results_dir / "results.jsonl"
    if jsonl.exists():
        for line in open(jsonl):
            try:
                d = json.loads(line)
            except ValueError:
                continue
            by_run.setdefault(d.get("run_id"), []).append(d)

    run_dirs = sorted(p for p in results_dir.iterdir() if p.is_dir() and (p / "producer_stats.json").exists()) \
        if results_dir.exists() else []
    if not run_dirs:
        sys.exit(f"ERROR: no run folders (with a producer_stats.json) in {results_dir}")
    dgim_ks = sorted({q["k"] for lines in by_run.values() for l in lines for q in (l.get("dgim_all") or []) if q.get("k")}
                     or set(cfg.dgim_query_ks))
    columns = BASE_COLUMNS + [f"dgim_err_pct_k{k}" for k in dgim_ks] + TAIL_COLUMNS

    rows = []
    for run_dir in run_dirs:
        prod = read_json(run_dir / "producer_stats.json") or {}
        if not args.include_incomplete and (prod.get("final") is False or prod.get("interrupted")):
            print(f"skipped {run_dir.name}: the producer did not finish (use --include-incomplete to keep it)")
            continue
        rows.append(build_row(run_dir, by_run.get(run_dir.name, []), dgim_ks))
        if not by_run.get(run_dir.name):
            print(f"note: {run_dir.name} has no lines in results.jsonl, so its window-based columns are blank")

    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_suffix(".tmp")
    with open(tmp, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(columns)
        for r in rows:
            w.writerow([fmt(r.get(c)) for c in columns])
    os.replace(tmp, out_path)

    print(f"wrote {out_path}: {len(rows)} runs")
    short = {"requested_rate": "rate", "produced_eps": "prod/s", "stage1_eps": "s1/s", "stage2_eps": "s2/s",
             "max_lag_raw": "lag_raw", "max_lag_clean": "lag_cln", "hll_err_pct": "hll%", "sampling_err_pct": "samp%",
             "lsh_recall_20x5": "rec20x5", "lsh_recall_alt": "recAlt", "late_dropped": "late"}
    names = [short.get(c, c.replace("dgim_err_pct_k", "dgim%k").replace("partitions", "parts").replace("consumers", "cons")
                       .replace("key_mode", "key")) for c in columns]
    cells = [[str(fmt(round(r.get(c), 2) if isinstance(r.get(c), float) else r.get(c))) for c in columns] for r in rows]
    widths = [max(len(n), *(len(row[i]) for row in cells)) for i, n in enumerate(names)]
    print("  ".join(n.rjust(widths[i]) for i, n in enumerate(names)))
    for row in cells:
        print("  ".join(c.rjust(widths[i]) for i, c in enumerate(row)))


if __name__ == "__main__":
    try:
        main()
    except ConfigError as e:
        sys.exit(f"ERROR: {e}")
