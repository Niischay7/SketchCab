#!/usr/bin/env python3
"""Simple charts from results/experiment_summary.csv (and results/restart/lag_timeline.csv) into results/plots/.

    python3 scripts/make_plots.py [--set results_dir=...] [--out-dir results/plots]

  p_runs_throughput_p95.png    P1-P4 (and the P3R repeat, hatched): events/s of producer, Stage 1 and Stage 2, and p95 latency
  key_skew.png                 K1 (key pickup_zone) vs K2 (no key): share of messages in the busiest partition
  rate_lag_latency.png         LOW / MEDIUM / HIGH: peak lag of taxi.raw and taxi.clean, p50 and p95 latency
  restart_lag_timeline.png     taxi.clean lag over time around the Stage 2 kill and restart (from scripts/restart_test.sh)
A chart is skipped, with a message, if its runs are not in the CSV. The runs are single runs: compare the P3 and P3R bars to see
how much two identical runs differ before reading anything into smaller differences. Needs matplotlib.
"""
import argparse
import csv
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from common.config import ConfigError, load_config  # noqa: E402

BLUE, ORANGE, GREEN, RED, PURPLE, GREY = "#0072B2", "#E69F00", "#009E73", "#D55E00", "#CC79A7", "#7f8c8d"
plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
                     "grid.alpha": 0.25, "axes.axisbelow": True, "figure.dpi": 110})


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def label_bars(ax, bars, fmt="{:,.0f}", size=8):
    for b in bars:
        h = b.get_height()
        if h is None or h != h:
            continue
        ax.annotate(fmt.format(h), (b.get_x() + b.get_width() / 2, h), ha="center", va="bottom", fontsize=size,
                    xytext=(0, 2), textcoords="offset points")


def run_label(r):
    parts = [f"{r['partitions']} part" if r.get("partitions") else "", f"{r['consumers']} cons" if r.get("consumers") else ""]
    extra = " / ".join(p for p in parts if p)
    rate = f"{num(r.get('requested_rate')):,.0f}/s" if num(r.get("requested_rate")) else ""
    return "\n".join(x for x in (r["run_id"], extra, rate) if x)


def grouped(ax, rows, series, width=0.8, hatch_ids=(), short=False):
    """Grouped bars: one group per row, one bar per (column, name, colour) in series."""
    n = len(series)
    w = width / n
    xs = list(range(len(rows)))
    for j, (col, name, colour) in enumerate(series):
        vals = [num(r.get(col)) for r in rows]
        bars = ax.bar([x - width / 2 + w * (j + 0.5) for x in xs], [v if v is not None else 0 for v in vals], w, label=name, color=colour)
        for bar, r in zip(bars, rows):
            if r["run_id"] in hatch_ids:
                bar.set_hatch("//")
                bar.set_alpha(0.75)
        label_bars(ax, bars, size=7 if n > 2 else 8)
    ax.set_xticks(xs)
    ax.set_xticklabels([r["run_id"] if short else run_label(r) for r in rows], fontsize=8.5)
    return xs


def save(fig, path, notes=None):
    if notes:
        fig.text(0.01, 0.005, notes, fontsize=8, color=GREY, va="bottom")
    fig.tight_layout(rect=(0, 0.04 if notes else 0, 1, 1))
    fig.savefig(path, dpi=140, facecolor="white")
    plt.close(fig)
    print(f"wrote {path}")


def chart_p_runs(rows, out):
    want = [r for r in (rows.get(k) for k in ("P1", "P2", "P3", "P4", "P3R")) if r]
    if len(want) < 2:
        print("skipped p_runs_throughput_p95.png: needs at least two of P1, P2, P3, P4 in the CSV")
        return
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(13, 5.2), gridspec_kw={"width_ratios": [1.6, 1]})
    grouped(a1, want, [("produced_eps", "producer", GREY), ("stage1_eps", "Stage 1", BLUE), ("stage2_eps", "Stage 2", ORANGE)], hatch_ids=("P3R",))
    a1.set_ylabel("events per second")
    a1.set_title("Throughput by partitions / consumers")
    a1.legend(frameon=False, ncol=3, loc="upper center", bbox_to_anchor=(0.5, -0.17))
    grouped(a2, want, [("p95_ms", "p95 latency", RED)], hatch_ids=("P3R",), short=True)
    a2.set_ylabel("milliseconds (now - producer_ts_ms)")
    a2.set_title("p95 end-to-end latency")
    note = "hatched = P3R, a repeat of P3: the gap between P3 and P3R is the noise between identical runs."
    save(fig, out / "p_runs_throughput_p95.png", note if "P3R" in rows else "single runs; no repeat in the CSV to show the noise.")


def chart_keys(rows, out):
    want = [r for r in (rows.get(k) for k in ("K1", "K2")) if r]
    if len(want) < 2:
        print("skipped key_skew.png: needs K1 and K2 in the CSV")
        return
    fig, ax = plt.subplots(figsize=(6.4, 4.8))
    bars = ax.bar([f"K1: key = pickup_zone", "K2: no key (round-robin)"], [num(r["skew"]) or 0 for r in want], 0.5, color=[BLUE, ORANGE])
    label_bars(ax, bars, "{:.3f}", 10)
    parts = num(want[0].get("partitions")) or 4
    ax.axhline(1 / parts, color=GREY, ls="--", lw=1.2)
    ax.text(0.5, 1 / parts + 0.004, f"perfect balance, 1/{parts:.0f}", ha="center", va="bottom", fontsize=8.5, color=GREY)
    ax.set_ylabel("share of messages in the busiest partition")
    ax.set_ylim(0, max(0.4, max(num(r["skew"]) or 0 for r in want) * 1.25))
    ax.set_title("Partition skew by Kafka key")
    detail = "; ".join(f"{r['run_id']}: Stage 2 {num(r.get('stage2_eps')) or 0:,.0f}/s" for r in want)
    save(fig, out / "key_skew.png", detail)


def chart_rates(rows, out):
    want = [r for r in (rows.get(k) for k in ("LOW", "MEDIUM", "HIGH")) if r]
    if len(want) < 2:
        print("skipped rate_lag_latency.png: needs at least two of LOW, MEDIUM, HIGH in the CSV")
        return
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(12.5, 5))
    grouped(a1, want, [("max_lag_raw", "taxi.raw", GREY), ("max_lag_clean", "taxi.clean", BLUE)])
    a1.set_ylabel("events waiting at the worst moment")
    a1.set_title("Peak consumer lag")
    a1.legend(frameon=False)
    grouped(a2, want, [("p50_ms", "p50", GREEN), ("p95_ms", "p95", RED)])
    a2.set_ylabel("milliseconds (now - producer_ts_ms)")
    a2.set_title("End-to-end latency")
    a2.legend(frameon=False)
    save(fig, out / "rate_lag_latency.png", "latency per run = windows' percentiles averaged, weighted by events (an approximation); a run starts with a few slow batches while the JVMs warm up.")


def chart_restart(timeline, out):
    rows = list(csv.DictReader(open(timeline)))
    if len(rows) < 3:
        print(f"skipped restart_lag_timeline.png: {timeline} has too few rows")
        return
    t = [num(r["t_s"]) for r in rows]
    lag = [num(r["lag_clean"]) or 0 for r in rows]
    phase = [r["phase"] for r in rows]
    fig, ax = plt.subplots(figsize=(11, 4.8))
    ax.plot(t, lag, color=BLUE, lw=2, label="lag on taxi.clean (events Stage 2 has not processed yet)")
    def span(name):
        idx = [i for i in range(len(t)) if phase[i] == name]
        return (t[idx[0]], t[idx[-1]] + (t[idx[-1] + 1] - t[idx[-1]] if idx[-1] + 1 < len(t) else 0)) if idx else None
    down, starting = span("down"), span("restarting")
    if down:
        ax.axvspan(*down, color=RED, alpha=0.12, label="Stage 2 down (kill -9)")
        ax.axvline(down[0], color=RED, lw=1.4)
    if starting:
        ax.axvspan(*starting, color=ORANGE, alpha=0.18, label="Stage 2 restarting (JVM + Spark start-up)")
        ax.axvline(starting[0], color=GREEN, lw=1.4, label="restart command")
        ax.axvline(starting[1], color=GREEN, lw=1.4, ls="--", label="Stage 2 running again")
    ax.set_xlabel("seconds since the first sample")
    ax.set_ylabel("lag in events")
    ax.set_title("Stage 2 killed and restarted with the same checkpoint and state file")
    ax.legend(frameon=False, loc="upper right")
    save(fig, out / "restart_lag_timeline.png")


def main():
    ap = argparse.ArgumentParser(description="Charts from experiment_summary.csv")
    ap.add_argument("--out-dir", help="default: <results_dir>/plots")
    args, _ = ap.parse_known_args()
    cfg = load_config()
    results = Path(cfg.results_dir)
    results = results if results.is_absolute() else ROOT / results
    out = Path(args.out_dir) if args.out_dir else results / "plots"
    summary, timeline = results / "experiment_summary.csv", results / "restart" / "lag_timeline.csv"
    if not summary.exists() and not timeline.exists():
        sys.exit(f"ERROR: neither {summary} nor {timeline} found. Run scripts/summarise.py (or scripts/run_experiments.sh) first")
    out.mkdir(parents=True, exist_ok=True)
    if summary.exists():
        rows = {r["run_id"]: r for r in csv.DictReader(open(summary))}
        chart_p_runs(rows, out)
        chart_keys(rows, out)
        chart_rates(rows, out)
    else:
        print(f"note: {summary} not found, so the P, K and rate charts are skipped (run scripts/summarise.py)")
    if timeline.exists():
        chart_restart(timeline, out)
    else:
        print(f"skipped restart_lag_timeline.png: {timeline} not found (run scripts/restart_test.sh)")


if __name__ == "__main__":
    try:
        main()
    except ConfigError as e:
        sys.exit(f"ERROR: {e}")
