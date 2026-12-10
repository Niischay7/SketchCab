#!/usr/bin/env python3
"""Draw architecture.png: producer -> topics -> stages -> final consumer -> results.jsonl.

    python3 scripts/make_architecture.py [--out architecture.png] [--set partitions=4 ...]

Partition counts come from config.yaml (taxi.raw and taxi.clean use `partitions`, taxi.metrics and taxi.lsh use 1) and the
topic names from the config too, so the picture follows the settings. Needs matplotlib.
"""
import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import Ellipse, FancyArrowPatch, FancyBboxPatch, Rectangle  # noqa: E402

from common.config import ConfigError, load_config  # noqa: E402

PROC, TOPIC, FILE, CONF = "#dbe9f6", "#fde8c8", "#e6e6e6", "#f3f3f3"        # fills
EDGE, ARROW, TEXT, MUTED = "#2b4c6f", "#33475b", "#1d2733", "#5b6770"


def box(ax, cx, cy, w, title, lines=(), fill=PROC, edge=EDGE):
    """A rounded box whose height follows its text, so nothing overflows. Returns (left, right, top, bottom)."""
    h = 8.0 + 2.9 * len(lines)
    ax.add_patch(FancyBboxPatch((cx - w / 2, cy - h / 2), w, h, boxstyle="round,pad=0.02,rounding_size=1.2", fc=fill, ec=edge, lw=1.6, zorder=2))
    ax.text(cx, cy + h / 2 - 2.0, title, ha="center", va="top", fontsize=11, fontweight="bold", color=TEXT, zorder=3)
    for i, line in enumerate(lines):
        ax.text(cx, cy + h / 2 - 5.6 - 2.9 * i, line, ha="center", va="top", fontsize=8, color=MUTED, zorder=3)
    return cx - w / 2, cx + w / 2, cy + h / 2, cy - h / 2


def topic(ax, cx, cy, name, partitions, w=15.0, h=13.0):
    """A cylinder; partitions are drawn as slices inside it."""
    ell = 2.4
    ax.add_patch(Rectangle((cx - w / 2, cy - h / 2 + ell / 2), w, h - ell, fc=TOPIC, ec=EDGE, lw=1.6, zorder=2))
    ax.add_patch(Ellipse((cx, cy - h / 2 + ell / 2), w, ell, fc=TOPIC, ec=EDGE, lw=1.6, zorder=2))
    ax.add_patch(Ellipse((cx, cy + h / 2 - ell / 2), w, ell, fc="#fff3de", ec=EDGE, lw=1.6, zorder=3))
    for i in range(1, partitions):
        x = cx - w / 2 + w * i / partitions
        ax.plot([x, x], [cy - h / 2 + ell / 2 + 0.6, cy + h / 2 - ell / 2 - 0.6], color=EDGE, lw=0.9, ls=(0, (3, 2)), zorder=3)
    ax.text(cx, cy + h / 2 + 0.6, name, ha="center", va="bottom", fontsize=10.5, fontweight="bold", color=TEXT, zorder=4)   # above, so the slices stay readable
    ax.text(cx, cy - h / 2 - 1.2, f"{partitions} partition{'s' if partitions != 1 else ''}", ha="center", va="top", fontsize=9, color=MUTED)


def arrow(ax, p1, p2, label=None, dashed=False, rad=0.0, label_xy=None, ha="center"):
    ax.add_patch(FancyArrowPatch(p1, p2, arrowstyle="-|>", mutation_scale=16, lw=1.7, color=ARROW, zorder=1,
                                 connectionstyle=f"arc3,rad={rad}", linestyle=(0, (4, 3)) if dashed else "-"))
    if label:
        x, y = label_xy or ((p1[0] + p2[0]) / 2, (p1[1] + p2[1]) / 2 + 1.5)
        ax.text(x, y, label, ha=ha, va="bottom", fontsize=8, color=MUTED, zorder=4)


def main():
    ap = argparse.ArgumentParser(description="Draw architecture.png")
    ap.add_argument("--out", default=str(ROOT / "architecture.png"))
    args, _ = ap.parse_known_args()
    cfg = load_config()
    parts = cfg.partitions

    fig, ax = plt.subplots(figsize=(24, 9.6))
    ax.set_xlim(0, 190)
    ax.set_ylim(-4, 92)
    ax.axis("off")
    ax.text(95, 91, "Real-time taxi stream analytics: Kafka + PySpark Structured Streaming", ha="center", va="top", fontsize=17, fontweight="bold", color=TEXT)
    ax.text(95, 86.5, "every arrow after the producer is a Kafka topic: each stage reads one topic and writes the next", ha="center", va="top", fontsize=11, color=MUTED)

    y_main, y_up, y_low = 44, 63, 27
    data = box(ax, 9, y_main, 14, "Taxi data", ["NYC yellow trips", "parquet / csv"], fill=FILE, edge=MUTED)
    prod = box(ax, 31, y_main, 22, "Producer", ["replays in event-time order", f"key = {cfg.key_mode}",
                                              f"{round(cfg.duplicate_rate * 100)}% duplicates", f"{round(cfg.delayed_event_rate * 100)}% delayed (1-{cfg.max_delay_seconds} s)",
                                              "writes stats + truth files"])
    topic(ax, 53, y_main, cfg.topics.raw, parts, w=13)
    st1 = box(ax, 77, y_main, 25, "Stage 1", ["clean + enrich", "validate (8 reject reasons)", "route_key, duration, slow bit", "Bloom filter on event_id:", "marks duplicates, never drops", "PySpark foreachBatch"])
    topic(ax, 101, y_main, cfg.topics.clean, parts, w=13)
    st2 = box(ax, 127, y_up, 28, "Stage 2: analytics", ["event-time windows + watermark", "reservoir sampling + exact baselines", "event vs entity sampling",
                                                       "HyperLogLog: distinct routes", "DGIM: slow trips in the last k", "state pickled every batch"])
    st3 = box(ax, 127, y_low, 28, "Stage 3: similarity", ["same windows + watermark", "MinHash, 100 hashes",
                                                          f"LSH {cfg.lsh_bands}x{cfg.lsh_rows_per_band} and {cfg.lsh_alt_bands}x{cfg.lsh_alt_rows}, exact verify"])
    topic(ax, 155, y_up, cfg.topics.metrics, 1, w=14, h=12)
    topic(ax, 155, y_low, cfg.topics.lsh, 1, w=14, h=12)
    fin = box(ax, 179, y_main, 18, "Final consumer", ["plain Kafka consumer", "matches the two reports", "of each window", "skips repeats (report_id)"])
    cfgbox = box(ax, 50, 6, 74, "config.yaml", ["one file for every parameter; --set key=value overrides it for any process"], fill=CONF, edge=MUTED)
    resbox = box(ax, 140, 6, 80, "results/", ["results.jsonl: one JSON per window   |   experiment_summary.csv   |   <run_id>/ logs and stats"], fill=FILE, edge=MUTED)

    arrow(ax, (data[1] + 0.5, y_main), (prod[0] - 0.5, y_main), "file")
    arrow(ax, (prod[1] + 0.5, y_main), (53 - 6.5 - 0.5, y_main), "send", label_xy=(prod[1] + 2.6, y_main + 1.2))
    arrow(ax, (53 + 6.5 + 0.5, y_main), (st1[0] - 0.5, y_main))
    arrow(ax, (st1[1] + 0.5, y_main), (101 - 6.5 - 0.5, y_main))
    arrow(ax, (101 + 6.5 + 0.5, y_main + 2), (st2[0] - 0.5, y_up - 3), rad=-0.18)
    arrow(ax, (101 + 6.5 + 0.5, y_main - 2), (st3[0] - 0.5, y_low + 1), rad=0.18)
    arrow(ax, (st2[1] + 0.5, y_up), (155 - 7 - 0.5, y_up))
    arrow(ax, (st3[1] + 0.5, y_low), (155 - 7 - 0.5, y_low))
    arrow(ax, (155 + 7 + 0.5, y_up - 1), (fin[0] + 4, fin[2] + 0.5), rad=-0.2)
    arrow(ax, (155 + 7 + 0.5, y_low + 1), (fin[0] + 4, fin[3] - 0.5), rad=0.2)
    arrow(ax, (179, fin[3] - 0.5), (172, resbox[2] + 0.5), "appends results.jsonl, prints one line per window", rad=0.1, label_xy=(172.5, 14.0), ha="right")
    ax.text(95, -0.8, "group ids: stage1-clean, stage2-analytics, stage3-lsh, final-consumer (Spark also keeps offsets in checkpoints/<run_id>/)   |   "
            "Kafka: single-node KRaft, native, no Docker   |   latency = report time - producer_ts_ms",
            ha="center", va="top", fontsize=8.6, color=MUTED, style="italic")

    fig.savefig(args.out, dpi=130, bbox_inches="tight", facecolor="white")
    print(f"wrote {args.out}")


if __name__ == "__main__":
    try:
        main()
    except ConfigError as e:
        sys.exit(f"ERROR: {e}")
