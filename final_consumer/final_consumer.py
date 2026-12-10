#!/usr/bin/env python3
"""Final consumer: taxi.metrics + taxi.lsh -> one JSON line per window in results/results.jsonl, plus a console line.

    python3 final_consumer/final_consumer.py [--set run_id=P3-medium] [--idle-exit 30]

A plain Kafka consumer (no Spark, no consumer group, no offset commits). It reads both topics from the beginning every
time and skips every window already in results.jsonl, so stopping and restarting it is safe: it never writes a window
twice. Only reports of the configured run_id are used. results.jsonl is shared by all runs, so use a new run_id for
every run (a rerun with the same run_id would be skipped as "already written"), or delete the old lines.

Matching: a window needs its Stage 2 report (taxi.metrics, report_type "window_final") and its Stage 3 report (taxi.lsh,
report_type "lsh_window"). The first half waits up to PENDING_TIMEOUT_S for the other; after that, or at --idle-exit, the
line is written with the missing part null and "partial" set. Ctrl-C does not write partial lines (they complete when
the consumer is started again).

Field sources (after the exact fields come extras; see FIELDS below):
  run_id, window_start, window_end        Stage 2 window_final report
  events_processed                        Stage 2 report: events accepted by Stage 2 so far (cumulative at window close)
  producer_eps                            results/<run_id>/producer_stats.json "actual_rate" (the producer's own main-phase
                                          rate; running value while the producer is still sending, final after)
  stage2_eps, latency_p50_ms, _p95_ms     Stage 2 report "performance" (latency = now - producer_ts_ms of the window's events)
  consumer_lag                            Stage 2 report: taxi.clean lag at close (raw lag and the peaks are extras)
  bloom {fp_rate, fn_rate}                observed values from results/<run_id>/bloom_eval.json if scripts/eval_bloom.py has
                                          been run, else the filter's theoretical FP rate and fn_rate 0.0 (see bloom_source)
  sampling {...}                          reservoir with the LARGEST k, mean fare (all reservoirs: sampling_all)
  hll {...}                               Stage 2 report "hll"
  dgim {...}                              the MIDDLE query k of dgim_query_ks (5000 by default; all: dgim_all)
  lsh {...}                               Stage 3 report, first setting (20x5); all settings: lsh_settings
"""
import argparse
import json
import signal
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from confluent_kafka import Consumer, KafkaException, TopicPartition, OFFSET_BEGINNING  # noqa: E402

from common.config import ConfigError, load_config  # noqa: E402

PENDING_TIMEOUT_S = 60
FIELDS = ["run_id", "window_start", "window_end", "events_processed", "producer_eps", "stage2_eps", "consumer_lag",
          "latency_p50_ms", "latency_p95_ms", "bloom", "sampling", "hll", "dgim", "lsh"]


def under_root(p):
    p = Path(p)
    return p if p.is_absolute() else ROOT / p


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None


def build_record(metrics, lsh, run_dir):
    """The results.jsonl record: FIELDS in order, then extras. Either report may be None (partial line)."""
    m, l = metrics, lsh
    perf = (m or {}).get("performance") or {}
    lag = perf.get("consumer_lag") or {}
    producer = read_json(run_dir / "producer_stats.json")
    bloom_eval = read_json(run_dir / "bloom_eval.json")
    bloom_src = (m or {}).get("bloom")

    if bloom_eval and bloom_eval.get("by_arrival_order"):
        bloom = {"fp_rate": bloom_eval["by_arrival_order"]["fp_rate"], "fn_rate": bloom_eval["by_arrival_order"]["fn_rate"]}
        bloom_source = "observed (scripts/eval_bloom.py)"
    elif bloom_src:
        bloom = {"fp_rate": bloom_src.get("theoretical_fp_rate"), "fn_rate": 0.0}   # a Bloom filter has no false negatives
        bloom_source = "theoretical (no ground truth in the stream)"
    else:
        bloom, bloom_source = {"fp_rate": None, "fn_rate": None}, None

    reservoirs = ((m or {}).get("sampling") or {}).get("reservoirs") or []
    top = max(reservoirs, key=lambda r: r["k"]) if reservoirs else None
    sampling = ({"exact_mean_fare": top["fare"]["exact_mean"], "sample_mean_fare": top["fare"]["sample_mean"],
                 "error_pct": top["fare"]["error_pct"]} if top else {"exact_mean_fare": None, "sample_mean_fare": None, "error_pct": None})
    h = (m or {}).get("hll") or {}
    hll = {"exact_routes": h.get("exact_routes"), "estimate": h.get("estimate"), "error_pct": h.get("error_pct")}
    queries = sorted((((m or {}).get("dgim") or {}).get("queries") or []), key=lambda q: q["k"])
    q = queries[len(queries) // 2] if queries else None
    dgim = ({"k": q["k"], "exact_ones": q["exact_ones"], "estimate": q["estimate"], "error_pct": q["error_pct"]} if q
            else {"k": None, "exact_ones": None, "estimate": None, "error_pct": None})
    settings = (l or {}).get("settings") or []
    s0 = settings[0] if settings else None
    lsh_block = ({k: s0[k] for k in ("candidates", "true_pairs", "recall", "candidate_reduction")} if s0
                 else {"candidates": None, "true_pairs": None, "recall": None, "candidate_reduction": None})

    ref = m or l
    record = {
        "run_id": ref["run_id"], "window_start": ref["window_start"], "window_end": ref["window_end"],
        "events_processed": (m or {}).get("events_processed"),
        "producer_eps": producer.get("actual_rate") if producer else None,
        "stage2_eps": perf.get("stage2_eps"), "consumer_lag": lag.get("clean"),
        "latency_p50_ms": perf.get("latency_p50_ms"), "latency_p95_ms": perf.get("latency_p95_ms"),
        "bloom": bloom, "sampling": sampling, "hll": hll, "dgim": dgim, "lsh": lsh_block}
    record.update({  # ---- extras ----
        "report_id": (m or {}).get("report_id"), "lsh_report_id": (l or {}).get("report_id"),
        "partial": None if m and l else ("lsh_missing" if m else "metrics_missing"),
        "window_events": (m or {}).get("window_events"), "window_duplicates_marked": (m or {}).get("window_duplicates_marked"),
        "late_dropped": (m or {}).get("late_dropped"), "watermark": (m or {}).get("watermark"),
        "producer_eps_source": (None if not producer else
                                f"producer_stats.json ({'final' if producer.get('final', True) else 'running value'})"),
        "consumer_lag_raw": lag.get("raw"), "consumer_lag_max_clean": lag.get("max_clean_seen"),
        "consumer_lag_max_raw": lag.get("max_raw_seen"),
        "bloom_source": bloom_source, "bloom_detail": bloom_src,
        "sampling_k": top["k"] if top else None, "sampling_all": reservoirs,
        "dgim_all": queries, "diverse_fraction": (m or {}).get("diverse_fraction"),
        "lsh_zones_active": (l or {}).get("zones_active"), "lsh_possible_pairs": (l or {}).get("possible_pairs"),
        "lsh_settings": [{k: s.get(k) for k in ("name", "bands", "rows", "candidates", "true_pairs", "found_pairs", "recall",
                                                "candidate_precision", "candidate_reduction", "lsh_latency_ms",
                                                "exact_latency_ms")} for s in settings],
        "written_ts_ms": int(time.time() * 1000)})
    return record


def console_line(r):
    def f(x, spec=""):
        return "n/a" if x is None else format(x, spec)
    return (f"{r['run_id']} {r['window_start'][:16]} | events {f(r['events_processed'], ',')} | "
            f"hll {f(r['hll']['estimate'], '.0f')}/{f(r['hll']['exact_routes'])} ({f(r['hll']['error_pct'], '.1f')}%) | "
            f"dgim k={f(r['dgim']['k'])} {f(r['dgim']['estimate'], '.1f')}/{f(r['dgim']['exact_ones'])} | "
            f"fare err {f(r['sampling']['error_pct'], '.2f')}% | lsh {f(r['lsh']['candidates'])} cand, "
            f"{f(r['lsh']['true_pairs'])} true, recall {f(r['lsh']['recall'], '.2f')} | "
            f"p95 {f(r['latency_p95_ms'], '.0f')} ms | lag {f(r['consumer_lag'])} | "
            f"prod {f(r['producer_eps'], '.0f')}/s{' | PARTIAL ' + r['partial'] if r['partial'] else ''}")


def main():
    ap = argparse.ArgumentParser(description="taxi.metrics + taxi.lsh -> results/results.jsonl")
    ap.add_argument("--idle-exit", type=float, default=0.0,
                    help="exit after this many seconds without a new report (writing windows that are still half-matched "
                         "as partial); default: run until Ctrl-C")
    args, _ = ap.parse_known_args()
    cfg = load_config()
    out_path = under_root(cfg.results_dir) / "results.jsonl"
    run_dir = under_root(cfg.results_dir) / cfg.run_id
    out_path.parent.mkdir(parents=True, exist_ok=True)

    written_ids, written_windows = set(), set()
    if out_path.exists():
        for line in open(out_path):
            try:
                d = json.loads(line)
            except ValueError:
                continue
            written_ids.update(i for i in (d.get("report_id"), d.get("lsh_report_id")) if i)
            written_windows.add((d.get("run_id"), d.get("window_start")))
    print(f"final consumer: {cfg.topics.metrics} + {cfg.topics.lsh} -> {out_path} (run_id {cfg.run_id}); "
          f"{len(written_windows)} windows already in the file will be skipped", flush=True)

    consumer = Consumer({"bootstrap.servers": cfg.bootstrap_servers, "group.id": "final-consumer",
                         "enable.auto.commit": False, "log_level": 0, "broker.address.family": "v4"})
    try:
        md = consumer.list_topics(timeout=10).topics            # no topic argument: never auto-creates
    except KafkaException:
        sys.exit(f"ERROR: cannot reach Kafka at {cfg.bootstrap_servers}. Start it with scripts/kafka_start.sh")
    for t in (cfg.topics.metrics, cfg.topics.lsh):
        if t not in md:
            sys.exit(f"ERROR: topic {t} does not exist. Create it with scripts/topics.py")
    consumer.assign([TopicPartition(t, p, OFFSET_BEGINNING) for t in (cfg.topics.metrics, cfg.topics.lsh)
                     for p in md[t].partitions])

    stop = []
    signal.signal(signal.SIGINT, lambda *_: stop.append(1))
    signal.signal(signal.SIGTERM, lambda *_: stop.append(1))
    pending = {}                       # window_start -> {"metrics": report, "lsh": report, "first_seen": time}
    counts = {"written": 0, "partial": 0, "skipped": 0}
    last_activity = time.time()

    def write(window_start, half):
        record = build_record(half.get("metrics"), half.get("lsh"), run_dir)
        with open(out_path, "a") as f:
            f.write(json.dumps(record, separators=(",", ":")) + "\n")
            f.flush()
        written_windows.add((cfg.run_id, window_start))
        counts["written"] += 1
        counts["partial"] += bool(record["partial"])
        print(console_line(record), flush=True)

    while not stop:
        msg = consumer.poll(1.0)
        if msg is not None and not msg.error():
            try:
                rep = json.loads(msg.value())
            except ValueError:
                rep = None
            kind = None
            if rep and rep.get("run_id") == cfg.run_id:
                if msg.topic() == cfg.topics.metrics and rep.get("report_type") == "window_final":
                    kind = "metrics"
                elif msg.topic() == cfg.topics.lsh and rep.get("report_type") == "lsh_window":
                    kind = "lsh"
            if kind:
                last_activity = time.time()
                key = rep["window_start"]
                if rep["report_id"] in written_ids or (cfg.run_id, key) in written_windows:
                    counts["skipped"] += 1
                else:
                    half = pending.setdefault(key, {"first_seen": time.time()})
                    half.setdefault(kind, rep)                    # a replayed report for the same window is ignored
                    if "metrics" in half and "lsh" in half:
                        write(key, pending.pop(key))
        now = time.time()
        for key in [k for k, h in pending.items() if now - h["first_seen"] > PENDING_TIMEOUT_S]:
            print(f"WARNING: window {key} still has only one half after {PENDING_TIMEOUT_S}s, writing it as partial", file=sys.stderr)
            write(key, pending.pop(key))
        if args.idle_exit and now - last_activity > args.idle_exit:
            for key in sorted(pending):
                write(key, pending.pop(key))
            break
    consumer.close()
    print(f"final consumer done: wrote {counts['written']} windows ({counts['partial']} partial), "
          f"skipped {counts['skipped']} reports already written, {len(pending)} half-matched windows left unwritten", flush=True)


if __name__ == "__main__":
    try:
        main()
    except ConfigError as e:
        sys.exit(f"ERROR: {e}")
