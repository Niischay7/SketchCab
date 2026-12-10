#!/usr/bin/env python3
"""Stage 2: taxi.clean -> streaming analytics -> taxi.metrics (PySpark Structured Streaming, foreachBatch).

    python3 stage2_stream_analytics/stage2.py [--set run_id=P3-medium] [--set allowed_lateness_seconds=600] ...

Everything the job remembers lives in ONE Python object (Stage2State) that is pickled to
checkpoint_dir/stage2_state.pkl after every batch (the previous copy is kept as stage2_state.prev.pkl).
Spark's own checkpoint (checkpoint_dir/stage2) only holds the Kafka offsets. Delete checkpoint_dir whenever the
topics are recreated. If config values that shape the state (reservoir_sizes, dgim_max_window, window_minutes,
hll_precision, diverse_min_dropoffs) differ from the saved state, the job refuses to start.

Per batch (runs on the driver):
  1. Rows are sorted by Kafka (offset, partition) and fed one by one through: reservoirs + exact means (whole
     stream), DGIM + exact deque (whole stream), and the 60-minute event-time window the event belongs to
     (HLL + exact route set, exact / event-sample / entity-sample of the diverse fraction, latencies).
  2. Watermark = max event_time seen - allowed_lateness_seconds. After the batch, every window whose end is
     <= the watermark is closed and a "window_final" report is published. An event whose window was already
     closed when its batch started is counted as late_dropped (and logged); it is excluded from every statistic.
  3. A "periodic" report is published if report_interval_seconds have passed since the last one (also while the
     stream is idle, so the last batch is always reported), then the state is pickled.
Reports are published BEFORE the state is saved: after a crash a replayed batch may publish a report twice, but
report ids are stable (run_id + type + sequence or window start), so a consumer can drop repeats.

Allowed lateness is in EVENT-time seconds. The producer delays events by up to max_delay_seconds of REAL time and
sends a duplicate up to 5 s after its original (which can itself be delayed); each of Stage 1 and Stage 2 adds up to
one 1 s batch. The replay runs much faster than the taxi clock: at 1,000 events/s the January data advances about
720 event-seconds per real second. Rule of thumb:
    allowed_lateness_seconds >= (max_delay_seconds + 5 + 2) * producer_rate / (events per event-second in the data)
which is about 19,500 for the defaults (config.yaml uses 21,600). Tested: with 7,200 s at 3,000 events/s and a 2 s
max delay, 220 of 59,938 events were dropped as late, 197 of them copies of duplicated events.
"""
import json
import os
import pickle
import signal
import subprocess
import sys
import threading
import time
from collections import Counter, deque
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import numpy as np  # noqa: E402
from confluent_kafka import Consumer, TopicPartition  # noqa: E402

from common.config import ConfigError, load_config  # noqa: E402
from common.dgim import DGIM  # noqa: E402
from common.hll import HyperLogLog  # noqa: E402
from common.reservoir import ReservoirSampler, RunningMean, percent_error  # noqa: E402
from common.sampling import EntitySampler, EventSampler, ExactWindow, entity_q_for_budget  # noqa: E402

TIME_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"
TRIGGER = "1 second"
DGIM_R = 2                   # at most r buckets of each size
RESERVOIR_SEED = 1000        # the reservoir of size k uses seed RESERVOIR_SEED + k
ENTITY_SEED = 0              # hash salt of the entity sampler
LAG_TIMEOUT_S = 5


def ensure_java():
    """Spark needs JDK 17+ (same logic as stage1.py)."""
    def major(home):
        out = subprocess.run([f"{home}/bin/java", "-version"], capture_output=True, text=True).stderr
        try:
            return int(out.split('version "')[1].split(".")[0].split('"')[0])
        except (IndexError, ValueError):
            return 0

    try:
        found = subprocess.run(["/usr/libexec/java_home", "-v", "17"], capture_output=True, text=True).stdout.strip()
    except OSError:
        found = ""
    for home in (os.environ.get("JAVA_HOME"), "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home",
                 found, "/opt/homebrew/opt/openjdk/libexec/openjdk.jdk/Contents/Home"):
        if home and os.access(f"{home}/bin/java", os.X_OK) and major(home) >= 17:
            os.environ["JAVA_HOME"] = home
            return
    sys.exit("ERROR: no JDK 17+ found. Install one with: brew install openjdk@17")


def iso(epoch):
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def rnd(x, digits=4):
    return None if x is None else round(x, digits)


# ------------------------------------------------------------------------------------------------ state
class WindowState:
    """One open 60-minute event-time window."""

    def __init__(self, start, end, cfg, q_event, q_entity):
        self.start, self.end = start, end
        self.events = 0
        self.duplicates_marked = 0
        self.zone_counts = Counter()                         # events per pickup zone (calibrates the next window)
        self.routes_exact = set()
        self.hll = HyperLogLog(cfg.hll_precision)
        self.exact = ExactWindow(cfg.diverse_min_dropoffs)
        self.q_event, self.q_entity = q_event, q_entity
        self.event_sampler = EventSampler(q_event, seed=start, min_dropoffs=cfg.diverse_min_dropoffs)
        self.entity_sampler = EntitySampler(q_entity, seed=ENTITY_SEED, min_dropoffs=cfg.diverse_min_dropoffs)
        self.latencies = []                                  # now - producer_ts_ms of each event, ms
        self.fare, self.distance = RunningMean(), RunningMean()   # exact means of this window


class Stage2State:
    """All of Stage 2's state. Pickled as a whole after every batch."""

    def __init__(self, cfg):
        self.signature = signature(cfg)
        self.last_batch = -1
        # whole-stream statistics
        self.reservoirs = {k: ReservoirSampler(k, seed=RESERVOIR_SEED + k) for k in cfg.reservoir_sizes}
        self.mean_fare, self.mean_distance = RunningMean(), RunningMean()
        self.dgim = DGIM(cfg.dgim_max_window, DGIM_R)
        self.exact_bits = deque(maxlen=cfg.dgim_max_window)
        # event-time windows
        self.windows = {}                                    # window start (epoch s) -> WindowState
        self.windows_closed = 0
        self.prev_zone_counts, self.prev_events = None, 0    # last closed window, calibrates the samplers
        self.max_event_time = None
        self.watermark = None
        # counters
        self.events_processed = 0                            # accepted into the statistics
        self.late_dropped = 0
        self.late_by_window = Counter()
        self.duplicates_marked = 0                           # accepted events that Stage 1 marked bloom_seen_before
        self.bad_rows = 0                                    # unparseable rows (should be 0: Stage 1 validates)
        self.processed_offsets = {}                          # taxi.clean partition -> next offset to read
        self.periodic_seq = 0
        self.recent_latencies = []                           # latencies since the last periodic report
        self.max_lag = {"raw": 0, "clean": 0}


def signature(cfg):
    return {"reservoir_sizes": list(cfg.reservoir_sizes), "dgim_max_window": cfg.dgim_max_window,
            "window_minutes": cfg.window_minutes, "hll_precision": cfg.hll_precision,
            "diverse_min_dropoffs": cfg.diverse_min_dropoffs}


# ------------------------------------------------------------------------------------------------ processing
def new_window(state, start, win_s, cfg):
    f = cfg.sampling_budget_fraction
    q_event = f                                              # budget f * N_prev / N_prev
    if state.prev_zone_counts:                               # entity: threshold so zones below it held f * N_prev events
        q_entity = entity_q_for_budget(state.prev_zone_counts, f * state.prev_events, seed=ENTITY_SEED)
    else:
        q_entity = f                                         # first window: nothing to calibrate from
    return WindowState(start, start + win_s, cfg, q_event, q_entity)


def apply_batch(state, rows, cfg, now_ms, late_log, batch_id):
    """Feed one sorted batch through the state. Returns the number of accepted events."""
    win_s = cfg.window_minutes * 60
    watermark_at_start = state.watermark
    accepted, batch_max_et = 0, None
    for r in rows:
        offset, part = r["offset"], r["partition"]
        state.processed_offsets[part] = max(state.processed_offsets.get(part, 0), offset + 1)
        et = r["et"]
        if (et is None or r["event_id"] is None or r["pickup_zone"] is None or r["dropoff_zone"] is None
                or r["fare_amount"] is None or r["trip_distance"] is None or r["route_key"] is None
                or r["slow_trip_bit"] is None or r["producer_ts_ms"] is None):
            state.bad_rows += 1
            continue
        batch_max_et = et if batch_max_et is None else max(batch_max_et, et)   # late events count towards "seen"
        start = et - et % win_s
        if watermark_at_start is not None and start + win_s <= watermark_at_start:
            state.late_dropped += 1                          # its window is already closed
            state.late_by_window[start] += 1
            late_log.append({"event_id": r["event_id"], "event_time": iso(et), "window_start": iso(start),
                             "watermark": iso(watermark_at_start), "batch_id": batch_id})
            continue
        w = state.windows.get(start)
        if w is None:
            w = state.windows[start] = new_window(state, start, win_s, cfg)
        pz, dz = r["pickup_zone"], r["dropoff_zone"]
        w.events += 1
        w.zone_counts[pz] += 1
        w.routes_exact.add(r["route_key"])
        w.hll.add(r["route_key"])
        w.exact.add(pz, dz)
        w.event_sampler.add(pz, dz)
        w.entity_sampler.add(pz, dz)
        latency = now_ms - r["producer_ts_ms"]
        w.latencies.append(latency)
        state.recent_latencies.append(latency)
        if r["bloom_seen_before"]:
            w.duplicates_marked += 1
            state.duplicates_marked += 1
        fare, dist = r["fare_amount"], r["trip_distance"]
        for res in state.reservoirs.values():
            res.add((fare, dist))
        state.mean_fare.add(fare)
        state.mean_distance.add(dist)
        w.fare.add(fare)
        w.distance.add(dist)
        state.dgim.add(r["slow_trip_bit"])
        state.exact_bits.append(r["slow_trip_bit"])
        state.events_processed += 1
        accepted += 1
    if batch_max_et is not None and (state.max_event_time is None or batch_max_et > state.max_event_time):
        state.max_event_time = batch_max_et
    if state.max_event_time is not None:
        state.watermark = state.max_event_time - cfg.allowed_lateness_seconds
    return accepted


def close_windows(state):
    """Windows whose end the watermark has passed, oldest first, removed from the state."""
    if state.watermark is None:
        return []
    closing = sorted((w for w in state.windows.values() if w.end <= state.watermark), key=lambda w: w.start)
    for w in closing:
        del state.windows[w.start]
        state.windows_closed += 1
        if w.events:
            state.prev_zone_counts, state.prev_events = dict(w.zone_counts), w.events
    return closing


# ------------------------------------------------------------------------------------------------ reports
def pct_value(values, q):
    return rnd(float(np.percentile(values, q)), 1) if values else None


def sampling_block(state):
    out = []
    for k, res in state.reservoirs.items():
        fare_s, dist_s = res.mean(key=lambda e: e[0]), res.mean(key=lambda e: e[1])
        out.append({"k": k, "sample_size": len(res),
                    "fare": {"exact_mean": rnd(state.mean_fare.mean), "sample_mean": rnd(fare_s),
                             "error_pct": rnd(percent_error(fare_s, state.mean_fare.mean))},
                    "distance": {"exact_mean": rnd(state.mean_distance.mean), "sample_mean": rnd(dist_s),
                                 "error_pct": rnd(percent_error(dist_s, state.mean_distance.mean))}})
    return {"events_seen": state.mean_fare.count, "reservoirs": out}


def dgim_block(state, cfg):
    queries = []
    for k in cfg.dgim_query_ks:
        exact = sum(islice(reversed(state.exact_bits), k))
        est = state.dgim.query(k)
        queries.append({"k": k, "exact_ones": exact, "estimate": est, "abs_error": rnd(abs(est - exact), 2),
                        "error_pct": rnd(percent_error(est, exact))})
    return {"window": cfg.dgim_max_window, "r": DGIM_R, "buckets": state.dgim.num_buckets(), "queries": queries}


def read_stage1_stats(cfg, results_dir):
    path = results_dir / "stage1_stats.json"
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def bloom_block(stage1):
    if not stage1:
        return None
    b = stage1.get("bloom", {})
    return {"source": "stage1_stats.json", "stage1_updated_ts_ms": stage1.get("updated_ts_ms"),
            "n_inserted": b.get("n_inserted"), "m": b.get("m"), "k": b.get("k"), "memory_bytes": b.get("memory_bytes"),
            "target_fp_rate": b.get("target_fp_rate"), "theoretical_fp_rate": b.get("theoretical_fp_rate"),
            "marked_seen_before": stage1.get("bloom_seen_before"),
            "stage1_events_in": stage1.get("events_in"), "stage1_events_out": stage1.get("events_out"),
            "stage1_rejected": stage1.get("rejected")}


class LagProbe:
    """Consumer lag by comparing broker end offsets with what has been processed. Never joins a group."""

    def __init__(self, cfg):
        self.cfg = cfg
        self.consumer = Consumer({"bootstrap.servers": cfg.bootstrap_servers, "group.id": "stage2-lag-probe",
                                  "enable.auto.commit": False, "log_level": 0, "broker.address.family": "v4"})
        self.partitions = {}

    def offsets(self, topic):
        if topic not in self.partitions:
            self.partitions[topic] = sorted(self.consumer.list_topics(timeout=LAG_TIMEOUT_S).topics[topic].partitions)
        return {p: self.consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=LAG_TIMEOUT_S)
                for p in self.partitions[topic]}

    def lag(self, state, stage1):
        try:
            clean = self.offsets(self.cfg.topics.clean)
            by_part = {p: max(0, high - max(low, state.processed_offsets.get(p, low))) for p, (low, high) in clean.items()}
            clean_total = sum(by_part.values())
            raw = None
            if stage1 and stage1.get("events_in") is not None:      # Stage 1 does not record per-partition offsets
                raw_msgs = sum(high - low for low, high in self.offsets(self.cfg.topics.raw).values())
                raw = max(0, raw_msgs - stage1["events_in"])
        except Exception as e:                                       # a lag glitch must not stop the stream
            print(f"WARNING: could not read consumer lag: {e}", file=sys.stderr)
            return {"raw": None, "clean": None, "clean_by_partition": None,
                    "max_raw_seen": state.max_lag["raw"], "max_clean_seen": state.max_lag["clean"]}
        state.max_lag["clean"] = max(state.max_lag["clean"], clean_total)
        state.max_lag["raw"] = max(state.max_lag["raw"], raw or 0)
        return {"raw": raw, "clean": clean_total, "clean_by_partition": {str(p): v for p, v in by_part.items()},
                "max_raw_seen": state.max_lag["raw"], "max_clean_seen": state.max_lag["clean"]}


def performance_block(state, latencies, rt, lag):
    elapsed = max(time.perf_counter() - rt["first_batch_t"], 1e-9) if rt["first_batch_t"] else None
    return {"stage2_eps": rnd(rt["events"] / elapsed, 1) if elapsed else None,
            "stage2_eps_last_batch": rnd(rt["last_batch_eps"], 1),
            "latency_p50_ms": pct_value(latencies, 50), "latency_p95_ms": pct_value(latencies, 95),
            "latency_samples": len(latencies), "consumer_lag": lag}


def envelope(state, cfg, report_type, report_id, batch_id):
    return {"report_id": report_id, "report_type": report_type, "run_id": cfg.run_id, "stage": "stage2",
            "ts_ms": int(time.time() * 1000), "batch_id": batch_id,
            "watermark": iso(state.watermark) if state.watermark is not None else None,
            "max_event_time": iso(state.max_event_time) if state.max_event_time is not None else None,
            "allowed_lateness_seconds": cfg.allowed_lateness_seconds,
            "events_processed": state.events_processed, "late_dropped": state.late_dropped,
            "duplicates_marked": state.duplicates_marked, "bad_rows": state.bad_rows,
            "open_windows": len(state.windows), "closed_windows": state.windows_closed}


def sample_block(sampler, q, exact_fraction, extra=None):
    frac, n_div, n_act = sampler.result()
    block = {"q": rnd(q, 4), "stored_events": sampler.stored_events, "fraction": rnd(frac), "diverse_zones": n_div,
             "active_zones": n_act,
             "error_pp": None if frac is None or exact_fraction is None else rnd((frac - exact_fraction) * 100, 2)}
    block.update(extra or {})
    return block


def window_final_report(state, cfg, w, stage1, lag, rt, batch_id):
    est, exact_n = w.hll.estimate(), len(w.routes_exact)
    exact_frac, n_div, n_act = w.exact.result()
    report = envelope(state, cfg, "window_final", f"{cfg.run_id}-window-{w.start}", batch_id)
    report.update({
        "window_start": iso(w.start), "window_end": iso(w.end),
        "window_events": w.events, "window_duplicates_marked": w.duplicates_marked,
        "window_means": {"fare": rnd(w.fare.mean), "distance": rnd(w.distance.mean)},
        "hll": {"p": cfg.hll_precision, "m": w.hll.m, "exact_routes": exact_n, "estimate": rnd(est, 1),
                "error_pct": rnd(percent_error(est, exact_n)), "linear_counting_used": w.hll.uses_linear_counting(),
                "sketch_memory_bytes": w.hll.memory_bytes(),
                "exact_memory_bytes": sys.getsizeof(w.routes_exact) + sum(sys.getsizeof(x) for x in w.routes_exact)},
        "diverse_fraction": {
            "min_dropoffs": cfg.diverse_min_dropoffs, "budget_fraction": cfg.sampling_budget_fraction,
            "exact": {"fraction": rnd(exact_frac), "diverse_zones": n_div, "active_zones": n_act,
                      "stored_events": w.exact.stored_events},
            "event_sampling": sample_block(w.event_sampler, w.q_event, exact_frac),
            "entity_sampling": sample_block(w.entity_sampler, w.q_entity, exact_frac,
                                            {"kept_zones": len(w.entity_sampler.zone_dropoffs)})},
        "sampling": sampling_block(state), "dgim": dgim_block(state, cfg), "bloom": bloom_block(stage1),
        "performance": performance_block(state, w.latencies, rt, lag)})
    return report


def periodic_report(state, cfg, stage1, lag, rt, batch_id):
    state.periodic_seq += 1
    report = envelope(state, cfg, "periodic", f"{cfg.run_id}-periodic-{state.periodic_seq:06d}", batch_id)
    report["seq"] = state.periodic_seq
    report["late_dropped_by_window"] = {iso(s): n for s, n in sorted(state.late_by_window.items())}
    report["sampling"], report["dgim"], report["bloom"] = sampling_block(state), dgim_block(state, cfg), bloom_block(stage1)
    report["performance"] = performance_block(state, state.recent_latencies, rt, lag)
    report["open_window_progress"] = [
        {"window_start": iso(w.start), "events": w.events, "exact_routes": len(w.routes_exact),
         "hll_estimate": rnd(w.hll.estimate(), 1)} for w in sorted(state.windows.values(), key=lambda w: w.start)]
    state.recent_latencies = []
    return report


# ------------------------------------------------------------------------------------------------ main
def main():
    cfg = load_config()
    ensure_java()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    import pyspark
    from pyspark.sql import SparkSession, functions as F, types as T

    def under_root(p):
        p = Path(p)
        return p if p.is_absolute() else ROOT / p

    cp_dir = under_root(cfg.checkpoint_dir)
    spark_cp = cp_dir / "stage2"
    state_path, prev_path = cp_dir / "stage2_state.pkl", cp_dir / "stage2_state.prev.pkl"
    results_dir = under_root(cfg.results_dir) / cfg.run_id
    results_dir.mkdir(parents=True, exist_ok=True)
    cp_dir.mkdir(parents=True, exist_ok=True)
    stats_path, late_path = results_dir / "stage2_stats.json", results_dir / "stage2_late_events.jsonl"

    # ---- restore or create the state ----
    holder = {"state": None}
    if state_path.exists() and spark_cp.exists():
        with open(state_path, "rb") as f:
            holder["state"] = pickle.load(f)
        if holder["state"].signature != signature(cfg):
            sys.exit(f"ERROR: config differs from the saved state ({holder['state'].signature} vs {signature(cfg)}). "
                     f"Delete {cp_dir} to start fresh")
        print(f"restored state from {state_path.name} (batch {holder['state'].last_batch}, "
              f"{holder['state'].events_processed} events)")
    else:
        for stale in (state_path, prev_path):
            if stale.exists():
                stale.unlink()                               # no Spark checkpoint: a fresh run, the old state is stale
        holder["state"] = Stage2State(cfg)

    spark = (SparkSession.builder.master(f"local[{cfg.consumers}]").appName("stage2")
             .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
             .config("spark.ui.enabled", "false")
             .config("spark.driver.bindAddress", "127.0.0.1").config("spark.driver.host", "127.0.0.1")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "false")
             .config("spark.sql.shuffle.partitions", str(cfg.consumers)).getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    schema = T.StructType([
        T.StructField("event_id", T.StringType()), T.StructField("event_time", T.StringType()),
        T.StructField("pickup_zone", T.LongType()), T.StructField("dropoff_zone", T.LongType()),
        T.StructField("trip_distance", T.DoubleType()), T.StructField("fare_amount", T.DoubleType()),
        T.StructField("producer_ts_ms", T.LongType()), T.StructField("route_key", T.StringType()),
        T.StructField("slow_trip_bit", T.LongType()), T.StructField("bloom_seen_before", T.BooleanType())])
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", cfg.bootstrap_servers)
           .option("subscribe", cfg.topics.clean).option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false").load())

    lag_probe = LagProbe(cfg)
    lock = threading.Lock()                                  # the batch thread and the idle-report loop share the state
    rt = {"first_batch_t": None, "events": 0, "last_batch_eps": None,
          "last_periodic": time.time(), "activity_at_last_periodic": -1}

    def activity(state):
        return state.events_processed + state.late_dropped + state.bad_rows

    def publish(reports):
        if reports:
            rows = [(r["report_id"], json.dumps(r, separators=(",", ":"))) for r in reports]
            (spark.createDataFrame(rows, "key string, value string").coalesce(1).write.format("kafka")
             .option("kafka.bootstrap.servers", cfg.bootstrap_servers).option("topic", cfg.topics.metrics).save())

    def save_state(state):
        if state_path.exists():
            os.replace(state_path, prev_path)                # keep the previous batch's state for a replay
        tmp = state_path.with_suffix(".tmp")
        with open(tmp, "wb") as f:
            pickle.dump(state, f, protocol=pickle.HIGHEST_PROTOCOL)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, state_path)
        stats = {"run_id": cfg.run_id, "stage": "stage2", "updated_ts_ms": int(time.time() * 1000),
                 "last_batch_id": state.last_batch, "events_processed": state.events_processed,
                 "late_dropped": state.late_dropped, "bad_rows": state.bad_rows,
                 "duplicates_marked": state.duplicates_marked, "windows_closed": state.windows_closed,
                 "open_windows": len(state.windows), "periodic_reports": state.periodic_seq,
                 "watermark": iso(state.watermark) if state.watermark is not None else None,
                 "eps": rnd(rt["events"] / max(time.perf_counter() - rt["first_batch_t"], 1e-9), 1) if rt["first_batch_t"] else None,
                 "processed_offsets": {str(p): o for p, o in sorted(state.processed_offsets.items())}}
        tmp = stats_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(stats, indent=2) + "\n")
        os.replace(tmp, stats_path)

    def periodic_due(state):
        return (time.time() - rt["last_periodic"] >= cfg.report_interval_seconds
                and activity(state) != rt["activity_at_last_periodic"])

    def process(batch_df, batch_id):
        with lock:
            t0, now_ms = time.perf_counter(), int(time.time() * 1000)
            if rt["first_batch_t"] is None:
                rt["first_batch_t"] = t0
            state = holder["state"]
            if state.last_batch >= batch_id:                 # replay of a batch that is already in the state
                if prev_path.exists():
                    with open(prev_path, "rb") as f:
                        holder["state"] = state = pickle.load(f)
                    print(f"batch {batch_id} is being replayed: state rolled back to batch {state.last_batch}")
                else:
                    print(f"WARNING: batch {batch_id} replayed but {prev_path.name} is missing; counts may double",
                          file=sys.stderr)
            parsed = batch_df.select(F.from_json(F.col("value").cast("string"), schema).alias("e"), "partition", "offset")
            rows = (parsed.select(
                F.col("e.event_id").alias("event_id"),
                F.unix_timestamp(F.to_timestamp(F.col("e.event_time"), TIME_FORMAT)).alias("et"),
                F.col("e.pickup_zone").alias("pickup_zone"), F.col("e.dropoff_zone").alias("dropoff_zone"),
                F.col("e.fare_amount").alias("fare_amount"), F.col("e.trip_distance").alias("trip_distance"),
                F.col("e.route_key").alias("route_key"), F.col("e.slow_trip_bit").alias("slow_trip_bit"),
                F.col("e.producer_ts_ms").alias("producer_ts_ms"), F.col("e.bloom_seen_before").alias("bloom_seen_before"),
                "partition", "offset").orderBy("offset", "partition").collect())    # Kafka order inside the batch
            rows = [r.asDict() for r in rows]

            late_log = []
            accepted = apply_batch(state, rows, cfg, now_ms, late_log, batch_id)
            state.last_batch = batch_id
            rt["events"] += len(rows)
            rt["last_batch_eps"] = len(rows) / max(time.perf_counter() - t0, 1e-9)

            stage1 = read_stage1_stats(cfg, results_dir)
            closing = close_windows(state)
            reports = []
            if closing or periodic_due(state):
                lag = lag_probe.lag(state, stage1)
                reports = [window_final_report(state, cfg, w, stage1, lag, rt, batch_id) for w in closing]
                if periodic_due(state):
                    reports.append(periodic_report(state, cfg, stage1, lag, rt, batch_id))
                    rt["last_periodic"], rt["activity_at_last_periodic"] = time.time(), activity(state)
            publish(reports)                                 # reports first, then the state (see module docstring)
            save_state(state)
            if late_log:
                with open(late_path, "a") as f:
                    for entry in late_log:
                        f.write(json.dumps(entry) + "\n")
                print(f"  late_dropped {len(late_log)} events in batch {batch_id}, e.g. {late_log[0]}", flush=True)
            print(f"batch {batch_id}: {len(rows)} rows, accepted {accepted}, late {len(late_log)}, "
                  f"windows closed {len(closing)}, reports {len(reports)}, open windows {len(state.windows)}, "
                  f"{time.perf_counter() - t0:.2f}s @{int(time.time() * 1000)}", flush=True)

    query = (raw.writeStream.foreachBatch(process).option("checkpointLocation", str(spark_cp))
             .trigger(processingTime=TRIGGER).start())
    stop_requested = []
    signal.signal(signal.SIGINT, lambda *_: stop_requested.append(1))
    signal.signal(signal.SIGTERM, lambda *_: stop_requested.append(1))
    print(f"stage2 running: {cfg.topics.clean} -> {cfg.topics.metrics}, local[{cfg.consumers}], lateness "
          f"{cfg.allowed_lateness_seconds}s, window {cfg.window_minutes} min, report every {cfg.report_interval_seconds}s, "
          f"state {state_path}", flush=True)
    try:
        while query.isActive and not stop_requested:
            query.awaitTermination(1)
            if lock.acquire(blocking=False):                 # idle: report once more if something changed since the last report
                try:
                    state = holder["state"]
                    if periodic_due(state):
                        stage1 = read_stage1_stats(cfg, results_dir)
                        report = periodic_report(state, cfg, stage1, lag_probe.lag(state, stage1), rt, state.last_batch)
                        rt["last_periodic"], rt["activity_at_last_periodic"] = time.time(), activity(state)
                        publish([report])
                        save_state(state)
                        print(f"idle periodic report {report['report_id']}", flush=True)
                finally:
                    lock.release()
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
