#!/usr/bin/env python3
"""Stage 1: taxi.raw -> validate + enrich + Bloom-mark -> taxi.clean (PySpark Structured Streaming).

    python3 stage1_clean_bloom/stage1.py [--set consumers=4] [--set run_id=P3-medium] ...

Needs the broker and topics up (scripts/kafka_start.sh, scripts/topics.py), JDK 17+, and internet on
the very first run (Spark downloads the Kafka connector jars into ~/.ivy2*).

Per micro-batch (foreachBatch, runs on the driver):
  1. Spark parses the JSON and validates each event; the first failing rule is its reject reason.
     Rejected events are counted by reason and not forwarded.
  2. Accepted events are sorted by Kafka (offset, partition) and passed through the Bloom filter in
     that order. The result is bloom_seen_before. An event is NEVER dropped because of the Bloom
     result: duplicates and false positives are only marked.
  3. Output goes to taxi.clean with key = pickup_zone, then Bloom state and stats are saved.

Restart: the Spark checkpoint (checkpoint_dir/stage1) holds the Kafka offsets. The Bloom filter and
counters are snapshotted per batch in checkpoint_dir/stage1_bloom/, so if a batch is replayed after
a crash the Bloom state from before that batch is restored (otherwise every replayed event would be
marked as seen). Output of a replayed batch can still be written twice (the Kafka sink is
at-least-once). Delete checkpoint_dir whenever the topics are recreated (offsets would not match).
"""
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common.bloom import BloomFilter  # noqa: E402
from common.config import ConfigError, load_config  # noqa: E402

TIME_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"
MAX_DISTANCE_MILES = 100.0          # distance_out_of_range: null, negative or above this
MAX_DURATION_MIN = 300              # bad_duration: duration <= 0 or above this
TRIGGER = "1 second"                # micro-batch interval
KEEP_SNAPSHOTS = 3
REASONS = ["malformed_json", "missing_event_id", "missing_zone", "bad_timestamp", "missing_fare",
           "negative_fare", "distance_out_of_range", "bad_duration"]


def ensure_java():
    """Spark needs JDK 17+; find one and set JAVA_HOME (there is no `java` on PATH on this Mac)."""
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
    for home in (os.environ.get("JAVA_HOME"),
                 "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home", found,
                 "/opt/homebrew/opt/openjdk/libexec/openjdk.jdk/Contents/Home"):
        if home and os.access(f"{home}/bin/java", os.X_OK) and major(home) >= 17:
            os.environ["JAVA_HOME"] = home
            return
    sys.exit("ERROR: no JDK 17+ found. Install one with: brew install openjdk@17")


def analyse(raw, F, T):
    """Parse + validate + derive columns. reject_reason is null for accepted events."""
    schema = T.StructType([
        T.StructField("event_id", T.StringType()), T.StructField("event_time", T.StringType()),
        T.StructField("pickup_zone", T.LongType()), T.StructField("dropoff_zone", T.LongType()),
        T.StructField("trip_distance", T.DoubleType()), T.StructField("fare_amount", T.DoubleType()),
        T.StructField("passenger_count", T.LongType()), T.StructField("payment_type", T.LongType()),
        T.StructField("producer_ts_ms", T.LongType()), T.StructField("dropoff_time", T.StringType()),
        # from_json gives a struct of nulls (not a null struct) for unparseable text; in PERMISSIVE mode the
        # raw text lands in this column, which is how malformed records are told apart from missing fields.
        T.StructField("_corrupt_record", T.StringType()),
    ])
    df = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"), "partition", "offset")
    pickup = F.to_timestamp(F.col("e.event_time"), TIME_FORMAT)
    dropoff = F.to_timestamp(F.col("e.dropoff_time"), TIME_FORMAT)
    duration = F.round((F.unix_timestamp(dropoff) - F.unix_timestamp(pickup)) / 60.0, 2)
    dist, fare = F.col("e.trip_distance"), F.col("e.fare_amount")
    reason = (F.when(F.col("e").isNull() | F.col("e._corrupt_record").isNotNull(), "malformed_json")
              .when(F.col("e.event_id").isNull() | (F.col("e.event_id") == ""), "missing_event_id")
              .when(F.col("e.pickup_zone").isNull() | F.col("e.dropoff_zone").isNull(), "missing_zone")
              .when(pickup.isNull() | dropoff.isNull(), "bad_timestamp")
              .when(fare.isNull(), "missing_fare")
              .when(fare < 0, "negative_fare")
              .when(dist.isNull() | (dist < 0) | (dist > MAX_DISTANCE_MILES), "distance_out_of_range")
              .when((duration <= 0) | (duration > MAX_DURATION_MIN), "bad_duration"))
    fields = [f"e.{name}" for name in schema.names if name != "_corrupt_record"]
    return df.select(*fields, duration.alias("trip_duration_min"), reason.alias("reject_reason"), "partition", "offset")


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
    spark_cp, snap_dir = cp_dir / "stage1", cp_dir / "stage1_bloom"
    out_dir = under_root(cfg.results_dir) / cfg.run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    snap_dir.mkdir(parents=True, exist_ok=True)
    stats_path = out_dir / "stage1_stats.json"

    # ---- state: Bloom filter + counters, restored from the newest snapshot ----
    state = {"bloom": None, "last_batch": -1, "counters": None}

    def fresh():
        state["bloom"] = BloomFilter(cfg.bloom_expected_items, cfg.bloom_false_positive_target)
        state["last_batch"] = -1
        state["counters"] = {"events_in": 0, "events_out": 0, "rejected": 0, "bloom_seen_before": 0, "batches": 0,
                             "rejected_by_reason": {r: 0 for r in REASONS}}

    def snap_path(batch_id):
        return snap_dir / f"bloom_{batch_id:010d}.bin"

    def load_snapshot(path):
        bf = BloomFilter.load(path)
        state["bloom"], state["last_batch"] = bf, bf.extra["batch_id"]
        state["counters"] = bf.extra["counters"]

    fresh()
    snapshots = sorted(snap_dir.glob("bloom_*.bin"))
    if snapshots and spark_cp.exists():
        load_snapshot(snapshots[-1])
        print(f"restored Bloom filter and counters from {snapshots[-1].name} (batch {state['last_batch']})")
    else:
        for old in snapshots:        # no Spark checkpoint: this is a fresh run, old Bloom state is stale
            old.unlink()

    spark = (SparkSession.builder.master(f"local[{cfg.consumers}]").appName("stage1")
             .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
             .config("spark.ui.enabled", "false")
             .config("spark.driver.bindAddress", "127.0.0.1").config("spark.driver.host", "127.0.0.1")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.ansi.enabled", "false")           # bad timestamps give null instead of an error
             .config("spark.sql.shuffle.partitions", str(cfg.consumers))
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", cfg.bootstrap_servers)
           .option("subscribe", cfg.topics.raw)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .load())
    started = {"t": None, "events": 0}

    def process(batch_df, batch_id):
        t0 = time.perf_counter()
        if started["t"] is None:
            started["t"] = t0
        if state["last_batch"] >= batch_id:     # replay of a batch whose effects are already in the state
            prev = snap_path(batch_id - 1)
            if batch_id == 0:
                fresh()
            elif prev.exists():
                load_snapshot(prev)
            else:
                print(f"WARNING: batch {batch_id} is being replayed but {prev.name} is missing; "
                      f"Bloom state may mark replayed events as seen", file=sys.stderr)

        batch = analyse(batch_df, F, T).persist()
        try:
            by_reason = {r["reject_reason"]: r["count"] for r in batch.groupBy("reject_reason").count().collect()}
            n_in = sum(by_reason.values())
            good = (batch.filter(F.col("reject_reason").isNull())
                    .orderBy("offset", "partition").collect())          # Kafka order, deterministic tie-break
        finally:
            batch.unpersist()

        bloom, c = state["bloom"], state["counters"]
        out_rows, seen_count = [], 0
        for r in good:
            seen = bloom.check_and_add(r["event_id"])    # marks only: the event is always forwarded
            seen_count += seen
            rec = {
                "event_id": r["event_id"], "event_time": r["event_time"],
                "pickup_zone": r["pickup_zone"], "dropoff_zone": r["dropoff_zone"],
                "trip_distance": r["trip_distance"], "fare_amount": r["fare_amount"],
                "passenger_count": r["passenger_count"], "payment_type": r["payment_type"],
                "producer_ts_ms": r["producer_ts_ms"], "dropoff_time": r["dropoff_time"],
                "route_key": f"{r['pickup_zone']}-{r['dropoff_zone']}",
                "trip_duration_min": r["trip_duration_min"],
                "slow_trip_bit": 1 if r["trip_duration_min"] > cfg.slow_trip_minutes else 0,
                "bloom_seen_before": bool(seen),
                "stage1_ts_ms": int(time.time() * 1000),
            }
            out_rows.append((str(r["pickup_zone"]), json.dumps(rec, separators=(",", ":"))))
        if out_rows:
            # coalesce(1): one write task, so rows reach Kafka in Bloom-processing order. With several tasks,
            # rows with the same key from one batch can be appended out of order (seen: a duplicate landing
            # before its original in taxi.clean).
            (spark.createDataFrame(out_rows, "key string, value string").coalesce(1).write.format("kafka")
             .option("kafka.bootstrap.servers", cfg.bootstrap_servers)
             .option("topic", cfg.topics.clean).save())

        rejected = {k: v for k, v in by_reason.items() if k is not None}
        c["events_in"] += n_in
        c["events_out"] += len(out_rows)
        c["rejected"] += sum(rejected.values())
        c["bloom_seen_before"] += seen_count
        c["batches"] += 1
        for k, v in rejected.items():
            c["rejected_by_reason"][k] = c["rejected_by_reason"].get(k, 0) + v
        state["last_batch"] = batch_id
        bloom.save(snap_path(batch_id), extra={"batch_id": batch_id, "counters": c})
        for old in sorted(snap_dir.glob("bloom_*.bin"))[:-KEEP_SNAPSHOTS]:
            old.unlink()

        now = time.perf_counter()
        started["events"] += n_in
        stats = {
            "run_id": cfg.run_id, "stage": "stage1", "updated_ts_ms": int(time.time() * 1000),
            "last_batch_id": batch_id, "batches": c["batches"],
            "events_in": c["events_in"], "events_out": c["events_out"],
            "rejected": c["rejected"], "rejected_by_reason": c["rejected_by_reason"],
            "bloom_seen_before": c["bloom_seen_before"],
            "eps_overall": round(started["events"] / max(now - started["t"], 1e-9), 1),   # since this process's first batch
            "eps_last_batch": round(n_in / max(now - t0, 1e-9), 1),
            "last_batch_events_in": n_in, "last_batch_seconds": round(now - t0, 3),
            "bloom": bloom.stats(),
        }
        tmp = stats_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(stats, indent=2) + "\n")
        os.replace(tmp, stats_path)
        print(f"batch {batch_id}: in {n_in}, out {len(out_rows)}, rejected {sum(rejected.values())}, "
              f"marked seen {seen_count}, {now - t0:.2f}s ({stats['eps_last_batch']:.0f} ev/s) @{int(time.time() * 1000)}", flush=True)

    query = (raw.writeStream.foreachBatch(process)
             .option("checkpointLocation", str(spark_cp))
             .trigger(processingTime=TRIGGER).start())
    # PySpark installs a SIGINT handler that cancels jobs and interrupts the Python-JVM connection
    # mid-call (noisy tracebacks). Replace it: Ctrl-C / SIGTERM just ask the loop below to stop the query.
    stop_requested = []
    signal.signal(signal.SIGINT, lambda *_: stop_requested.append(1))
    signal.signal(signal.SIGTERM, lambda *_: stop_requested.append(1))
    print(f"stage1 running: {cfg.topics.raw} -> {cfg.topics.clean}, local[{cfg.consumers}], "
          f"stats {stats_path}, checkpoint {spark_cp}", flush=True)
    try:
        while query.isActive and not stop_requested:
            query.awaitTermination(1)   # raises if a batch failed; otherwise returns after 1 s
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
