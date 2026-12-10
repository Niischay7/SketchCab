# Reference: BDA Assignment 2

## Overview

Kafka-based taxi stream analytics. Producer -> `taxi.raw` -> Stage 1 (clean, enrich, Bloom) -> `taxi.clean` -> Stage 2 (sampling, HLL/FM, DGIM) -> `taxi.metrics`, and Stage 3 (MinHash-LSH) -> `taxi.lsh` -> final consumer -> `results/results.jsonl`. Goals, marks and tasks are in [plan.md](plan.md). Spec: `BDA_Assignment_2_Streaming_Kafka_LSH` in Downloads.

### Architecture (draft; written engine-neutral, engine is now PySpark Structured Streaming, Q30 resolved)

```
taxi file -> Producer -> taxi.raw -> Stage 1 -> taxi.clean -+-> Stage 2 -> taxi.metrics -+-> Final consumer -> results.jsonl
                                                            |                            |                  -> console
                                                            +-> Stage 3 -> taxi.lsh ----+
```

Topics: `taxi.raw` and `taxi.clean` have 4 partitions (default), `taxi.metrics` and `taxi.lsh` 1 each. Key = `pickup_zone` in the baseline.

#### Stages

| Stage | Kind of process | Consumer group id (proposed) | Reads / writes | Bottleneck (probable) |
|-------|-----------------|------------------------------|----------------|-----------------------|
| Producer | Standalone long-running process; not a consumer, so no group | none | taxi file -> `taxi.raw` | Rate limiting accuracy (sleep granularity), Parquet/CSV read speed, Python serialization at high rates; delayed-event buffer must stay ordered |
| Stage 1: clean + enrich + Bloom | Stream job, 1-6 parallel workers (P1-P4) | `stage1-clean` | `taxi.raw` -> `taxi.clean` | Per-event JSON parse, Bloom hash, produce; one worker per partition at most; per-worker Bloom (see state) |
| Stage 2: stream analytics | Stream job, 1-6 workers (P1-P4) | `stage2-analytics` | `taxi.clean` -> `taxi.metrics` | Exact baselines (sets, 10,000-bit ring buffer) run on the same path as the sketches; no global event order across partitions (DGIM, Q20); merging partial results across workers |
| Stage 3: similarity | Stream job, windowed | `stage3-lsh` | `taxi.clean` -> `taxi.lsh` | Burst at window close: MinHash for each active zone plus the all-pairs exact baseline (about 34,000 pairs for 260 zones); idle between window closes |
| Final consumer | Single simple consumer process | `final-consumer` | `taxi.metrics` + `taxi.lsh` -> `results.jsonl` + console | Low volume; matching a metrics report to an LSH window (they have different cadences); file append |

Stage 2 and Stage 3 use different group ids on purpose, so both receive every `taxi.clean` message. A group id per run (for example a suffix with the run id) avoids stale offsets between runs; topics are recreated every run anyway. Engine note: Kafka Streams uses `application.id` as the group id; Spark manages offsets itself (its own group ids unless `kafka.group.id` is set); Flink uses `group.id` only for monitoring.

#### State: where it lives and how it survives a restart

| State | Stage | Lives in | Approx size | Survives restart? |
|-------|-------|----------|-------------|-------------------|
| Bloom bits on `event_id` (200,000 items at 1% needs about 1.9 million bits = 240 KB, 7 hashes) | Stage 1 | Memory of each Stage 1 worker; each worker has its own filter | about 240 KB per worker | Not by default; lost on restart unless snapshotted or kept in the engine's state |
| Exact set of seen `event_id` (ground truth for FP/FN) | Stage 1 | Memory | 200,000 ids, a few MB | Same as above |
| Reservoirs (k = 100, 1,000, 10,000) and exact running sums for fare and distance | Stage 2 | Memory | tens of KB | Same |
| Event sample and entity (hash) sample, plus exact zone -> drop-off sets per window | Stage 2 | Memory, keyed by window start | small (at most about 260 zones) | Same |
| HLL registers (precision 12 = 4,096 registers, about 4 KB) plus exact route set per window (tens of thousands of keys) | Stage 2 | Memory, per window | 4 KB sketch vs MBs exact | Same |
| DGIM buckets (a few dozen) plus exact ring buffer of the last 10,000 bits | Stage 2 | Memory | tiny | Same; also needs the same event order after restart |
| Open window state (counters per `window_start`) | Stage 2, 3 | Memory or engine state store | small | Same |
| Destination sets and MinHash signatures (100 values per active zone) | Stage 3 | Memory, per window | about 26,000 values per window | Same; lost for the open window unless replayed from offsets or snapshotted |
| Latency samples, counters, `run_id` | Stage 2, final consumer | Memory | small | Same |
| Offsets | Every consumer | Kafka (group commit) or engine checkpoint | n/a | Yes (see below) |
| `results.jsonl` | Final consumer | Local file, append-only | grows | Yes; but a replay can append duplicate lines (dedupe by run id + window or report id) |

How restart works depends on the engine:
- **Kafka Streams:** offsets in the consumer group; state in local stores backed by changelog topics and restored on restart. Plain objects not held in a store are lost.
- **Spark:** checkpoint directory holds offsets and state per micro-batch; the query resumes from the last committed batch. Sketches in `foreachBatch` on the driver are lost unless saved by us.
- **Flink:** checkpoint holds offsets and keyed state; the job must be restored from a retained checkpoint or savepoint.
- **Plain Python:** manual offset commit plus our own snapshot of the sketches (for example pickle written together with the offset).

What the spec asks for is to observe and report (S8.2), not to guarantee no loss. If state is lost, the honest report is: lag grows while Stage 2 is down, offsets resume from the last commit, sketches restart empty or restore from the snapshot, and some events may be processed twice. Which of these we aim for is Q26.

#### No-file-bypass check (S1, S14)

By design nothing after the producer reads the taxi file:

| Component | Inputs |
|-----------|--------|
| Producer | the taxi file (the only reader) |
| Stage 1 | `taxi.raw` only |
| Stage 2 | `taxi.clean` only; exact baselines are computed from the same stream |
| Stage 3 | `taxi.clean` only; the all-pairs exact baseline is built from the same window's events |
| Final consumer | `taxi.metrics` and `taxi.lsh` only |
| `run_all.sh` | starts processes; must not read the data |

There is no code yet, so this is a design check. Places where the rule could slip later: computing "ground truth" or baselines by reading the file offline (the Bloom ground truth, for example, must reach Stage 1 or 2 through Kafka or from an exact set built from the stream; see Q11), and a lag or skew monitor if we add one (it should only read Kafka metadata). Once code exists, grep the stage directories for the data path or any file open.

#### Describing `architecture.png` (boxes and arrows, left to right)

1. **Far left:** a document-shaped box "Taxi data (CSV/Parquet)" with one arrow into a rounded box "Producer". Label the arrow "file read"; this is the only non-Kafka input. Under Producer: "key = pickup_zone, ~2% duplicates, ~2% delayed, stamps `producer_ts_ms`".
2. An arrow from Producer to a cylinder "taxi.raw (4 partitions)". Draw the 4 partitions as 4 thin slices inside the cylinder.
3. An arrow into a rounded box "Stage 1: clean + enrich + Bloom". Under it: group `stage1-clean`, "adds route_key, trip_duration_min, slow_trip_bit, bloom_seen_before, stage1_ts_ms; marks duplicates, never drops".
4. An arrow to a cylinder "taxi.clean (4 partitions)". From here, fork into two arrows.
5. **Upper branch:** rounded box "Stage 2: stream analytics" with sub-labels "reservoir, event vs entity sampling, HLL/FM, DGIM, exact baselines" and group `stage2-analytics`, then an arrow to a small cylinder "taxi.metrics (1 partition)".
6. **Lower branch:** rounded box "Stage 3: MinHash-LSH" with "destination sets, 20x5 banding, exact Jaccard, all-pairs baseline" and group `stage3-lsh`, then an arrow to a small cylinder "taxi.lsh (1 partition)".
7. Both small cylinders send arrows into one rounded box "Final consumer" (group `final-consumer`).
8. Two arrows leave Final consumer: a file icon "results/results.jsonl" and a terminal icon "console". Label them "append one JSON per report/window" and "concise line".
9. **Extras (dashed):** a box "config.yaml" with dashed arrows to every process; a small dashed box "lag/skew monitor (optional, reads Kafka metadata only)"; a line under the whole picture showing the latency measurement from `producer_ts_ms` (at the producer) to the report timestamp (at the final consumer).
10. **Legend:** solid arrows = Kafka topics, dashed = config or monitoring; one colour for cylinders (topics), another for processes.
11. If useful, mark the parts that scale with partitions (Stage 1, Stage 2) with "1-6 workers (P1-P4)".

## Machine config

Inspected 2026-10-14 (read-only; nothing installed).

- OS: macOS 26.5.1 (build 25F80)
- Chip: Apple M5, arm64 (Apple Silicon)
- CPU cores: 10 (4 performance + 6 efficiency; 10 logical)
- RAM: 16 GB
- Disk: 460 GiB total, about 330 GiB free
- Docker: Docker Desktop installed (`/Applications/Docker.app`, CLI 29.6.2) but not running. **Not used: Kafka runs natively (Homebrew, KRaft).** README line: "Docker was not used; Kafka runs natively."
- Java: no system JDK (`java -version` and `/usr/libexec/java_home -V` both report none; `/Library/Java/JavaVirtualMachines` is empty). Homebrew has `openjdk` 26.0.2.1 and `openjdk@17` 17.0.20.1, both keg-only and not on PATH
- Python: 3.14.6 (Homebrew, `/opt/homebrew/bin/python3`); pip 26.1.2; `venv` works
- Python packages: none of the Kafka/Spark/Flink/YAML/numeric packages checked are installed in the global environment (kafka-python, confluent-kafka, pyspark, apache-flink, pyyaml, datasketch, mmh3, pandas, pyarrow, numpy)
- Homebrew: 7.0.9 (`/opt/homebrew`)
- Kafka: Homebrew `kafka` 4.3.1 installed; `kafka-topics --version` prints 4.3.1. Default config is KRaft (`process.roles=broker,controller`, listeners `:9092` and `:9093`), config in `/opt/homebrew/etc/kafka`, log dir `/opt/homebrew/var/lib/kraft-combined-logs`. Not running (nothing listening on 9092, no brew service). Its wrapper scripts default to `openjdk` 26
- Flink, Spark, Scala, Maven, Gradle: not installed
- Kafka runtime: native Homebrew Kafka 4.3.1, KRaft, no Docker (decided 2026-10-14)
- Scripts pick JDK 17 (`/opt/homebrew/opt/openjdk@17`) automatically and export `JAVA_HOME`; Kafka 4.3.1 ran fine on it (tested 2026-10-14)
- Data: real taxi file `~/Downloads/yellow_tripdata_2026-01.parquet` (61 MB, 3,724,889 rows, 20 columns; identical copy in `~/Downloads/Assignment1_BDA/`). The Assignment 1 sample files (`taxi_100k` ... `taxi_2m`, csv/parquet) are in `~/Downloads/Assignment1_BDA/` and `~/Desktop/BDA Assignment-1/data/`; not inspected
- PySpark 4.2.0 installed in the scratch venv only (about 480 MB); it ran on Python 3.14.6 with JDK 17. The Spark Kafka connector jars were downloaded on the first run into `~/.ivy2` and `~/.ivy2.5.2` (about 240 MB, outside the project)
- Project environment: no project `.venv` yet (global `pip install` is blocked by PEP 668). All tests so far used a scratch venv outside the project; no project `.venv` yet
- Engine and language: TBD (see plan.md Decisions)

## File map

Written so far (2026-10-14):

```
config.yaml                  all parameters; override with --set key=value
requirements.txt             confluent-kafka, pyyaml, pandas, pyarrow, mmh3, pyspark (lower bounds)
common/
  __init__.py
  config.py                  load_config(): YAML + --config / --set, type coercion, validation
  test_config.py             4 unit tests (python -m unittest common.test_config -v)
  data.py                    load_trips(path, num_events): load, map, clean, sort, event_id (producer only)
  bloom.py                   BloomFilter: sizing from n and p, mmh3 double hashing, save/load with metadata
  reservoir.py               ReservoirSampler (Algorithm R), RunningMean (exact), percent_error
  sampling.py                diverse fraction: ExactWindow, EventSampler, EntitySampler, q-for-budget helpers
producer/
  producer.py                replay at producer_rate, duplicates, delayed events, key_mode, stats + truth files
stage1_clean_bloom/
  stage1.py                  PySpark job: taxi.raw -> validate + enrich + Bloom mark -> taxi.clean
scripts/
  server.properties          single-node KRaft broker (9092 + controller 9093, log.dirs=./.kafka-data)
  _kafka_common.sh           shared helpers: find_bin, find_java, PID/log paths (sourced, not run)
  kafka_start.sh             format once, start in background, wait until it answers
  kafka_stop.sh              stop by saved PID
  kafka_reset.sh             stop + wipe .kafka-data
  topics.py                  delete + recreate the 4 topics, delete consumer groups
  check_prereqs.sh           Java, Kafka binaries, Python + packages, port, dataset
  eval_bloom.py              TP/FP/TN/FN of bloom_seen_before vs ground truth -> bloom_eval.json
tests/
  smoke_kafka.py             send 5 keyed messages to taxi.raw, read them back
  test_bloom.py              4 tests; prints observed vs theoretical FP rate
  test_reservoir.py          6 tests; prints average % error per k over 50 seeds
  test_sampling.py           5 tests; prints bias and spread of event vs entity sampling on real windows
.kafka-data/                 generated by the Kafka scripts (data, kafka.pid, kafka.log); not for git
checkpoints/                 generated by Stage 1: stage1/ (Spark offsets), stage1_bloom/ (Bloom + counters per batch)
results/<run_id>/            generated: producer_stats.json, producer_truth.csv, stage1_stats.json, bloom_eval.json
plan.md                      (planning, not submitted)
reference.md                 (this file, not submitted)
```

Still to write (spec deliverables):

```
README.md
architecture.png
run_all.sh
LLM_USAGE.md
stage2_stream_analytics/     (reservoir and 5.3 sampling exist as modules; HLL/FM, DGIM, MinHash do not exist yet)
stage3_lsh/
final_consumer/
results/
  results.jsonl
  experiment_summary.csv
data/taxi.parquet            placeholder path from config.yaml; the real file is in ~/Downloads (see Machine config)
```

## Configuration

All values below come from the spec. Keep the tunable ones in one file the TA can edit without touching source.

### Fixed names

| What | Value | Source |
|------|-------|--------|
| Topics | `taxi.raw`, `taxi.clean`, `taxi.metrics`, `taxi.lsh` | S1, S4 |
| Baseline Kafka key | `pickup_zone` | S4.1 |
| `route_key` | `"<pickup_zone>-<dropoff_zone>"` | S4.2 |
| `trip_duration_min` | (dropoff_datetime - pickup_datetime) in minutes | S4.2 |
| `slow_trip_bit` | 1 if `trip_duration_min` > 30 else 0 | S4.2 |
| Fields added by Stage 1 | `route_key`, `trip_duration_min`, `slow_trip_bit`, `bloom_seen_before`, `stage1_ts_ms` | S4.2 |
| Output files | `results/results.jsonl`, `results/experiment_summary.csv` | S9, S10 |
| Example `run_id` | `P3-medium` | S9 |

### config.yaml defaults (Section 3)

| Key | Default | Meaning |
|-----|---------|---------|
| partitions | 4 | Partitions for `taxi.raw` and `taxi.clean` |
| producer_rate | 1000 | Events per second |
| duplicate_rate | 0.02 | Fraction of events deliberately resent |
| delayed_event_rate | 0.02 | Fraction emitted late |
| max_delay_seconds | 20 | Maximum delay (text says delays of 1-20 s) |
| window_minutes | 60 | Event-time window |
| hll_precision | 12 | HLL precision |
| dgim_max_window | 10000 | DGIM window in events |
| bloom_expected_items | 200000 | Bloom capacity |
| bloom_false_positive_target | 0.01 | Bloom target FP rate |
| lsh_num_hashes | 100 | MinHash signature length |
| lsh_bands | 20 | LSH bands |
| lsh_rows_per_band | 5 | Rows per band |
| jaccard_threshold | 0.50 | Similar-pair threshold |

### Fixed numbers not in the config block

| What | Value | Source |
|------|-------|--------|
| "Diverse" pickup zone | at least 10 distinct drop-off zones in the 60-min window | S5.3 |
| LSH active zone | at least 20 trips in the window | S6.1 |
| Slow trip | more than 30 minutes | S4.2 |
| Reservoir sizes k | 100, 1,000, 10,000 (or largest feasible up to stream size) | S5.2 |
| DGIM query sizes k | 1,000, 5,000, 10,000 (window is 10,000) | S5.5 |
| Delay range | 1-20 seconds | S4.1 |
| Duplicate / delayed share | about 2% each | S4.1 |
| LSH settings | default 20 bands x 5 rows; at least one other split with bands x rows = 100 | S6.3 |
| `taxi.metrics`, `taxi.lsh` partitions | 1 allowed | S4 |
| P-runs (partitions / consumers) | P1 1/1, P2 4/1, P3 4/4, P4 4/6, all key `pickup_zone` | S7.2 |
| Key runs (4 partitions) | K1 key `pickup_zone`, K2 no key / round-robin | S7.3 |
| Rate runs | Low / Medium / High at 4 partitions and 4 consumers; actual rates recorded, no required numbers | S7.4 |
| README length | max 4 pages equivalent | S10.1 |
| LLM_USAGE.md | five prompts, at least one wrong/unsuitable output | S10.2 |
| Total marks | 40 | S12 |

These are all keys in `config.yaml` now (see the next table); the spec gives no values for the ones marked "mine".

### Keys in config.yaml beyond Section 3 (written 2026-10-14)

| Key | Value | Notes |
|-----|-------|-------|
| bootstrap_servers | `localhost:9092` | |
| topics.raw / clean / metrics / lsh | `taxi.raw` / `taxi.clean` / `taxi.metrics` / `taxi.lsh` | Nested; override as `--set topics.raw=...` |
| data_path | `data/taxi.parquet` | Placeholder; relative to the project root |
| run_id | `default-run` | Mine |
| key_mode | `pickup_zone` | `pickup_zone` or `none` (round-robin) |
| num_events | 100000 | Mine; 0 = whole file |
| consumers | 4 | Mine; parallel consumers / slots |
| checkpoint_dir / results_dir | `checkpoints` / `results` | Mine |
| reservoir_sizes | [100, 1000, 10000] | Spec |
| dgim_query_ks | [1000, 5000, 10000] | Spec |
| lsh_alt_bands / lsh_alt_rows | 25 / 4 | Mine; second LSH setting, product must equal `lsh_num_hashes` |
| diverse_min_dropoffs | 10 | Spec |
| lsh_min_trips | 20 | Spec |
| slow_trip_minutes | 30 | Spec |

### Overriding values (`common/config.py`)

- `--config path` selects another YAML file; `--set key=value` (repeatable) overrides one value; nested keys use dots.
- Each value is converted to the type of the YAML default: int, float (an int is accepted for a float key), bool, str, list (`[1,2]` or `1,2`). A fractional number for an int key is rejected; `key_mode=none` stays the string "none".
- Unknown keys and nested sections are rejected, so typos fail loudly.
- Checks after overrides: `key_mode` is `pickup_zone` or `none`; the three rates and `jaccard_threshold` are between 0 and 1; counts are at least 1; `lsh_bands * lsh_rows_per_band == lsh_num_hashes` (same for the alt pair); every `dgim_query_ks` value is at most `dgim_max_window`.
- Use in code: `cfg = load_config()`, then `cfg.partitions`, `cfg.topics.raw`.

### Constants in code (not config keys)

| Where | Constant | Value |
|-------|----------|-------|
| producer.py | send slice | 10 ms |
| producer.py | progress line | every 5 s |
| producer.py | duplicate gap | uniform 0.5-5.0 s after the original's actual send |
| producer.py | random seed | 42 |
| stage1.py | distance valid range | [0, 100] miles |
| stage1.py | duration valid range | > 0 and <= 300 minutes |
| stage1.py | micro-batch trigger | 1 s |
| stage1.py | Bloom snapshots kept | 3 |
| sampling.py | hash buckets | 1000 (`mmh3(str(zone), seed) mod 1000`) |
| bloom.py | Bloom hash seed | 0 (stored in the file header) |

### Proposed additions (not from the spec; to confirm)

| Key | Proposed value | Why |
|-----|----------------|-----|
| consumer group ids | `stage1-clean`, `stage2-analytics`, `stage3-lsh`, `final-consumer` (optionally suffixed with the run id) | Stage 2 and 3 must be separate groups so both read all of `taxi.clean`; a run suffix avoids stale offsets |

## Data contracts

Topics (names fixed):

| Topic | Producer | Consumer | Key | Partitions (default) |
|-------|----------|----------|-----|----------------------|
| taxi.raw | Producer | Stage 1 | pickup_zone | 4 |
| taxi.clean | Stage 1 | Stage 2, Stage 3 | TBD | 4 |
| taxi.metrics | Stage 2 | Final consumer | TBD | 1 allowed |
| taxi.lsh | Stage 3 | Final consumer | TBD | 1 allowed |

**taxi.raw event** (the spec's fields plus `dropoff_time`, added at your request so Stage 1 can compute the trip duration; the spec's example does not have it):

```json
{"event_id":"2025-01-row-00000003","event_time":"2025-01-03T08:00:44","pickup_zone":26,"dropoff_zone":84,
 "trip_distance":3.25,"fare_amount":50.91,"passenger_count":1,"payment_type":1,
 "producer_ts_ms":1791928437096,"dropoff_time":"2025-01-03T08:44:56"}
```

- `event_id` is stable; a deliberate duplicate carries the same one.
- `event_time` is the pickup time and drives event-time windows. `producer_ts_ms` is the wall-clock time of that send (a duplicate or a delayed event has its own, later value) and drives end-to-end latency.
- `passenger_count` and `payment_type` are integers or `null`. Key = `str(pickup_zone)` when `key_mode=pickup_zone`; with `key_mode=none` there is no key and the producer assigns partitions round-robin.

**Producer behaviour and outputs** (`producer/producer.py`):
- Originals are due at `start + i / producer_rate`. With probability `delayed_event_rate` an original is held back 1..`max_delay_seconds` real seconds (`event_time` unchanged). With probability `duplicate_rate` the same event is sent again 0.5-5 s after the original was actually sent. The two draws are independent; a duplicate is never itself delayed.
- `results/<run_id>/producer_stats.json`: `requested_rate`, `actual_rate` (messages sent in the main phase / main-phase seconds), `total_sent`, `duplicates_sent`, `delayed_sent`, `messages_per_partition` (from delivery callbacks), `skew` (busiest partition share), plus `originals_sent`, `events_in_input`, `key_mode`, `partitions`, the rates, `main_phase_seconds`, `main_phase_messages`, `drain_seconds`, `delivered`, `failed`, `interrupted`, `seed`.
- `results/<run_id>/producer_truth.csv`: one row per message sent, in send order: `event_id`, `is_duplicate` (0/1), `delay_s` (intended delay for delayed originals, else 0), `send_ts_ms` (equals that message's `producer_ts_ms`).

**Loader output** (`common.data.load_trips`, used only by the producer): a DataFrame sorted by pickup time with columns `event_id`, `pickup_datetime`, `dropoff_datetime`, `PULocationID`, `DOLocationID`, `trip_distance`, `fare_amount`, `passenger_count`, `payment_type` (the spec's Section 2.1 names).
- Mapping to the raw event: `pickup_datetime` -> `event_time`, `PULocationID` -> `pickup_zone`, `DOLocationID` -> `dropoff_zone`; the producer adds `producer_ts_ms`. `dropoff_datetime` is kept so a duration can be computed (Q14 unresolved).
- `event_id` = `<yyyy-mm of pickup>-row-<8-digit 0-based row number in the original file>`, for example `2025-01-row-00000001`. Stable across runs, `num_events` and cleaning changes.
- Dropped rows: missing pickup or drop-off zone, missing or unparseable timestamp, dropoff before pickup (my extra rule). Ties in pickup time keep file order.
- Accepted source columns: `tpep_*` / `lpep_*` / plain names, any case; `passenger_count` and `payment_type` are optional (NaN if absent). Formats: `.parquet`, `.csv`, `.csv.gz`.
- Row counts: `df.attrs["rows_read"]`, `df.attrs["rows_clean"]` (before truncating to `num_events`).

**taxi.clean event** = raw event plus:

| Field | Definition |
|-------|-----------|
| route_key | `<pickup_zone>-<dropoff_zone>` |
| trip_duration_min | dropoff minus pickup, in minutes (2 decimals) |
| slow_trip_bit | 1 if trip_duration_min > `slow_trip_minutes` (30), strictly greater, else 0 |
| bloom_seen_before | JSON boolean: Bloom membership result on event_id (mark only, never a reason to drop) |
| stage1_ts_ms | Wall clock when Stage 1 emits the record |

Field order of a `taxi.clean` message: the 10 `taxi.raw` fields, then `route_key`, `trip_duration_min`, `slow_trip_bit`, `bloom_seen_before`, `stage1_ts_ms`. Key = `str(pickup_zone)`; `taxi.clean` records are written in Bloom-processing order within each batch.

**Stage 1 validation** (first failing rule is the reject reason; rejects are counted, not forwarded):

| Reason | Rule |
|--------|------|
| malformed_json | not parseable JSON, or a field has the wrong type (for example `pickup_zone: "abc"`) |
| missing_event_id | `event_id` null or empty |
| missing_zone | `pickup_zone` or `dropoff_zone` null |
| bad_timestamp | `event_time` or `dropoff_time` does not parse as `yyyy-MM-ddTHH:mm:ss` |
| missing_fare | `fare_amount` null |
| negative_fare | `fare_amount` < 0 |
| distance_out_of_range | `trip_distance` null, < 0 or > 100 |
| bad_duration | duration <= 0 or > 300 minutes |

**Stage 1 outputs:** `results/<run_id>/stage1_stats.json` (rewritten every batch): `events_in`, `events_out`, `rejected`, `rejected_by_reason`, `bloom_seen_before` (count), `eps_overall` (events in / time since this process's first batch), `eps_last_batch`, `last_batch_events_in`, `last_batch_seconds`, `last_batch_id`, `batches`, and a `bloom` block (`n_inserted`, `m`, `k`, `memory_bytes`, `theoretical_fp_rate`, `target_fp_rate`, `n_expected`, `fill_ratio`). Bloom and counter snapshots per batch: `checkpoint_dir/stage1_bloom/bloom_<batch>.bin`.

**Bloom evaluation:** `results/<run_id>/bloom_eval.json` from `scripts/eval_bloom.py`: `by_arrival_order` and `by_send_order` blocks (`TP`, `FP`, `TN`, `FN`, `new_events`, `real_duplicates`, `fp_rate`, `fn_rate`), `m`, `k`, `n_inserted`, `theoretical_fp_rate` (end of run), `expected_fp_rate_over_run`, `order_disagreements`, `false_positive_examples`, and record counts (read, evaluated, replayed copies ignored, not in truth).

**taxi.metrics / taxi.lsh:** compact JSON summaries; exact schemas TBD, but they must carry what the final consumer needs for the standardized output.

**results.jsonl** (one object per report/window; extra fields allowed):

```json
{"run_id": "P3-medium", "window_start": "...", "window_end": "...",
 "events_processed": 100000, "producer_eps": 1000.0, "stage2_eps": 970.0,
 "consumer_lag": 130, "latency_p50_ms": 210, "latency_p95_ms": 860,
 "bloom": {"fp_rate": 0.009, "fn_rate": 0.0},
 "sampling": {"exact_mean_fare": 18.4, "sample_mean_fare": 18.1, "error_pct": 1.63},
 "hll": {"exact_routes": 9840, "estimate": 9735, "error_pct": 1.07},
 "dgim": {"k": 5000, "exact_ones": 812, "estimate": 790, "error_pct": 2.71},
 "lsh": {"candidates": 142, "true_pairs": 38, "recall": 0.947, "candidate_reduction": 0.991}}
```

## How to run

What works today (run from the project root; `.venv` is not created yet, all tests so far used a scratch venv with the same packages):

```
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt   # once (pyspark alone is about 480 MB)
scripts/check_prereqs.sh              # Java, Kafka, Python + packages, port 9092, dataset; prints fix commands
scripts/kafka_start.sh                # background single-node KRaft broker in ./.kafka-data
.venv/bin/python scripts/topics.py [--set partitions=2]    # recreate taxi.raw/clean (N partitions), taxi.metrics/lsh (1)
rm -rf checkpoints                    # whenever topics were recreated: old Spark offsets and Bloom snapshots are stale

# terminal 1: Stage 1 (first run downloads the Spark Kafka jars, about 45 s; JDK 17 is found automatically)
.venv/bin/python stage1_clean_bloom/stage1.py --set run_id=demo --set data_path=...      # Ctrl-C stops it cleanly
# terminal 2, once terminal 1 prints "stage1 running"
.venv/bin/python producer/producer.py --set run_id=demo --set data_path=/path/to/taxi.parquet --set num_events=3000
# when results/demo/stage1_stats.json shows events_in equal to the producer's total_sent, Ctrl-C terminal 1
.venv/bin/python scripts/eval_bloom.py --set run_id=demo      # -> results/demo/bloom_eval.json

.venv/bin/python tests/smoke_kafka.py # 5 keyed messages out and back
scripts/kafka_stop.sh                 # stop (data kept)
scripts/kafka_reset.sh                # stop + wipe .kafka-data
```

Offline tests (no Kafka needed): `.venv/bin/python -m unittest common.test_config -v`, `tests/test_bloom.py`, `tests/test_reservoir.py`, `tests/test_sampling.py` (the last one finds the data through `$TAXI_DATA`, then `config.yaml`'s `data_path`, then `~/Downloads/yellow_tripdata_2026-01.parquet`; about 20 s).

**Forced false-positive experiment** (the spec asks for one if the default run shows none): same steps as above with `--set bloom_expected_items=<smaller>` on Stage 1 only (the producer and `eval_bloom.py` need the same `run_id`; `eval_bloom.py` reads m and k from the stats file). With N events inserted the average FP rate over the run is about 0.5% at `bloom_expected_items` = N, about 3% at N/2 and well above that at N/3, so use roughly N/2 to see a few dozen false positives in a 3,000-event run. With the default 200,000-item filter you would need over 200,000 events.

By hand (broker running): create `kafka-topics --bootstrap-server localhost:9092 --create --topic test --partitions 1 --replication-factor 1`; send `echo "hello" | kafka-console-producer --bootstrap-server localhost:9092 --topic test`; read `kafka-console-consumer --bootstrap-server localhost:9092 --topic test --from-beginning --max-messages 1`. Use the `.sh` names if your binaries have them.

Notes: `topics.py` needs the broker up and all stages stopped, and deletes every consumer group. `check_prereqs.sh` reads `config.yaml` only (no `--set`) and uses `PYTHON=...` or `.venv/bin/python` if present. Stage 1 must be started before or after the producer (it reads from `earliest`), but its checkpoint must be wiped after topics are recreated.

Target (not written yet): one command, `./run_all.sh`, that does the preflight, starts Kafka, recreates topics, wipes checkpoints, starts all stages and the producer, and writes `results/results.jsonl`. The README must list the exact commands. Parts of the planned preflight now exist as scripts: Kafka and Java checks (`check_prereqs.sh`), the project-local broker with a wipe (`kafka_reset.sh` then `kafka_start.sh`), and topic creation (`topics.py`).

Planned start order after the preflight (proposed): final consumer, Stage 2, Stage 3, Stage 1, then the producer last, so every consumer is ready before events flow. Each stage is its own process with its own group id (see Architecture); Spark manages its own offsets, so for the PySpark stages the group id in the table is not used.

## Measurements

Experiments required, results go to `results/experiment_summary.csv`:

| Experiment | Settings | Status |
|------------|----------|--------|
| P1 | 1 partition, 1 consumer, key pickup_zone | [ ] |
| P2 | 4 partitions, 1 consumer, key pickup_zone | [ ] |
| P3 | 4 partitions, 4 consumers, key pickup_zone | [ ] |
| P4 | 4 partitions, 6 consumers, key pickup_zone | [ ] |
| K1 vs K2 | 4 partitions; key pickup_zone vs no key / round-robin | [ ] |
| Rate low / medium / high | 4 partitions, 4 consumers | [ ] |
| LSH settings | 20x5 and one other split of 100 | [ ] |
| Reservoir k | 100, 1,000, 10,000 | [ ] offline test done (see Results so far); not yet in Stage 2 |
| Bloom FP demo | small filter if no FP in default run | [ ] scratch run done (109 false positives with `bloom_expected_items=1500`); keep one run in `results/` |
| 5.3 event vs entity sampling | budgets 5 / 10 / 25%, 8 real hourly windows | [x] offline; the Stage 2 streaming version is not built |
| Late event | watermark/lateness policy, one example | [ ] |
| Restart | stop and restart Stage 2 | [ ] |

Per run: produced/s, processed/s, p50 and p95 latency, max lag, partition skew, HLL error, DGIM error, sampling error, LSH recall. Record actual rates, not requested ones. Recreate taxi.raw and taxi.clean before every run.

### Results so far (2026-10-14, scratch runs; not yet kept in `results/`)

**Bloom filter, unit test** (200,000 random ids inserted, 200,000 new ids checked): observed FP rate 1.031% (2,063 false positives) vs theoretical 1.004%; m = 1,917,012 bits, k = 7, 239,627 bytes, fill 0.518; no false negatives.

**Stage 1 + Bloom on a synthetic 3,000-trip stream** (5% duplicates, 5% delayed up to 3 s, plus 14 injected bad or edge-case events):
- Rejects matched exactly: malformed_json 2, missing_event_id 1, missing_zone 1, bad_timestamp 1, missing_fare 1, negative_fare 1, distance_out_of_range 2, bad_duration 3. Duration exactly 30 gives `slow_trip_bit` 0, 31 gives 1.
- in 3,155 = out 3,143 + rejected 12 (nothing dropped for the Bloom result); 140 duplicate pairs, 0 false negatives, 0 false positives.
- Restart on the same checkpoint: Bloom filter and counters restored from the snapshot of batch 11; 20 of 20 resent ids flagged, 0 of 30 new ids flagged, no old event re-emitted, counters continued (3,155 + 50 = 3,205).
- Speed: per-batch 1,000-2,600 events/s for batches of 300-1,400 events on the M5 with `local[4]`; small batches cost about 0.3-0.7 s each.

**Bloom evaluation** (`scripts/eval_bloom.py`, 3,000 originals each):

| Run | TP | FP | TN | FN | FP rate | Expected over the run |
|-----|----|----|----|----|---------|-----------------------|
| A: default filter (200,000 items) | 148 | 0 | 3,000 | 0 | 0% | about 0% |
| B: `bloom_expected_items=1500` (m = 14,378, k = 7) | 141 | 109 | 2,891 | 0 | 3.63% | 3.18% (14.0% at the end of the run) |
| C: `key_mode=none` | 147 | 0 | 3,000 | 0 | 0% | about 0% |

Send order and arrival order never disagreed in these runs. The observed 109 false positives against about 95 expected is within normal variation.

**Producer** (synthetic 3,000-trip file): 500/s requested gave 499.5-503.4 messages/s; 1,000/s gave 981.8 (short run, delayed events still pending at the end of the main phase); an exaggerated 10%/10% run gave 314.5 against 300. `key_mode=none` gave exactly equal counts (764 per partition). Skew with keys on 29 synthetic zones: 0.267.

**Reservoir sampling** (100,000 fake lognormal fares, exact mean 17.8350, 50 seeds per k):

| k | average % error | max % error | expected from theory |
|---|-----------------|-------------|----------------------|
| 100 | 6.449% | 22.166% | 5.260% |
| 1,000 | 1.473% | 4.563% | 1.656% |
| 10,000 | 0.470% | 1.222% | 0.499% |

**5.3 Event sampling vs entity sampling** (real January 2026 data, 8 hourly windows, 100 random trials each, percentage points; bias = mean estimate - exact, spread = standard deviation of the estimate). Budget = stored events per window as a share of the previous window's events; both samplers stored about the same number of events (for example 593 vs 599 at 10%).

| Budget | Event: bias | Event: spread | Event: RMSE | Entity: bias | Entity: spread | Entity: RMSE |
|--------|-------------|---------------|-------------|--------------|----------------|--------------|
| 5% | -26.0 | 2.4 | 26.5 | +2.1 | 18.3 | 18.5 |
| 10% | -13.1 | 2.4 | 14.9 | +0.8 | 12.3 | 12.4 |
| 25% | -5.1 | 1.9 | 7.6 | -0.1 | 6.3 | 6.4 |

At 10%, event sampling's bias ranged from -3.5 (busy Thursday 18:00) to -24.5 (quiet Sunday 03:00); entity sampling's stayed between -0.4 and +1.7. The exact diverse fraction in the windows was 31-41% of 125-208 active zones.
- **Why event sampling is biased low:** a zone is diverse if it has at least 10 distinct drop-offs. Thinning a zone's trips lowers its distinct count, so diverse zones look non-diverse, and zones whose few trips were all dropped leave the active-zone count. The bias shrinks only as the budget grows.
- **Why entity sampling is unbiased but noisy:** each kept zone keeps all its trips, so it is classified exactly and the estimate is the exact fraction of a random subset of zones. At a 10% budget that is only about 20-25 zones, so the estimate has a standard deviation of roughly 12 points in one window.
- **Which is more reliable:** entity sampling has the lower total error (RMSE) at every budget and is the only one that converges to the exact value with more data. The statistic depends on a zone's complete behaviour, so the sampling unit must be the zone. For a linear statistic such as the mean fare (5.2) event sampling is fine.
- **Caveats:** the 8 windows were chosen by me; the spread comes from hash seeds, not from different days; the data is the raw output of `load_trips`, not Stage 1's cleaned stream; an empty sample counts as an estimate of 0.

## Known issues

- Dataset: the real file exists (`~/Downloads/yellow_tripdata_2026-01.parquet`) but `config.yaml`'s `data_path` still points to the placeholder `data/taxi.parquet`, so `check_prereqs.sh` reports it missing. `load_trips` on the real file: 3,724,889 rows read, 1 dropped, about 15 s; 6 trips start in December 2025 and 1 in February 2026 (kept; their `event_id` carries their own month). The first rows have negative fares and trips of 3 seconds, so Stage 1 will reject some real events (how many is not measured).
- All producer, Stage 1, Bloom and evaluation numbers so far come from a synthetic 3,000-trip file, not the real data in Kafka. No results are kept under `results/` yet (scratch runs only).
- Stage 1 first run needs internet (Spark downloads the Kafka connector jars, about 45 s and 240 MB into `~/.ivy2*`). `checkpoint_dir` must be deleted whenever topics are recreated.
- Stage 1 is at-least-once: a replayed batch writes its events twice. A crash in the middle of a batch, and a speed-up with `local[N]` above 1, were not tested.
- Stage 1 sorts a batch by (offset, partition); that is not send-time order when partitions are unbalanced. Rejected events are counted only (no dead-letter topic).
- `broker.address.family=v4` is set only in the producer. `topics.py`, `smoke_kafka.py`, `eval_bloom.py` and the Spark Kafka source use `localhost` as is (Spark's Java client was not observed to stall).
- A FutureWarning from PySpark about the pandas version appears at start-up; pandas 3.0.6 is installed; not examined.
- The broker keeps the default `auto.create.topics.enable=true`; a running client can re-create a deleted topic with 1 partition. Stop all stages before `topics.py`.
- `tests/smoke_kafka.py` leaves 5 messages in `taxi.raw`; run `topics.py` afterwards.
- `requirements.txt` has lower bounds only. Tested with confluent-kafka 2.16.0, pyyaml 6.0.3, pandas 3.0.6, pyarrow 26.0.0, mmh3 (5.x), pyspark 4.2.0 on Python 3.14.6. pandas 3.x needs Python 3.11+ while `check_prereqs.sh` allows 3.10+.
- Stage 2 (HLL/FM, DGIM, reservoir and 5.3 inside the stream), Stage 3, the final consumer, `run_all.sh`, the README and `architecture.png` are not built.
- Engine facts checked 2026-10-14: PyPI `apache-flink` 2.3.0 has wheels only for Python 3.9-3.12, so PyFlink cannot run on the system Python 3.14. Global pip refuses installs (PEP 668), so Python tooling needs a venv.
- The file named `.pdf` in Downloads is actually a Word document (identical to the `.docx`); a PDF reader rejects it.
- Resolved: the raw event now carries `dropoff_time` (previously a spec gap).

## Change log

- 2026-10-13: Created `plan.md` and `reference.md`; first draft used only the user's message.
- 2026-10-13: Rewrote both from the full spec (Downloads). Added the real goal, tasks, experiments, configuration and data contracts.
- 2026-10-13 | Replaced Configuration with all fixed names and numbers from the spec | Needed one place for every fixed value (names, config defaults, thresholds, experiment settings)
- 2026-10-14 | Filled Machine config from a read-only inspection of the Mac | README must state CPU, RAM, OS and whether Docker was used; also shows what is already installed
- 2026-10-14 | Recorded native brew Kafka (KRaft, no Docker) in Machine config and planned preflight steps in How to run | User decision; README must say whether Docker was used and the preflight covers the three setup risks
- 2026-10-14 | Added engine-compatibility facts to Known issues | Engine comparison found PyFlink/Python 3.14 and venv constraints that affect setup
- 2026-10-14 | Added engine-neutral Architecture (stages, group ids, state, restart, bottlenecks, no-file-bypass check, architecture.png description) under Overview; proposed group ids in Configuration; start order in How to run | Needed before building; the group ids and start order are proposals, not spec requirements
- 2026-10-14 | Wrote `config.yaml`, `common/config.py` (`--set` with type coercion, validation) and `common/test_config.py` | Single configuration file the TA can change without editing code (spec S3)
- 2026-10-14 | Wrote `scripts/server.properties`, `kafka_start.sh`, `kafka_stop.sh`, `kafka_reset.sh`, `_kafka_common.sh` | Native single-node KRaft Kafka with project-local data that can be wiped per run; tested start/send/read/stop/restart/reset
- 2026-10-14 | Wrote `scripts/topics.py` | Recreate topics with N partitions and clear old consumer groups before each experiment run (spec S7.2); tested incl. `--set partitions=2`
- 2026-10-14 | Wrote `tests/smoke_kafka.py` | Quick proof that keyed messages round-trip with partition and offset
- 2026-10-14 | Wrote `scripts/check_prereqs.sh` and `requirements.txt`; moved `find_bin` and `find_java` into `_kafka_common.sh` | Preflight with exact fix commands; avoids duplicated lookup code (Kafka scripts retested)
- 2026-10-14 | Wrote `common/data.py` (`load_trips`); added pandas and pyarrow to `requirements.txt` | Producer needs a loader that maps columns, cleans, sorts and assigns stable `event_id`s; tested on synthetic data only
- 2026-10-14 | Updated File map, Configuration, Data contracts, How to run, Known issues and Machine config | Reflect the files and defaults written so far
- 2026-10-14 | Wrote `producer/producer.py` (basic, then duplicates, delayed events via a heap, `key_mode`, stats and truth files); set `broker.address.family=v4` there | Spec Task 1 producer; the IPv4 setting removed 1-20 s first-delivery stalls caused by `localhost` resolving to ::1
- 2026-10-14 | Wrote `common/bloom.py` and `tests/test_bloom.py`; added `mmh3` to `requirements.txt` | Bloom filter with reportable m, k, inserted count and save/load (spec 5.1)
- 2026-10-14 | Wrote `stage1_clean_bloom/stage1.py` (PySpark); added `pyspark` to `requirements.txt`; added an optional `extra` field to `BloomFilter.save/load` | Stage 1 (spec 4.2); the engine is now PySpark (Q30 resolved); extra stores the batch id and counters next to the Bloom bits for restart. Tests found and fixed three bugs: malformed JSON counted as missing_event_id, duplicates written before originals, noisy Ctrl-C shutdown
- 2026-10-14 | Wrote `scripts/eval_bloom.py` | Measure Bloom FP/FN against ground truth (spec 5.1); reports expected FP over the run because the filter fills as events arrive
- 2026-10-14 | Wrote `common/reservoir.py` and `tests/test_reservoir.py` | Reservoir sampling and exact running mean (spec 5.2)
- 2026-10-14 | Wrote `common/sampling.py` and `tests/test_sampling.py`; ran them on the real January 2026 file | Event vs entity sampling of the diverse fraction (spec 5.3); results in Measurements
- 2026-10-14 | Updated File map, Configuration, Data contracts, How to run, Measurements, Known issues and Machine config; found the real dataset | Reflect everything written since the last update
