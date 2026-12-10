# Plan: BDA Assignment 2 (Real-Time Taxi Stream Analytics)

Source: `BDA_Assignment_2_Streaming_Kafka_LSH` (the file in Downloads; the .pdf is actually a Word file). Section numbers below refer to it.

## Goal

Replay NYC-style taxi trips as a live stream through a multi-stage Kafka pipeline and study state, approximation, partitioning, producer/consumer speed, latency, throughput and result quality.

Topic flow (names are fixed by the spec):

```
Producer -> taxi.raw -> Stage 1 (clean + enrich + Bloom) -> taxi.clean
taxi.clean -> Stage 2 (sampling, HLL/FM, DGIM, baselines) -> taxi.metrics
taxi.clean -> Stage 3 (MinHash-LSH)                        -> taxi.lsh
taxi.metrics + taxi.lsh -> Final consumer -> console + results.jsonl
```

Core rule: after the producer, every stage reads from a Kafka topic and writes to a Kafka topic. Reading the file directly in Spark/Flink fails the assignment. Engine must be Flink, Spark Structured Streaming or Kafka Streams (or an approved equivalent). Laptop scale is fine.

## Deliverables (Section 10)

| # | Item | Notes | Status |
|---|------|-------|--------|
| 1 | `README.md` | max 4 pages; commands for Kafka, topics, each stage, default run; framework + why; machine config; one paragraph per experiment with main observation; known limitations | [ ] |
| 2 | `architecture.png` | | [ ] |
| 3 | `config.yaml` | or equivalent; see parameters in reference.md. Written 2026-10-14 (`data_path` is still a placeholder) | [x] |
| 4 | `producer/` | | [ ] |
| 5 | `stage1_clean_bloom/` | | [ ] |
| 6 | `stage2_stream_analytics/` | | [ ] |
| 7 | `stage3_lsh/` | | [ ] |
| 8 | `final_consumer/` | | [ ] |
| 9 | `results/results.jsonl` | one JSON object per report/window | [ ] |
| 10 | `results/experiment_summary.csv` | experiment table | [ ] |
| 11 | `LLM_USAGE.md` | LLMs used; 5 important prompts; at least 1 incorrect/unsuitable output and the fix; paragraph on what we can explain unaided | [ ] |
| 12 | `run_all.sh` | or .bat / make / docker-compose equivalent; one-command default run | [ ] |

## Marking scheme (Section 12): 40 marks

| Component | Marks | What is checked |
|-----------|------:|-----------------|
| Kafka multi-stage pipeline | 6 | Correct topic flow; no file bypass after producer; reproducible execution |
| Streaming algorithms | 12 | Bloom 2, reservoir + sampling design 3, HLL/FM 3, DGIM 4 |
| LSH task | 5 | Destination sets, MinHash/LSH candidates, exact Jaccard check, recall/reduction analysis |
| Partitioning + rate experiments | 7 | Partition/consumer tests, key strategy, throughput, lag, p50/p95 latency, interpretation |
| Event time + restart behavior | 3 | Late-event/watermark handling; restart/offset/state observation |
| Results + reproducibility | 3 | Standard JSONL/CSV, README, config, experiment table |
| Demo + understanding | 4 | Explain and modify the LLM-assisted solution; understand results and trade-offs |
| **Total** | **40** | |

## Decisions

"Choice" entries marked (proposed) are my suggestion for you to confirm or change. Entries marked "fixed" come from the spec.

| Decision | Options | Choice | Reason |
|----------|---------|--------|--------|
| Topic names | any | fixed: taxi.raw, taxi.clean, taxi.metrics, taxi.lsh | Spec: do not invent others |
| Partitions (default) | 1 / 4 | fixed: 4 for raw and clean; metrics and lsh may be 1 | Spec 4 |
| Baseline Kafka key | pickup_zone / none | fixed: pickup_zone | Spec 4.1 |
| Processing engine | Flink / Spark Structured Streaming / Kafka Streams / plain Kafka consumers (needs approval) | Spark Structured Streaming via PySpark, `local[consumers]` (your decision, 2026-10-14: step 12 asked for a PySpark job) | You gave no reason, so these are mine: Python end to end, `foreachBatch` suits the custom sketches (Bloom, reservoir, HLL, DGIM, MinHash), and it runs on Python 3.14 + JDK 17 (tested). Costs: first run needs internet for the Kafka jars; Python on the driver may cap throughput; see Engine options for the others |
| Language | Python / Java / Scala | Python (follows the engine choice) | PySpark, Kafka clients and all tests so far are Python |
| Kafka runtime | Docker Compose / local install | Native Homebrew Kafka 4.3.1 in KRaft mode, no Docker (user decision, 2026-10-14) | Smaller footprint on 16 GB (no Docker VM), cleaner throughput/lag/latency measurements, simple `localhost:9092` networking, already installed. Cost: reproducibility depends on `run_all.sh`; see Risks |
| Bloom filter | library / hand-written | Hand-written `common/bloom.py` with `mmh3` double hashing (your request, step 11) | Parameters (m, k, inserted) are reported directly; sizing formulas in comments; save/load for restart |
| Reservoir sampling | hand-written | Hand-written Algorithm R, `common/reservoir.py` (your request, step 14) | Simple; k = 100, 1,000, 10,000; fixed-seed option; compensated exact running mean for the baseline |
| HLL | framework/library / hand-written; or Flajolet-Martin | TBD | Library allowed; precision 12 in config |
| DGIM | hand-written | fixed: written by us | Spec: must be implemented by the group |
| MinHash | library / hand-written | TBD | Library allowed |
| LSH second setting | e.g. 25x4, 10x10, 50x2 | Proposed: 25 bands x 4 rows (`lsh_alt_bands`, `lsh_alt_rows` in `config.yaml`) | Valid split of 100 hashes; more candidates and higher recall than 20x5, so the trade-off is visible. Default 20x5 is required |
| Event-time policy | watermark + allowed lateness (value TBD) | TBD | Must report policy and one late-event example |
| Restart semantics | at-least-once / exactly-once | TBD | Must state whether duplicates can occur and how observed |
| Dataset segment | month / day subset | TBD | Same segment for all experiments |
| Config format | YAML / JSON / .env / CLI | YAML | Matches `config.yaml` in the structure |
| Consumer group ids | any | Proposed: `stage1-clean`, `stage2-analytics`, `stage3-lsh`, `final-consumer`, optionally suffixed with the run id (not yet confirmed) | Stage 2 and 3 both read `taxi.clean` and must each get every event, so they need separate groups; a run suffix avoids stale offsets |
| Kafka broker config | any | Single-node KRaft: node.id 1, listeners `localhost:9092` + controller `9093`, `log.dirs=./.kafka-data` (your request, 2026-10-14) | Project-local data can be wiped for clean runs; controller port 9093 must be free |
| Kafka scripts | manual commands / scripts | `scripts/kafka_start.sh`, `kafka_stop.sh`, `kafka_reset.sh` (+ shared `_kafka_common.sh`); JDK 17+ found and set automatically (your request, extra helper file is mine) | Runs on brew `kafka` or `.sh` names; stops by saved PID so no other broker is touched |
| Topic management | CLI / Python AdminClient | `scripts/topics.py` with `confluent-kafka` AdminClient (your request); replication factor 1 | Single broker. Deletes ALL consumer groups on the broker (my choice, see Q36) |
| Python environment | global / venv | Project `.venv` + `requirements.txt` (proposed) | Global `pip install` is blocked on Homebrew Python (PEP 668); `check_prereqs.sh` uses `.venv` automatically |
| Python packages | - | `confluent-kafka>=2.16.0`, `pyyaml>=6.0`, `pandas>=2.2`, `pyarrow>=15` (mine) | What the code written so far imports; lower bounds only (see Risks) |
| `event_id` format | any | `<yyyy-mm of pickup>-row-<8-digit 0-based row number in the original file>` (mine; format from the spec example) | Stable across runs and `num_events`; unique per row. Numbering base is my guess (Q37) |
| Cleaning rules | spec: missing zones, invalid timestamps | Also drop rows with dropoff before pickup (mine) | My reading of "invalid timestamps"; a negative duration would break `trip_duration_min` (Q38) |
| Config defaults I picked | - | `num_events` 100000 (0 = all), `consumers` 4, `run_id` `default-run`, `checkpoint_dir` `checkpoints`, `results_dir` `results`, `data_path` `data/taxi.parquet` (placeholder) | The spec gives no values for these keys |
| Producer duplicates and delays | any | Duplicate: same event re-sent 0.5-5 s after the original's actual send time. Delayed: held in a heap 1..`max_delay_seconds` of real time, `event_time` unchanged, `producer_ts_ms` = actual send time. Drawn independently; a duplicate is never itself delayed; fixed seed 42 (mine, within your step 10 spec) | Keeps `event_time` truthful while producing real out-of-order arrival; a duplicate always follows its original (Q10) |
| Producer actual rate | any | Messages sent from first send until the last original is dispatched, divided by that time; the drain of still-delayed events is reported separately (mine) | Excludes startup and the final flush (your request); duplicates add and held-back events subtract a few percent |
| Round-robin for `key_mode=none` | librdkafka default / explicit partition | Explicit `i mod partitions` (mine) | librdkafka's default for null keys is random, not round-robin (seen: uneven counts) |
| Kafka client address family | default / IPv4 | `broker.address.family=v4` in the producer (mine) | Broker listens on 127.0.0.1 only; with `localhost` the client sometimes waited 1-20 s for its first delivery. Not yet applied in `topics.py`, `smoke_kafka.py`, `eval_bloom.py` |
| Stage 1 validation | spec: validate fields | Your 5 rule groups, split into 8 reasons; distance valid in [0, 100] miles, duration in (0, 300] minutes, null fare rejected as `missing_fare` (ranges and extra reasons are mine) | See Q40. Rejects are only counted; nothing is written for them (Q39) |
| Stage 1 batch handling | any | 1 s trigger; sort accepted rows by (offset, partition); Bloom on the driver; each batch written from one task (`coalesce(1)`); per-batch Bloom + counter snapshots (keep 3) in `checkpoint_dir/stage1_bloom/` (mine) | Single-task write keeps per-key order (a duplicate had landed before its original without it); snapshots let a replayed batch restore the pre-batch Bloom state |
| Bloom evaluation ground truth | spec: producer knows the resent ids | "Real duplicate" = second or later occurrence in arrival order at Stage 1 (primary); send-order result from `producer_truth.csv` printed beside it (mine) | The filter can only see arrival order; both agree unless a duplicate overtakes its original (Q10) |
| 5.3 sampling budget | any | Budget B = stored events per window, as a share of the previous window's events (5 / 10 / 25% tested). Event q = B / N_prev; entity q = hash threshold (multiple of 1/1000) so zones below it held about B events in the previous window (mine) | Both use only information a stream has; plain q = B/N would not equalise entity storage (zones differ in size). The first window has no previous window (Q41) |
| Entity hash | any | `mmh3(str(zone), seed) mod 1000 < round(q*1000)`; seed = salt (your spec) | Deterministic and uniform; different salts give different zone subsets |

### Engine options (compared 2026-10-14; you decide)

Facts marked (verified) come from official docs or PyPI checked today. Facts marked (unverified) come from secondary sources or my own knowledge, and nothing was installed or run.

| | Spark Structured Streaming (PySpark, `local[N]`) | PyFlink (local mini-cluster) | Kafka Streams (Java) | Plain Python, `confluent-kafka` (backup, TA approval needed) |
|---|---|---|---|---|
| Language | Python | Python | Java | Python |
| macOS install pain | Medium | High | Low-medium | Low |
| Java needed | 17, 21 or 25 (verified, Spark 4.2.0) | 17 recommended, 11 supported, 21 experimental (verified, Flink 2.3) | 11+ for Streams (unverified); 17 for the broker | None for the client |
| Python needed | 3.10+ (verified); 3.14 untested | 3.9-3.12 only (verified: no wheels for 3.13/3.14) | None | 3.14 has a wheel (verified, 2.16.0) |
| Kafka connector | Extra JAR fetched at first run (`--packages`) | Extra JAR to download and pass in (version match unverified) | Built in | Built in |
| Fit for P1-P4 and the TA question | Weaker | Good | Best | Good, but may not count as an engine |

#### Spark Structured Streaming (PySpark, `local[N]`)
- **Install:** `pip install pyspark` in a venv (4.2.0 is a source-only package that bundles Spark; needs JDK 17/21/25 and Python 3.10+). The Kafka source is a separate JAR, pulled by Ivy at first run, so the first run needs internet and `run_all.sh` would fail offline.
- **Custom logic:** Easiest route is `foreachBatch`: each micro-batch arrives as a DataFrame and you run plain Python (Bloom, DGIM, reservoir, HLL, MinHash) on it, keeping sketches as Python objects on the driver. `applyInPandasWithState` / `transformWithState` give keyed state on the executors but are more complex. Python on the driver is single-threaded, which can cap throughput.
- **Event time:** Built in: `withWatermark("event_time", "20 seconds")` plus `window()`. Records older than the watermark are dropped from aggregations. This only applies to DataFrame aggregations; windows inside your own `foreachBatch` sketches are yours to write.
- **Checkpoints / restart:** `checkpointLocation` stores offsets and state per micro-batch; a restarted query resumes from the last committed batch. Offsets are tracked by Spark, not by a Kafka consumer group, so `kafka-consumer-groups` will not show its lag; lag must be computed from the progress report (latest vs processed offsets). The Kafka sink is at-least-once, so the last batch can be reprocessed after a crash (duplicates possible).
- **Slots:** `local[N]` gives N task slots. The Kafka source makes one Spark task per Kafka partition, so P1 = 1 partition, `local[1]`; P2 = 4 partitions, `local[1]`; P3 = `local[4]`; P4 = `local[6]`, where 2 slots have no partition to read (they only help shuffles). It is one application, not N consumer-group members, so the "6 consumers vs 4 partitions" explanation needs care.

#### PyFlink (local mini-cluster)
- **Install:** `pip install apache-flink` (2.3.0). Wheels exist only for Python 3.9-3.12, so you need a separate Python 3.12 (or 3.11) venv, because your system Python is 3.14. Java 17 recommended. The Kafka connector JAR must be downloaded and added with `pipeline.jars`; whether a connector exists for Flink 2.3 is unverified. Most setup work of the four.
- **Custom logic:** DataStream API with `KeyedProcessFunction` / `MapFunction`: per-event Python code with `ValueState`/`MapState` and timers. A natural fit for sketches, but Python operators run in a separate Python worker process, so there is per-event overhead.
- **Event time:** Strongest of the four: `WatermarkStrategy.for_bounded_out_of_orderness`, event-time windows, allowed lateness and a side output for late events (the late-event example is easy to show). Gotcha: an idle source subtask (more parallelism than partitions) holds back the watermark unless you set idleness.
- **Checkpoints / restart:** Enable checkpointing; the Kafka source stores offsets in the checkpoint. A mini-cluster dies with its process, so the restart test means re-running the job with a restore path (`execution.savepoint.path`) and retained checkpoints. Doable but fiddly. Sink is at-least-once unless you use a transactional Kafka sink.
- **Slots:** `set_parallelism(N)` = N subtasks, and the mini-cluster needs at least N slots (`taskmanager.numberOfTaskSlots`). P1-P4 = parallelism 1, 1, 4, 6; with 4 partitions the 2 extra source subtasks sit idle. `keyBy` forces a shuffle, which answers the "did the framework repartition?" question.

#### Kafka Streams (Java)
- **Install:** It is a library, no cluster or extra process: `brew install maven`, add the `kafka-streams` dependency (match the broker, 4.3.x), run with JDK 17. All stages would be written in Java. (The producer can stay in any language.) Easiest install, but requires Java code.
- **Custom logic:** Processor API (`process()` with state stores and punctuators for periodic summaries); the DSL is enough for Stage 1 enrichment. Bloom, HLL, MinHash have Java libraries (Guava, Apache DataSketches); DGIM is ours. Sketches kept as plain objects are lost on restart unless stored in a state store (restart observation).
- **Event time:** A `TimestampExtractor` reads `event_time`. Windows use `TimeWindows.ofSizeAndGrace`; the grace period is the allowed lateness and records past it are dropped. No separate watermark: stream time is the max timestamp seen. `suppress(untilWindowCloses)` gives one final result per window.
- **Checkpoints / restart:** Offsets are committed to the Kafka consumer group (`application.id`), so `kafka-consumer-groups --describe` shows offsets and lag directly. State stores are local RocksDB backed by changelog topics and are restored on restart. `processing.guarantee=exactly_once_v2` avoids duplicates (needs transactions, so check the single-broker settings); the default is at-least-once.
- **Slots:** `num.stream.threads` = N threads (or N app instances) in one consumer group; tasks = input partitions. P1-P4 = 1 partition/1 thread, 4/1, 4/4, 4/6, where 2 threads sit idle (visible in `--describe`). This is exactly the TA's "why 6 consumers don't beat 4" question. With a null key, a key-based operation adds a repartition topic automatically, which answers the K1/K2 question.

#### Plain Python with `confluent-kafka` (backup; ask the TA first)
- **Install:** `pip install confluent-kafka` in a venv; a Python 3.14 macOS arm64 wheel exists (verified). No JVM for the client.
- **Custom logic:** Everything is your own code, so full control and the easiest debugging, but also nothing is provided.
- **Event time:** You write windows and the watermark yourself (for example, watermark = max event_time minus lateness).
- **Checkpoints / restart:** Consumer-group offsets with manual commit give at-least-once. State survives only if you checkpoint sketches yourself (for example pickle to disk). Lag via `kafka-consumer-groups`.
- **Slots:** N worker processes in the same group; Kafka assigns partitions, so 6 on 4 partitions leaves 2 idle (real consumer-group behaviour). Use processes, not threads (the GIL).
- **Risk:** The spec asks for Flink/Spark/Kafka Streams "or an approved equivalent"; without TA approval this could cost marks (see Q27).

#### Recommendation (you decide)
1. **Kafka Streams:** best match for P1-P4, lag, the restart test, repartitioning and the "6 vs 4" question, and the easiest install. The cost is writing all stages in Java.
2. **Spark Structured Streaming (PySpark):** the best choice if you want Python. Event-time windows are built in, and sketches in `foreachBatch` are simple, but lag and the slot story are less direct and the first run needs internet for the Kafka JAR.
3. **PyFlink:** best event-time features, but needs a second Python (3.12) and a connector JAR, and the restart test is the fiddliest.
4. **Plain Python:** only as a backup if the TA approves.
- **JDK:** 17 is the one version that all three engines support, so pinning `JAVA_HOME` to JDK 17 would be safe whichever you pick (this also answers part of Q29).

## Task checklist

Every must-do from the spec. Tags like (S4.1) give the spec section. Tick a box only when the item is built and tested. Setup items done so far are ticked; nothing in the pipeline stages is built yet.

### Architecture and setup (S1, S3, S4, S13)
- [x] Inspect the Mac setup (done 2026-10-14; results in reference.md Machine config)
- [x] Compare engine options (done 2026-10-14; see Decisions, Engine options). The choice itself is still open
- [x] Draft engine-neutral architecture, state and restart notes, and `architecture.png` description (done 2026-10-14; reference.md Overview > Architecture). The PNG itself is not drawn
- [x] `config.yaml` + `common/config.py` loader with `--set key=value` (types follow the YAML values; unknown keys rejected) and `common/test_config.py`, 4 tests pass (2026-10-14, scratch venv)
- [x] Kafka scripts: `scripts/server.properties`, `kafka_start.sh`, `kafka_stop.sh`, `kafka_reset.sh`; start, send/read, stop, restart (data kept) and reset all tested (2026-10-14)
- [x] `scripts/topics.py`: delete, wait, delete groups, recreate with N partitions; tested incl. `--set partitions=2` and a live group (2026-10-14)
- [x] `tests/smoke_kafka.py`: 5 keyed messages sent and read back with partition and offset (2026-10-14)
- [x] `scripts/check_prereqs.sh` + `requirements.txt` (2026-10-14)
- [x] `common/data.py` `load_trips()`: loads, maps, cleans, sorts, truncates, assigns `event_id`; tested on synthetic CSV/Parquet and on the real January 2026 file (3,724,889 rows, 1 dropped, about 15 s) (2026-10-14)
- [x] `common/bloom.py` + `tests/test_bloom.py`: 4 tests pass; 200,000 ids in, 200,000 new ids checked: observed FP 1.031% vs theoretical 1.004% (2026-10-14)
- [x] `common/reservoir.py` + `tests/test_reservoir.py`: Algorithm R, exact running mean, 6 tests pass; average % error 6.45 / 1.47 / 0.47 for k = 100 / 1,000 / 10,000 over 50 seeds (2026-10-14)
- [x] `common/sampling.py` + `tests/test_sampling.py`: exact, event and entity samplers for the diverse fraction; 5 tests pass; run on 8 real hourly windows (2026-10-14; results in reference.md Measurements)
- [x] `producer/producer.py`: replay at `producer_rate` in 10 ms slices, duplicates, heap-delayed events, `key_mode`, `producer_stats.json` and `producer_truth.csv`; tested on a synthetic file (2026-10-14)
- [x] `stage1_clean_bloom/stage1.py` (PySpark): validation with reject counts, enrichment, Bloom marking, `taxi.clean` output, per-batch stats and Bloom snapshots, restart restored the Bloom state; tested on a synthetic stream (2026-10-14)
- [x] `scripts/eval_bloom.py`: TP/FP/TN/FN against arrival and send order, FP examples, `bloom_eval.json`; tested on default, forced-FP and unkeyed runs (2026-10-14)
- [ ] Real dataset found at `~/Downloads/yellow_tripdata_2026-01.parquet` (61 MB, identical copy in `~/Downloads/Assignment1_BDA/`). Still to do: point `data_path` at it (or copy it to `data/taxi.parquet`) and rerun `check_prereqs.sh`; decide `num_events` (Q17)
- [ ] Create `.venv` in the project and install `requirements.txt` (all tests so far ran in a scratch venv outside the project)
- [ ] Verify no stage after the producer opens the taxi file (design check done; recheck by grep once code exists)
- [ ] Kafka sits between every stage after the producer; no stage reads the taxi file directly (S1)
- [x] Use one of Flink / Spark Structured Streaming / Kafka Streams, or an approved equivalent (S13) (PySpark Structured Streaming; so far only Stage 1 is built on it)
- [x] Topics named exactly `taxi.raw`, `taxi.clean`, `taxi.metrics`, `taxi.lsh` (S1) (in `config.yaml`, created by `topics.py`)
- [x] `taxi.raw` and `taxi.clean` have 4 partitions in the default run; `taxi.metrics` and `taxi.lsh` may have 1 (S4) (done by `topics.py`)
- [x] One config file (YAML/JSON/.env/CLI) holding the Section 3 parameters so the TA can change them without editing source (S3) (`config.yaml` + `--set`)
- [x] Dataset is NYC-style yellow/green taxi data or the course subset; columns mapped to the spec names (S2) (`yellow_tripdata_2026-01.parquet`, loaded through `load_trips`)
- [x] Rows with missing pickup/drop-off zone or invalid timestamps removed (S2.1) (in `load_trips`; checked on synthetic data and on the real file)

### Producer (S4.1, S2.2)
- [x] Reads records in timestamp order and publishes to `taxi.raw` at a configurable rate
- [x] Writes only to `taxi.raw` (S14) (it also writes its stats files under `results/<run_id>/`)
- [x] Message key = `pickup_zone` in the baseline (`key_mode`: `pickup_zone` or `none` = explicit round-robin)
- [x] Event has event_id, event_time, pickup_zone, dropoff_zone, trip_distance, fare_amount, passenger_count, payment_type, producer_ts_ms (plus `dropoff_time`, your step 9 request)
- [x] `event_id` stable; a deliberate duplicate carries the same `event_id`
- [x] About 2% of emitted events are duplicates (measured 1.9% at the configured 2% in a short run)
- [x] About 2% of events delayed by 1-20 seconds (delays measured 1.46-19.13 s)
- [x] Record the actual produced events/second, not only the requested rate (`producer_stats.json`)

### Stage 1: clean + enrich + Bloom (S4.2, S5.1)
- [x] Consumes `taxi.raw`, publishes to `taxi.clean`, one output event per accepted input event
- [x] Adds `route_key`, `trip_duration_min`, `slow_trip_bit`, `bloom_seen_before`, `stage1_ts_ms`
- [x] Bloom filter on `event_id`; events are marked, not dropped, on a hit (dropping only as a clearly labelled optional experiment) (verified: in = out + rejected, nothing dropped for the Bloom result)
- [ ] Report inserted IDs, bit-array size, number of hash functions, observed false-positive rate, observed false-negative rate Tooling done (`stage1_stats.json`, `bloom_eval.json`); a kept run in `results/` is still to do
- [ ] Evaluate against ground truth (the producer knows which IDs it resent) Tooling done (`scripts/eval_bloom.py`); a kept run is still to do
- [ ] Include at least one concrete false-positive example; if none occurs, run a separate small experiment (more items or smaller filter) until one does Demonstrated on a scratch run with `bloom_expected_items=1500` (109 false positives in 3,000 new events); the kept run for `results/` is still to do

### Stage 2: streaming algorithms (S5)
- [ ] Consumes only `taxi.clean`; periodically publishes compact JSON summary to `taxi.metrics`
- [ ] Exact baselines kept for every estimate (S13)
- [ ] Reservoir sampling for mean `fare_amount` at k = 100, 1,000, 10,000 (or the largest feasible): exact mean, estimated mean, % error each Offline module and test done (`common/reservoir.py`); not yet in Stage 2
- [ ] Same comparison for mean `trip_distance`
- [x] Event sampling vs entity sampling for the fraction of diverse pickup zones per 60-minute event-time window, compared to the exact answer Done offline on 8 real hourly windows (`common/sampling.py`, `tests/test_sampling.py`); the Stage 2 streaming version is not built (see the box below)
- [x] Entity sampling = deterministic hash sample of pickup zones, keeping all their events in the window (`mmh3(zone, seed) mod 1000`)
- [x] Both sampling approaches use about the same storage budget (stored events matched within about 2%, e.g. 593 vs 599 at the 10% budget)
- [x] Explain which estimate is more reliable and why (linear vs entity-dependent statistic) Entity: near-unbiased but noisy; event: precise but biased low (summary in reference.md Measurements)
- [ ] Run the 5.3 comparison inside Stage 2 per 60-minute event-time window and publish it to `taxi.metrics` (needs a rule for the first window, Q41)
- [ ] HLL or Flajolet-Martin: distinct `route_key` per 60-minute event-time window; exact count, estimate, % error, sketch parameters, approximate memory of exact vs sketch
- [ ] DGIM implemented by us, on `slow_trip_bit`, over the most recent 10,000 cleaned events
- [ ] DGIM estimate of 1s in the last k = 1,000, 5,000, 10,000 events vs exact: absolute and % error
- [ ] Report the number of DGIM buckets currently stored

### Stage 3: LSH (S6)
- [ ] Consumes `taxi.clean`, publishes to `taxi.lsh`
- [ ] At each 60-minute event-time window close, build `S(P)` = set of drop-off zones per pickup zone P; only zones with at least 20 trips
- [ ] MinHash signature per set (100 hashes by default)
- [ ] Banding (20 bands x 5 rows by default); candidate pairs from shared buckets
- [ ] Exact Jaccard on candidate pairs; keep pairs with Jaccard >= 0.50
- [ ] For evaluation only: all-pairs exact Jaccard on the window's active zones to get the true similar pairs
- [ ] Report recall, candidate precision, candidate reduction, LSH latency, exact latency
- [ ] At least two settings: default 20x5 plus one other split using 100 hashes
- [ ] Explain the trade-off between candidate count, recall and processing time

### Partitioning and performance (S7)
- [ ] Instrument producer throughput (events/s)
- [ ] Instrument Stage 1 and Stage 2 throughput (events/s)
- [ ] Instrument Kafka consumer lag for `taxi.raw` and `taxi.clean`
- [ ] Instrument end-to-end latency (final/report timestamp minus `producer_ts_ms`): p50 and p95
- [ ] Instrument partition skew (fraction of messages in the busiest partition)
- [ ] Report result quality per run: HLL error, DGIM error, sampling error, LSH recall
- [ ] P1: 1 partition, 1 consumer, key pickup_zone
- [ ] P2: 4 partitions, 1 consumer, key pickup_zone
- [ ] P3: 4 partitions, 4 consumers, key pickup_zone
- [ ] P4: 4 partitions, 6 consumers, key pickup_zone
- [ ] Same taxi segment and about the same producer rate in all four runs; topics cleared/recreated before each run
- [ ] Explain why consumers beyond the partition count may not add parallelism
- [ ] Compare P2 and P3: did multiple partitions help once consumers were parallel?
- [ ] K1 (key = pickup_zone) vs K2 (no key / round-robin) at 4 partitions and the same rate: skew, throughput, whether the framework had to repartition/shuffle for per-zone state
- [ ] Discuss ordering/locality vs hot/skewed partitions, based on measurements
- [ ] Low / medium / high producer-rate runs at 4 partitions and 4 consumers; low = pipeline keeps up, medium = near capacity, high = lag becomes visible
- [ ] Fill the rate table: produced/s, processed/s, p50, p95, max lag, HLL err, DGIM err, LSH recall; record the actual numeric rates
- [ ] Interpret quality carefully: a slow consumer raises lag/latency, not necessarily error; say what changed and why

### Event time and failure (S8)
- [ ] Event-time windows in Stage 2 and 3; report the watermark/allowed-lateness policy if the framework supports watermarks
- [ ] Show one late event and say whether it was included, updated a previous result, or was discarded
- [ ] While the producer runs, stop Stage 2 briefly and restart it
- [ ] Report what happened to lag, offsets and application state
- [ ] State whether duplicate processing can occur in the chosen setup and how it was observed or handled

### Final consumer and output (S9)
- [ ] Reads `taxi.metrics` and `taxi.lsh` (S14)
- [ ] Appends one JSON object per report/window to `results.jsonl` and prints a concise line to the console
- [ ] Mandatory fields: run_id, window_start, window_end, events_processed, producer_eps, stage2_eps, consumer_lag, latency_p50_ms, latency_p95_ms, bloom{fp_rate, fn_rate}, sampling{exact_mean_fare, sample_mean_fare, error_pct}, hll{exact_routes, estimate, error_pct}, dgim{k, exact_ones, estimate, error_pct}, lsh{candidates, true_pairs, recall, candidate_reduction}
- [ ] `results/experiment_summary.csv`

### Submission (S10)
- [ ] ZIP or Git repo with the required structure (see Deliverables)
- [ ] README.md, max 4 pages: exact commands to start Kafka, create topics, start each stage and reproduce the default run
- [ ] README: framework chosen and why
- [ ] README: machine configuration (CPU, RAM, OS, Docker/WSL/cloud)
- [ ] README: include the line "Docker was not used; Kafka runs natively."
- [ ] README: one paragraph per required experiment with the main observation
- [ ] README: known limitations / incomplete tasks
- [ ] LLM_USAGE.md: LLM names, five important prompts, at least one wrong/inefficient/unsuitable output and the fix, one paragraph on what we can explain without the LLM
- [ ] `run_all.sh` (or equivalent) runs the default run

### Section 13 "Mandatory" column
- [ ] Kafka for inter-stage communication
- [ ] One of Flink / Spark Structured Streaming / Kafka Streams (or approved equivalent)
- [ ] Bloom + reservoir/sampling + HLL/FM + DGIM
- [ ] MinHash-LSH taxi similarity task
- [ ] Required partition/rate experiments
- [ ] Event-time late-event test and one restart
- [ ] Exact baselines for evaluation

### Section 14 final checklist (verbatim)
- [ ] Producer reads taxi data and writes only to taxi.raw.
- [ ] Stage 1 reads taxi.raw and writes taxi.clean.
- [ ] Stage 2 reads taxi.clean and writes taxi.metrics.
- [ ] Stage 3 reads taxi.clean and writes taxi.lsh.
- [ ] Final consumer reads Kafka output topics and creates results.jsonl.
- [ ] Bloom false-positive rate is measured.
- [ ] Reservoir sampling and non-linear sampling comparison are complete.
- [ ] HLL/FM exact-vs-estimate result is present.
- [ ] DGIM answers k = 1,000 / 5,000 / 10,000 queries.
- [ ] LSH recall and candidate reduction are reported.
- [ ] P1-P4 partition/consumer experiments are present.
- [ ] pickup_zone vs round-robin partition-key comparison is present.
- [ ] Low/medium/high producer-rate experiment is present.
- [ ] p50/p95 latency and Kafka lag are reported.
- [ ] Late event and restart behavior have been demonstrated.
- [ ] README contains one-command/default-run instructions.
- [ ] LLM_USAGE.md is included.

## TA live checks (Section 11)

The TA may run these in any order, so each needs to work on demand:

1. [ ] Run `run_all` and see records move through taxi.raw -> taxi.clean -> output topics
2. [ ] Change `producer_rate` and show the effect on throughput and lag
3. [ ] Change partition count or consumer parallelism for a prepared experiment
4. [ ] Show one Bloom, HLL or DGIM exact-vs-approximate result when asked
5. [ ] Change DGIM k or reservoir size and rerun/report
6. [ ] Show candidate pairs and exact Jaccard for one LSH window
7. [ ] A team member explains why 6 consumers need not beat 4 when the topic has 4 partitions
8. [ ] Make a small code/configuration change on request (tests understanding of the LLM-assisted code)

## Open questions

- Which dataset or subset? Is one supplied with the course?
- Which engine? Is a plain Kafka-client implementation without Flink/Spark/Kafka Streams acceptable ("approved equivalent")?
- Team size and who owns which stage (matters for the demo questions)?
- Size of the taxi segment and the producer rates that suit this machine (needed for medium and high)?
- Late events: are they discarded, included or used to update earlier results? (Spec lets us choose, but we must report it.)
- Where does the final p50/p95 latency come from: the metrics message timestamp or the final consumer's clock?
- Deadline and submission format (ZIP or Git)?

### Vague or contradictory points in the spec (not yet answered; nothing assumed)

Metrics and output
- [ ] Q1. `consumer_lag` is one number in `results.jsonl`, but S7.1 asks for lag on both `taxi.raw` and `taxi.clean`. Is it the lag of one topic, the sum of both, or the max across partitions? Is it the value at report time or the max during the window (the rate table has "max lag")?
- [ ] Q2. `producer_eps` per window: events produced per second averaged over the window, over the whole run, or the instantaneous rate at report time? Is "window" the 60-minute event-time window or the periodic report interval? (The report interval is never specified; neither is the report frequency of Stage 2.)
- [ ] Q3. How do `producer_eps` and `consumer_lag` reach the final consumer? It reads only `taxi.metrics` and `taxi.lsh`, and the producer may write only to `taxi.raw`. So some stage must carry them. Which one? Or may the final consumer also query Kafka for lag?
- [ ] Q4. Latency: "final/report timestamp minus `producer_ts_ms`" is per event, but a report summarises many events. Which events enter p50/p95: all events since the last report, events in the window, or a sample? And is the "report timestamp" taken when Stage 2 emits or when the final consumer receives?
- [ ] Q5. `stage2_eps` and "processed/s": for the rate and P-run tables, which stage's throughput is meant when Stage 1 and Stage 2 differ?
- [ ] Q6. Partition skew: measured on `taxi.raw`, `taxi.clean`, or both?
- [ ] Q7. The example JSONL has one `sampling`, one `hll` and one `dgim` object. We must report three reservoir sizes and three DGIM k values, plus event-vs-entity sampling. Is the intention one line per k, a list inside each object, or extra fields? The entity-vs-event diversity result has no field at all.
- [ ] Q8. `experiment_summary.csv` has no defined columns. Is the rate table plus P-run results the intended content? And is `run_id` naming (`P3-medium`) required to follow a pattern for K1/K2 and default runs?
- [ ] Q9. Is `results.jsonl` one file for all runs (distinguished by `run_id`) or one per run?

Ground truth and duplicates
- [ ] Q10. Delayed events and duplicate ground truth: if the original of an event is delayed and its duplicate arrives first, which one counts as "seen before"? Can a duplicate also be delayed? Is ground truth "this `event_id` appeared earlier in arrival order" or "the producer marked it as resend"? Update 2026-10-14: `eval_bloom.py` reports both orders. In 3 test runs (keyed, forced-FP, unkeyed) they never disagreed, so the case of a duplicate overtaking its original is untested.
- [ ] Q11. Bloom ground truth must reach whoever computes FP/FN. Stage 1 writes the Bloom flag, but the spec puts the report under Stage 2, which reads only `taxi.clean`. Who knows the ground truth: an exact set in Stage 1, a flag added by the producer, or a separate check? The `taxi.raw` schema has no such flag.
- [ ] Q12. Duplicates are marked and not dropped, so they pass through `taxi.clean` into Stage 2 and 3. Should the exact baselines and the algorithms count duplicates (means, DGIM bits, reservoir) or ignore events flagged as seen? Also, with K2 (round-robin) a duplicate lands in a different partition from the original; a per-consumer Bloom filter would then miss it. Is that expected to show up as false negatives?
- [ ] Q13. "Accepted input event": what does Stage 1 reject? The producer already removes rows with missing zones/bad timestamps (S2.1) and duplicates are not dropped.

Schema and data
- [x] Q14. Resolved 2026-10-14 by your step 9 request: `taxi.raw` carries an extra field `dropoff_time` so Stage 1 can compute `trip_duration_min`. The spec's example has no such field; mention it in the README. Original question: The `taxi.raw` example has no `dropoff_datetime`, yet Stage 1 computes `trip_duration_min` from it. Can we add a field to `taxi.raw`, or must the duration/slow bit come some other way?
- [ ] Q15. "Read in timestamp order" vs delaying 2% of events by 1-20 s: is the delay applied to wall-clock emission only (event_time unchanged)? Config says `max_delay_seconds: 20` while the text says 1-20 s; assume the minimum is 1?
- [ ] Q16. The example `event_id` is `2026-01-row-...` but `event_time` is in 2025. Is the id just a label format?
- [ ] Q17. Which dataset or segment, how large, and does it span enough event-time hours to give several 60-minute windows at the chosen replay rate? At 1000 events/s, one hour of event time is not one hour of wall-clock time unless the replay is time-scaled. Update 2026-10-14: the real file is January 2026, 3,724,889 trips (about 5,000 events per hour on average; 2,767-9,153 in the 8 test windows); at 1,000 events/s the whole month would take about 1 h, so choose `num_events` or a time slice.

Algorithms
- [ ] Q18. Reservoir sampling and "exact streaming mean": cumulative over the whole stream, or per window? The three k values: run as three reservoirs at once or in separate runs?
- [ ] Q19. "Approximately the same storage budget" for event vs entity sampling is not defined: what unit (items, bytes) and what budget? And what sampling fraction for the hash sample? Update 2026-10-14: I used stored events per window as a share of the previous window's events (5 / 10 / 25%); please confirm.
- [ ] Q20. DGIM "most recent 10,000 cleaned events": with 4 partitions and 4 parallel consumers there is no single global order. Is DGIM per partition, per consumer, or does Stage 2 run as one ordered consumer for this part? Same for a global HLL and global reservoir across parallel consumers: are partial sketches merged?
- [ ] Q21. Candidate precision, "true pairs" and recall: the output's `lsh.true_pairs` is 38 with 142 candidates. Does `true_pairs` mean all true similar pairs (ground truth) or true pairs found among candidates?
- [ ] Q22. LSH windows and late events: is the destination set built from event-time windows closed by watermark, and are late events included?

Experiments
- [ ] Q23. In P1-P4, "parallel consumers / processing slots" applies to which stages (Stage 1 only, Stage 1 and 2, also Stage 3)?
- [ ] Q24. Which producer rate applies in P1-P4 and K1/K2 ("approximately the same")? The default is 1000/s; is that the intended rate, or should the rate be chosen at "medium"?
- [ ] Q25. The three rate runs are "low/medium/high" with no numbers. Is it enough to pick them by trial on our machine and record them?
- [ ] Q26. Restart test: should Stage 2 state be restored from a checkpoint or may it restart empty? The spec asks us to report what happens, not to make it exactly-once. Is "report what happens" enough?
- [ ] Q27. Engine rules: S1 says "recommended" engines, S13 says one of them is mandatory "or approved equivalent". Who approves an equivalent (e.g. plain Kafka consumers in Python), and how?
- [x] Q28. Kafka runtime: resolved 2026-10-14. Native brew Kafka 4.3.1 in KRaft mode, no Docker (see Decisions). The README says so.
- [ ] Q29. Which JDK (17 or 26, both installed via brew but not on PATH) and which engine? Some engines may not support Java 26 or Python 3.14 yet (not verified); that may push us to JDK 17 and a Python venv. Update 2026-10-14: JDK 17 is supported by Spark, Flink and Kafka Streams, so it is a safe pin; engine still open.
- [x] Q30. Resolved 2026-10-14: PySpark Structured Streaming (your step 12 request). Original question: Engine and language: which of Kafka Streams (Java), Spark (PySpark), PyFlink, or plain Python? Does the team prefer Java or Python? This replaces the earlier TBD for Processing engine and Language.
- [ ] Q31. If PyFlink: install a separate Python 3.12 (or 3.11) next to the system 3.14? PyFlink has no wheels for 3.13/3.14.
- [ ] Q32. If Spark: is a first run that needs internet (Kafka connector JAR) acceptable for the TA, or should the JAR be bundled/pre-fetched? Update 2026-10-14: measured about 45 s for the first run and about 240 MB in `~/.ivy2` and `~/.ivy2.5.2` (outside the project).
- [ ] Q33. End of stream: an event-time window closes only when later events advance the watermark, so the last window may never close (Stage 2 reports and Stage 3 LSH). Should the producer send an end-of-stream marker or flush, or is it acceptable that the final window stays open?
- [ ] Q34. Stage 2 reports periodically but Stage 3 emits only when a window closes. Should the final consumer write one line per window that merges both, or separate lines per topic? The example shows `lsh` inside the same object as the other fields.
- [ ] Q35. Lag and partition skew need Kafka admin metadata. Should a small monitor process (not in the spec's architecture) read it and publish through Stage 2 or the metrics topic, or may the final consumer query Kafka directly? Related to Q3.
- [ ] Q36. `scripts/topics.py` deletes every consumer group on the broker. Fine on the project-local broker; should it instead delete only our groups (needs the group ids to be fixed first)?
- [ ] Q37. `event_id` numbering: 0-based or 1-based, and is the month prefix the row's pickup month (current) or the file's month? Stray rows from other months get their own prefix today.
- [ ] Q38. Cleaning is done in `load_trips` (producer side), which also drops dropoff-before-pickup. Stage 1 must still "validate fields" and has "accepted" events (Q13): which checks belong in each? Also missing `passenger_count`/`payment_type` arrive as NaN; send them as JSON `null`?
- [ ] Q39. Stage 1 counts rejected events by reason and drops them with no trace (no dead-letter topic, since topic names are fixed by the spec). Is a count enough, or should rejects be visible somewhere (a log file, extra fields in stats)?
- [ ] Q40. Validation ranges are not in the spec: I used distance in [0, 100] miles and duration in (0, 300] minutes (the 300 is from your step 12), and a null fare is `missing_fare`. Are these acceptable, and should they be config keys?
- [ ] Q41. 5.3 in Stage 2: which budget do we report (5, 10 or 25%), and what is used for the first window, which has no previous window to calibrate from (fall back to the producer rate times window length, or keep all events until the first window closes)?

## Risks

- Single machine: producer, Kafka, all stages and the experiments compete for CPU and RAM, which blurs the P1-P4 comparisons.
- Six processing slots (P4) may be hard to set up in the chosen engine.
- Each experiment needs a clean topic reset; a leftover offset or lag corrupts results.
- Exact baselines (exact sets, all-pairs Jaccard) cost memory and time, and the baseline run must not distort throughput numbers.
- DGIM is the largest single algorithm (4 marks) and must be hand-written.
- Event-time and restart behaviour are easy to get subtly wrong and hard to test.
- Bloom FP example may not occur at the default size, so a separate small experiment is required.
- Demo (4 marks) tests understanding of LLM-written code; we must be able to make a small change live.
- Parallel consumers have no single global order, which affects DGIM, global HLL/reservoir merging and the per-consumer Bloom filter (see Q12, Q20).
- Ground truth for Bloom and the exact baselines depends on how delayed events and duplicates interact (Q10, Q11).
- Vague metric definitions (lag, producer_eps, latency) could make our numbers differ from what the TA expects; ask or state our definition in the README.
- Nothing is installed yet for the engine (Flink/Spark), the Python Kafka client, or Maven/Gradle if Kafka Streams is chosen.
- Python 3.14.6 and JDK 26 are very new; engine and client wheels/support may lag (unverified, check before committing).
- 16 GB RAM and 10 cores shared by Kafka, up to 6 consumers, the producer and the exact baselines may limit P4 and the high-rate run.
- Docker Desktop's VM takes part of the 16 GB if we use it for Kafka.
- TA may not have Kafka installed (native setup). Fix: `run_all.sh` first checks that Kafka is available (`kafka-topics` or `kafka-server-start` on PATH) and, if not, stops and prints the exact install commands (for example `brew install kafka`) instead of failing later.
- Java version mismatch (brew wrapper defaults to JDK 26; Kafka and the engine may need another version; unverified). Fix: `run_all.sh` checks the Java version, sets `JAVA_HOME` explicitly for Kafka and the engine, and exits with a clear message and the install command if the needed JDK is missing. Exact version depends on Q29.
- Old data left in Kafka `log.dirs` from earlier runs contaminates offsets, lag and counts (and the shared brew dir is `/opt/homebrew/var/lib/kraft-combined-logs`). Fix: use a project-local `log.dirs`, and have `run_all.sh` stop any running broker, wipe that directory, re-format KRaft storage, and recreate the topics at the start of every run (needed anyway for P1-P4 and rate runs).
- PyFlink has no wheels for Python 3.13/3.14 (checked on PyPI), so it cannot use the system Python 3.14; it needs another Python install.
- Spark and PyFlink need a Kafka connector JAR on top of the engine; a missing or mismatched JAR (or no internet at first run) breaks `run_all.sh`.
- Kafka Streams sketches kept in plain objects are lost on restart unless stored in a state store; the restart test must report that honestly.
- Spark and Flink sinks are at-least-once by default, so duplicates can appear after a restart and must be explained or deduplicated.
- Flink idle source subtasks (parallelism above partitions, as in P4) can stall watermarks unless idleness is configured.
- Spark `foreachBatch` runs Python on the driver, which may cap throughput and blur the parallel-slot comparison.
- The last event-time window may never close at end of data, so Stage 2/3 results for it would be missing (Q33).
- Stage 3 only works at window close, so a burst of MinHash plus all-pairs work can inflate latency percentiles in that moment.
- With key = none (K2), duplicates of one event can land on different Stage 1 workers, so per-worker Bloom filters miss them (see Q12).
- A restart or replay can append duplicate lines to `results.jsonl`; dedupe by run id and window/report id, or the experiment table may double count.
- Exact baselines run in the same processes as the sketches, so they may distort the throughput being measured.
- No real dataset yet: `check_prereqs.sh` fails on it, and `load_trips` was tested only on synthetic data, so real column names, dtypes or oddities (for example huge stray dates, passenger_count of 0) are unchecked.
- The broker has `auto.create.topics.enable` at its default (on). A running consumer or producer can re-create a deleted topic with 1 partition during `topics.py`; stop all stages first. Setting it to false in `server.properties` would remove the risk (not done; your call).
- `topics.py` deletes all consumer groups; harmful if `bootstrap_servers` ever points at a shared broker (Q36).
- `tests/smoke_kafka.py` leaves 5 messages in `taxi.raw`; always run `topics.py` before a real run (`run_all.sh` must do this).
- `requirements.txt` has lower bounds only, so a TA's install may pull different versions. Tested versions: confluent-kafka 2.16.0, pyyaml 6.0.3, pandas 3.0.6, pyarrow 26.0.0. Consider pinning.
- Python versions: `check_prereqs.sh` allows 3.10+, but pandas 3.x needs 3.11+ (pandas 2.x would be used on 3.10, untested).
- `check_prereqs.sh` reads `config.yaml` directly, so `--set` overrides are not seen by it.
- `load_trips` reads the whole file into memory; fine for one month of taxi data, heavy for many months.
- Stage 1 runs Bloom and JSON assembly on the Spark driver in Python. Measured 1,000-2,600 events/s per batch on this machine (about 0.3-0.7 s of fixed cost per batch), which may cap the medium and high rate runs; `local[N]` only helps reading and validation. Speed-up with N above 1 and P1-P4 behaviour are untested.
- The Spark checkpoint holds Kafka offsets: delete `checkpoint_dir` every time topics are recreated, or the job fails or skips data. `run_all.sh` must do this. A fresh run with no `checkpoint_dir/stage1` ignores old Bloom snapshots.
- Stage 1 output is at-least-once: a batch replayed after a crash writes its events twice. The Bloom snapshot only protects the filter state. A crash in the middle of a batch is untested.
- Sorting a batch by (offset, partition) matches send order only when load is balanced, so the Bloom result and the `eval_bloom.py` ground truth can differ under `key_mode=none` (Q10).
- The producer's actual rate differs from the requested rate by a few percent (duplicates add, delayed events still in the heap subtract); state the definition in the README.
- No kept experiment results exist yet: all Bloom, producer and Stage 1 numbers so far come from scratch runs on a synthetic 3,000-trip file, not the real January data in Kafka.
- 5.3 on real data: entity sampling at a 10% budget keeps only about 20-25 zones, so a single window's estimate is noisy (spread about 12 points); the conclusion rests on 100 hash seeds over 8 windows I picked.
- A FutureWarning from PySpark about the pandas version appears at start-up (pandas 3.0.6 installed); not investigated.
