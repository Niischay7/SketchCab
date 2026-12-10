# Real-Time Taxi Stream Analytics with Kafka, Spark & Streaming Algorithms

A multi-stage **real-time streaming pipeline** that replays NYC Yellow Taxi trips (Jan 2026) through **Apache Kafka** and processes them with **PySpark Structured Streaming**. The stages use classic streaming and sketching algorithms: **Bloom filter**, **reservoir sampling**, **HyperLogLog**, **DGIM** and **MinHash-LSH**. Every hop after the producer is a Kafka topic, and the pipeline survives a `kill -9` restart without losing or double-counting events.

> Course project: Big Data Analytics (BDA), Assignment 2. A second, independent implementation of the same assignment is in [kafka-spark-streaming-taxi-pipeline](https://github.com/Niischay7/kafka-spark-streaming-taxi-pipeline).

![Architecture](architecture.png)

```
producer → taxi.raw → Stage 1 (clean + Bloom dedup flag) → taxi.clean ─┬→ Stage 2 (reservoir, HLL, DGIM) → taxi.metrics ─┐
                                                                         └→ Stage 3 (MinHash-LSH)          → taxi.lsh     ─┴→ final consumer → results.jsonl
```

## What each stage does

| Stage | Algorithms | Purpose |
|---|---|---|
| **1. Clean** | Validation + **Bloom filter** (m = 1.9M bits, k = 7) | Rejects invalid trips and flags likely duplicate trip IDs (never drops them) |
| **2. Analytics** | **Reservoir sampling** (k = 100 / 1K / 10K), **HyperLogLog** (p = 12), **DGIM** (r = 2) | Approximate mean fare, distinct routes and recent slow-trip counts over 60-min event-time windows with a watermark |
| **3. Similarity** | **MinHash** (100 hashes) + **LSH** banding (20×5 and 25×4) | Finds pickup zones with similar drop-off sets without comparing every pair |

Algorithm state is snapshotted after every micro-batch, and Spark checkpoints the Kafka offsets, so a crashed stage resumes exactly where it stopped.

## Results (300,000 events per run)

| Algorithm | Accuracy |
|---|---|
| Bloom filter | measured FP rate 1.03 % (target 1 %), **0 false negatives** |
| Reservoir sample (k = 10,000) mean fare | 0.4–0.8 % error |
| HyperLogLog distinct routes | ~0.9 % error |
| DGIM (r = 2) last-k counts | 9–20 % error (bound for r = 2 is 50 %) |
| LSH recall of truly similar pairs | 0.72 (20×5) · 0.93 (25×4) |

### Throughput, latency and lag vs producer rate
![Rate vs lag and latency](results/plots/rate_lag_latency.png)

At 1,500 events/s the pipeline keeps up (p95 latency 2.2 s). At 10,000 events/s the lag reaches about 70K and p95 latency 12 s. The bottleneck is Stage 1, because the Bloom filter runs serially on the Spark driver.

### Partitions and consumers
![Partitions vs throughput](results/plots/p_runs_throughput_p95.png)

Six consumers on four partitions are **slower** than four. Each partition is read by only one consumer, so the extra two sit idle and add scheduling overhead.

### Partition key skew
![Key skew](results/plots/key_skew.png)

Keying by pickup zone puts 28.2 % of messages in the busiest partition (round-robin gives 25 %), but it keeps each zone's events in order.

### Crash recovery
![Restart lag timeline](results/plots/restart_lag_timeline.png)

Stage 2 was killed with `kill -9` for 11 s while the producer kept running. Lag rose to 35,751 events and drained in 51 s. The event count stayed exact: sent − rejected − late = processed (101,982 − 2,331 − 148 = 99,503).

## Running it

```bash
brew install kafka openjdk@17
./run_all.sh --set data_path=/path/to/yellow_tripdata_2026-01.parquet   # venv + Kafka + default experiment
scripts/run_experiments.sh && .venv/bin/python scripts/make_plots.py    # full experiment suite
```

Every parameter is in `config.yaml` and can be overridden with `--set key=value`. Unit tests for each algorithm are in `tests/`. Per-experiment details, the late-event example and known limitations are in [DETAILS.md](DETAILS.md).

**Tech:** Apache Kafka 4 (KRaft) · PySpark 4 Structured Streaming · confluent-kafka · mmh3 · Python
