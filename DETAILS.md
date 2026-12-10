# BDA Assignment 2: real-time taxi stream analytics (Kafka + streaming algorithms + LSH)

Pipeline: `producer -> taxi.raw -> Stage 1 (clean + Bloom) -> taxi.clean -> Stage 2 (reservoir, HyperLogLog, DGIM) -> taxi.metrics`
and `taxi.clean -> Stage 3 (MinHash-LSH) -> taxi.lsh`; the final consumer reads both output topics and writes
`results/results.jsonl`. After the producer, every hop is a Kafka topic (no file bypass). See `architecture.png`.

## Technology and why
- **Kafka 4.3.1, native (Homebrew), single-node KRaft.** Docker was not used; Kafka runs natively. Less memory and no VM
  or network layer on a 16 GB laptop, so lag and latency numbers are not distorted.
- **PySpark 4.2 Structured Streaming** (`foreachBatch`) for Stages 1-3: reads Kafka, scales with partitions (`local[consumers]`),
  keeps offsets in its own checkpoint. Algorithm state (Bloom, reservoirs, HLL, DGIM, MinHash) lives in plain Python objects
  that are pickled every batch, which is what makes the restart test work.
- **Python 3.14, confluent-kafka** for the producer and final consumer, `mmh3` for the Bloom/HLL hashes.

## Machine
Apple M5 (10 cores), 16 GB RAM, macOS 26.5.1, JDK 17, no Docker / WSL / cloud. Swap was 3-4 GB in use during all runs, so the
absolute numbers are for this machine only.

## Commands
Prerequisites: `brew install kafka openjdk@17`, Python 3.10+, internet on the first run (pip packages, Spark Kafka jars), and the
January 2026 yellow-taxi parquet (`--set data_path=/path/file.parquet`, or place it at `data/taxi.parquet`).

One command (creates `.venv`, installs requirements, starts Kafka, runs the default experiment, writes the summary):

    ./run_all.sh --set data_path=/path/to/yellow_tripdata_2026-01.parquet

The same, step by step (set `DATA` to the real parquet path first; run each stage in its own terminal or add `&`; the lines are free of
inline comments so they can be pasted into zsh):

    export DATA=/path/to/yellow_tripdata_2026-01.parquet
    python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
    scripts/check_prereqs.sh
    scripts/kafka_start.sh
    .venv/bin/python scripts/topics.py --set partitions=4
    .venv/bin/python stage1_clean_bloom/stage1.py --set data_path=$DATA &
    .venv/bin/python stage2_stream_analytics/stage2.py --set data_path=$DATA &
    .venv/bin/python stage3_lsh/stage3.py --set data_path=$DATA &
    .venv/bin/python final_consumer/final_consumer.py --set data_path=$DATA &
    .venv/bin/python producer/producer.py --set data_path=$DATA
    scripts/kafka_stop.sh

Steps: `check_prereqs.sh` prints the fix command for anything missing; Kafka data lives in `./.kafka-data`; `topics.py` creates taxi.raw and
taxi.clean (4 partitions) and taxi.metrics and taxi.lsh (1); the producer replays the data at `producer_rate`. Stop the background stages
with Ctrl-C or `pkill -f "stage[123].py|final_consumer.py"` before stopping Kafka. For a single named run, prefer `run_all.sh` or
`scripts/run_experiment.py`, which start, wait for and stop everything.

`scripts/run_experiment.py` does all of the above for one named run (`--run_id --partitions --consumers --key_mode --rate --events
--set key=value`). Every parameter is in `config.yaml` and can be overridden with `--set key=value`.
All experiments: `scripts/run_experiments.sh` (10 runs, ~20 min with 300,000 events each), then `scripts/summarise.py`,
`scripts/make_plots.py`, `scripts/restart_test.sh`, `scripts/find_late_event.py`. Tests: `PYTHONPATH=. .venv/bin/python tests/test_dgim.py` (same for the other test files).

Changing the rate, consumers, partitions or key for a quick run (each run recreates the topics, so earlier runs do not contaminate it;
`--events 30000` keeps a run to 1-2 minutes; add `--overwrite` when reusing a `--run_id`):

    ./run_all.sh --run_id demo-rate --rate 2000 --events 30000 --overwrite --set data_path=/path/to/yellow_tripdata_2026-01.parquet
    ./run_all.sh --run_id demo-c6 --partitions 4 --consumers 6 --events 30000 --overwrite --set data_path=...
    ./run_all.sh --run_id demo-k2 --key_mode none --events 30000 --overwrite --set data_path=...

The throughput, lag, p50/p95 and skew of the run are printed at the end and added to `results/experiment_summary.csv`. (With only 30,000 events
no hour window closes, so the accuracy columns of that run stay blank; add `--events 100000` when those are needed.)

Changing the DGIM k, the DGIM window, the HyperLogLog precision or the reservoir sizes (quote the list so zsh does not expand the brackets):

    ./run_all.sh --run_id demo-k100 --rate 3000 --events 100000 --overwrite --set data_path=... --set 'dgim_query_ks=[100]'
    ./run_all.sh --run_id demo-dgim --rate 3000 --events 100000 --overwrite --set data_path=... --set 'dgim_query_ks=[500,2000,5000]' --set dgim_max_window=5000
    ./run_all.sh --run_id demo-hll --rate 3000 --events 100000 --overwrite --set data_path=... --set hll_precision=8
    ./run_all.sh --run_id demo-res --rate 3000 --events 100000 --overwrite --set data_path=... --set 'reservoir_sizes=[50,500,5000]'

With 30,000 events no one-hour window has closed yet (the 6 h allowed lateness keeps the first windows open), so `results.jsonl` gets no lines and the
quality columns stay blank; use 100,000 events (about 14 windows, 1 to 2 minutes at 3,000 events/s) when DGIM, HLL or sampling results are needed. The periodic
reports on `taxi.metrics` still carry the `dgim` numbers of the open windows. Every `dgim_query_ks` value must be at most `dgim_max_window`. HyperLogLog has a precision p (2^p registers), not a k. The `dgim` field of each
line of `results/results.jsonl` shows k, the exact count of slow trips among the last k events, the DGIM estimate and the error in percent.
The exact count is a plain count over the last k bits; the estimate comes only from the buckets, adding their sizes and counting half of the
oldest bucket, because that bucket may reach back beyond the last k bits. That half bucket is the only source of error.

## Experiments (300,000 events, 4 partitions unless stated; `results/experiment_summary.csv`, charts in `results/plots/`)
**P1-P4 (partitions / consumers, 6,000 events/s).** P1 (1 partition, 1 consumer), P2 (4 / 1), P3 (4 / 4), P4 (4 / 6). Stage 2 throughput was
3,661 / 3,438 / 3,547 / 3,510 events/s and p95 latency 2.5 / 2.5 / 2.8 / 4.6 s. The differences between P1-P3 are within the noise
between identical runs (P3 vs its repeat P3R: 3,547 vs 3,529 events/s, p95 2.8 vs 3.1 s), so on this machine more consumers did not
raise throughput: Stage 1 (about 3,800 events/s) is the bottleneck, because the Bloom filter runs on the Spark driver and each batch is
written by one task to keep duplicates behind their originals. P4 (6 consumers on 4 partitions) was not faster, it was slower (p95 4.6 s):
a partition is read by only one consumer, so two of the six idle and only add scheduling and memory cost. This is the answer to
"why do 6 consumers not beat 4".

**K1 / K2 (key strategy).** K1 keys by pickup zone: busiest partition holds 28.2% of the messages (perfect balance 25%); K2 (no key, round
robin) holds exactly 25.0%. K2 had slightly lower lag (14,096 vs 18,248 events) and p95 (2.8 vs 3.3 s), but the key keeps one zone's events in
order within one partition, which the round-robin run does not.

**Low / medium / high rate (1,500 / 6,000 / 10,000 events/s).** Peak lag on taxi.clean 3,862 / 21,742 / 69,765 events, p50 latency
1.7 / 2.8 / 11.5 s, p95 2.2 / 3.3 / 12.2 s. At 1,500 events/s the pipeline keeps up (Stage 2 1,279/s); at 6,000 it processes about 3,600/s
and the backlog drains only after the producer stops; at 10,000 it falls clearly behind (4,542/s) and latency grows with the backlog.
The knee of this machine with 4 consumers is therefore between about 1,500 and 4,000 events/s (earlier 100,000-event checks stayed
at about a second of lag up to 4,000/s).

**Event time and late events.** Windows are 60 minutes of event time; the watermark is the largest event time seen minus
`allowed_lateness_seconds` (21,600). A window closes when the watermark passes its end; later events for it are dropped and counted
(`late_dropped`, log in `stage2_late_events.jsonl`). The producer replays a month of data about 6,000x faster than real time, so a 20 s real
delay is many hours of event time, and at 6,000 events/s about 4,400 of 300,000 events are dropped (805 at 1,500/s). Example from run
MEDIUM (`scripts/find_late_event.py`): event `2026-01-row-02672163`, pickup 2026-01-01 15:57, held back 20 s by the producer, arrived when
the watermark was 2026-01-02 13:42, 21.7 h after its window (15:00-16:00) ended: **dropped**, the published result of a closed window is final.

**Restart (`scripts/restart_test.sh`, 1,500 events/s).** `kill -9` on Stage 2 for 11 s while the producer kept running; lag grew to 35,751 events.
Stage 2 restarted with the same checkpoint and state file, restored `stage2_state.pkl` (batch 32, 53,130 events), no offset moved
backwards, and the lag was 0 after 51 s. Count check `sent - rejected - late_dropped = processed` held exactly (101,982 - 2,331 - 148 = 99,503).
No window was written twice (`report_id` de-duplication). Lag plot: `results/plots/restart_lag_timeline.png`.

**Bloom filter.** Sized for 200,000 ids at 1% false positives (m = 1,917,012 bits, k = 7): the unit test measured 1.03% on 200,000 new ids,
and the filter never has false negatives (BLOOMFP run: 0). Forced false-positive run BLOOMFP (filter sized for 20,000 ids, 100,000 events):
32.7% of new events were flagged "seen before" (theory 23% over the run), still 0 false negatives. A Bloom hit only marks the event, never drops it.

**Sampling, HLL, DGIM (exact vs approximate, per window, in `results.jsonl`).** Reservoir sampling of the fare mean: error 0.4-0.8% with the
largest sample (k = 10,000). Entity sampling gives a much better "diverse-zone fraction" than event sampling (test_sampling.py: bias +0.8 vs
-13 points at a 10% budget). HyperLogLog (p = 12) of distinct routes: about 0.9% error. DGIM (r = 2, last k = 1,000 / 5,000 / 10,000 events):
average error about 14% / 13-20% / 9-10%; the bound for r = 2 is up to 50%, the structure holds at most 21 buckets for a 10,000 window.

**LSH (Stage 3).** MinHash with 100 hashes, banding 20x5 and 25x4, candidates verified with exact Jaccard. Pooled recall of truly similar
pairs (Jaccard above threshold) was about 0.72 for 20x5 and 0.93 for 25x4, at the cost of more candidates for 25x4; both compare far fewer pairs than all-pairs.
Candidate pairs and exact Jaccard per window are in the `lsh` fields of `results.jsonl`.

## Known limitations
- Windows the watermark has not passed by the end of the stream are never reported (about a third of the windows of a 100,000-event run).
- Stage 1 is the throughput bottleneck on this machine, so the partition/consumer experiments show little speed-up; rates were chosen for
  this Mac only and the memory was under swap pressure. Single runs; the P3/P3R pair shows the noise (up to ~15%).
- Because of the replay speed-up, `allowed_lateness_seconds` is 6 hours of event time and many delayed/duplicate events count as late at high rates.
- DGIM error is large for r = 2 (by design); a larger `r` is more accurate and uses more buckets.
- The dataset is not included; supply it with `--set data_path=`. First run needs internet for the Spark Kafka jars.
- `scripts/find_max_rate.py` is only a rough lower bound for the knee.
