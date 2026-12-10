#!/usr/bin/env python3
"""Run one complete experiment: Kafka -> topics -> stage1/2/3 + final consumer -> producer -> wait -> stop -> summary.

    python3 scripts/run_experiment.py --run_id P3-medium --partitions 4 --consumers 4 --key_mode pickup_zone \
        --rate 1000 --events 60000 [--set allowed_lateness_seconds=7200 ...] [--overwrite] [--keep-kafka] [--timeout 300]

--partitions, --consumers, --key_mode, --rate, --events map to the config keys partitions, consumers, key_mode,
producer_rate, num_events; every --set key=value is passed to every process, after those (so it wins). The checkpoint of a
run is <checkpoint_dir>/<run_id>. Everything the run writes is under <results_dir>/<run_id>/ (logs, .pid files, the
stages' stats, producer_stats.json, bloom_eval.json, run_summary.json) plus the shared <results_dir>/results.jsonl.

Steps: 1 check_prereqs.sh  2 start Kafka if it is not answering  3 recreate the topics  4 wipe this run's checkpoint
5 start stage1, stage2, stage3 and the final consumer in the background and wait until each is ready  6 run the producer
7 wait until nothing is left to read (taxi.raw and taxi.clean lag 0 for every stage, stable for a few seconds) and every
window that Stage 2 or Stage 3 reported has its line in results.jsonl  8 run scripts/eval_bloom.py  9 stop everything
(SIGINT to each process group, then SIGTERM, then SIGKILL) and Kafka if this script started it  10 print the summary.
Ctrl-C (or SIGTERM) at any point stops everything this script started before it exits.
--allow-restart NAME (used by scripts/restart_test.sh) lets that process be killed and replaced from outside: its exit is not
an error, and at the end whatever process the PID file <run_dir>/NAME.pid then names is stopped too. Every process's exact
command line is saved as <run_dir>/NAME.cmd, so a replacement can be started with the same arguments.

A run_id that already has a results directory or lines in results.jsonl is refused unless --overwrite is given (which
deletes that directory, the run's checkpoint and its lines in results.jsonl).
Windows that the watermark has not passed by the end of the stream are never reported (Q33); the summary says how many.
"""
import argparse
import json
import os
import shlex
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from confluent_kafka import Consumer, KafkaException, TopicPartition, OFFSET_BEGINNING  # noqa: E402
from confluent_kafka.admin import AdminClient  # noqa: E402

from common.config import ConfigError, load_config  # noqa: E402

READY_TIMEOUT_S = 300          # the very first Spark start downloads the Kafka jars
STABLE_S = 6                   # nothing may change for this long before the run counts as finished
POLL_S = 2


def under_root(p):
    p = Path(p)
    return p if p.is_absolute() else ROOT / p


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None


def tail(path, n=12):
    try:
        return "\n".join(Path(path).read_text(errors="replace").splitlines()[-n:])
    except OSError:
        return "(no log)"


class Runner:
    def __init__(self, args, set_args, cfg):
        self.args, self.set_args, self.cfg = args, set_args, cfg
        self.run_id = cfg.run_id
        self.run_dir = under_root(cfg.results_dir) / cfg.run_id
        self.ckpt_dir = under_root(cfg.checkpoint_dir)
        self.results_jsonl = under_root(cfg.results_dir) / "results.jsonl"
        self.procs = {}                       # name -> Popen, in start order
        self.started_kafka = False
        self.t_start = time.time()
        self.env = dict(os.environ, PYTHONUNBUFFERED="1", PYTHON=sys.executable,
                        BOOTSTRAP_SERVERS=cfg.bootstrap_servers, DATA_PATH=str(under_root(cfg.data_path)))

    # ---------------------------------------------------------------- helpers
    def say(self, msg):
        print(f"[{time.time() - self.t_start:6.1f}s] {msg}", flush=True)

    def py(self, script, *extra):
        return [sys.executable, str(ROOT / script), *self.set_args, *extra]

    def broker_up(self):
        try:
            AdminClient({"bootstrap.servers": self.cfg.bootstrap_servers, "log_level": 0,
                         "broker.address.family": "v4"}).list_topics(timeout=3)
            return True
        except KafkaException:
            return False

    def start(self, name, cmd):
        log = open(self.run_dir / f"{name}.log", "wb")
        p = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, cwd=ROOT, env=self.env,
                             start_new_session=True)           # own process group: we stop it (and Spark's JVM) ourselves
        (self.run_dir / f"{name}.pid").write_text(f"{p.pid}\n")
        (self.run_dir / f"{name}.cmd").write_text(" ".join(shlex.quote(c) for c in cmd) + "\n")
        self.procs[name] = p
        return p

    def check_alive(self):
        for name, p in self.procs.items():
            if p.poll() is not None and name != "producer" and name not in self.args.allow_restart:
                raise RuntimeError(f"{name} exited with code {p.returncode}:\n{tail(self.run_dir / (name + '.log'))}")

    def wait_for_log(self, name, marker, timeout):
        log, deadline = self.run_dir / f"{name}.log", time.time() + timeout
        while time.time() < deadline:
            if marker in log.read_text(errors="replace") if log.exists() else False:
                return
            self.check_alive()
            time.sleep(1)
        raise RuntimeError(f"{name} was not ready after {timeout}s (waiting for '{marker}'):\n{tail(log)}")

    # ---------------------------------------------------------------- steps
    def prepare(self):
        prev_lines = []
        if self.results_jsonl.exists():
            for line in open(self.results_jsonl):
                try:
                    if json.loads(line).get("run_id") == self.run_id:
                        prev_lines.append(line)
                except ValueError:
                    pass
        exists = (self.run_dir.exists() and any(self.run_dir.iterdir())) or prev_lines or self.ckpt_dir.exists()
        if exists and not self.args.overwrite:
            sys.exit(f"ERROR: run_id '{self.run_id}' already has results ({self.run_dir}, {len(prev_lines)} lines in "
                     f"results.jsonl) or a checkpoint ({self.ckpt_dir}). Use a new --run_id or pass --overwrite")
        if self.args.overwrite:
            shutil.rmtree(self.run_dir, ignore_errors=True)
            shutil.rmtree(self.ckpt_dir, ignore_errors=True)
            if prev_lines:
                keep = [l for l in open(self.results_jsonl) if l not in prev_lines]
                self.results_jsonl.write_text("".join(keep))
                self.say(f"--overwrite: removed {len(prev_lines)} old lines of run {self.run_id} from results.jsonl")
        self.run_dir.mkdir(parents=True, exist_ok=True)

    def prereqs(self):
        self.say("1/9 check_prereqs.sh")
        r = subprocess.run([str(ROOT / "scripts/check_prereqs.sh")], cwd=ROOT, env=self.env, capture_output=True, text=True)
        (self.run_dir / "check_prereqs.log").write_text(r.stdout + r.stderr)
        if r.returncode != 0:
            sys.exit("ERROR: prerequisites missing:\n" + r.stdout)

    def kafka(self):
        if self.broker_up():
            self.say("2/9 Kafka already answering, leaving it as it is")
            return
        self.say("2/9 starting Kafka (scripts/kafka_start.sh)")
        r = subprocess.run([str(ROOT / "scripts/kafka_start.sh")], cwd=ROOT, env=self.env, capture_output=True, text=True)
        (self.run_dir / "kafka_start.log").write_text(r.stdout + r.stderr)
        if r.returncode != 0:
            sys.exit("ERROR: Kafka did not start:\n" + r.stdout + r.stderr)
        self.started_kafka = True

    def topics(self):
        self.say(f"3/9 recreating topics ({self.cfg.partitions} partitions for raw and clean)")
        r = subprocess.run([sys.executable, str(ROOT / "scripts/topics.py"), *self.set_args], cwd=ROOT, env=self.env,
                           capture_output=True, text=True)
        (self.run_dir / "topics.log").write_text(r.stdout + r.stderr)
        if r.returncode != 0:
            sys.exit("ERROR: topics.py failed:\n" + r.stdout + r.stderr)

    def start_stages(self):
        self.say(f"4/9 checkpoint wiped ({self.ckpt_dir}); 5/9 starting stage1, stage2, stage3, final consumer")
        shutil.rmtree(self.ckpt_dir, ignore_errors=True)
        self.start("stage1", self.py("stage1_clean_bloom/stage1.py"))
        self.start("stage2", self.py("stage2_stream_analytics/stage2.py"))
        self.start("stage3", self.py("stage3_lsh/stage3.py"))
        self.start("final_consumer", self.py("final_consumer/final_consumer.py"))
        for name, marker in (("stage1", "stage1 running"), ("stage2", "stage2 running"), ("stage3", "stage3 running"),
                             ("final_consumer", "final consumer:")):
            self.wait_for_log(name, marker, READY_TIMEOUT_S)
            self.say(f"   {name} is ready (pid {self.procs[name].pid})")
        time.sleep(2)
        self.check_alive()

    def producer(self):
        self.say(f"6/9 producer: {self.cfg.num_events or 'all'} events at {self.cfg.producer_rate}/s, key_mode {self.cfg.key_mode}")
        p = self.start("producer", self.py("producer/producer.py"))
        last = time.time()
        while p.poll() is None:
            self.check_alive()
            if time.time() - last > 15:
                last = time.time()
                s = read_json(self.run_dir / "producer_stats.json") or {}
                self.say(f"   producing: {s.get('total_sent', 0)} messages sent so far at {s.get('actual_rate')}/s")
            time.sleep(0.5)
        if p.returncode != 0:
            raise RuntimeError(f"producer failed with code {p.returncode}:\n{tail(self.run_dir / 'producer.log')}")
        s = read_json(self.run_dir / "producer_stats.json") or {}
        self.say(f"   producer done: {s.get('total_sent')} messages at {s.get('actual_rate')}/s "
                 f"({s.get('duplicates_sent')} duplicates, {s.get('delayed_sent')} delayed)")

    def watcher(self):
        """A consumer over taxi.metrics and taxi.lsh that also reads topic sizes for the lag check."""
        c = Consumer({"bootstrap.servers": self.cfg.bootstrap_servers, "group.id": "run-experiment-watcher",
                      "enable.auto.commit": False, "log_level": 0, "broker.address.family": "v4"})
        md = c.list_topics(timeout=10).topics
        c.assign([TopicPartition(t, p, OFFSET_BEGINNING) for t in (self.cfg.topics.metrics, self.cfg.topics.lsh)
                  for p in md[t].partitions])
        return c, {t: sorted(md[t].partitions) for t in (self.cfg.topics.raw, self.cfg.topics.clean)}

    def topic_messages(self, c, parts, topic):
        return sum(h - l for l, h in (c.get_watermark_offsets(TopicPartition(topic, p), timeout=5) for p in parts[topic]))

    def written_windows(self):
        out = set()
        if self.results_jsonl.exists():
            for line in open(self.results_jsonl):
                try:
                    d = json.loads(line)
                except ValueError:
                    continue
                if d.get("run_id") == self.run_id:
                    out.add(d["window_start"])
        return out

    def wait_until_done(self):
        self.say("7/9 waiting for lag 0 on taxi.raw and taxi.clean and for every reported window to be written")
        c, parts = self.watcher()
        metrics_w, lsh_w = set(), set()
        deadline, stable_since, last_state, last_print = time.time() + self.args.timeout, None, None, 0
        try:
            while time.time() < deadline:
                self.check_alive()
                while True:                                           # drain new reports
                    m = c.poll(0.3)
                    if m is None:
                        break
                    if m.error():
                        continue
                    try:
                        r = json.loads(m.value())
                    except ValueError:
                        continue
                    if r.get("run_id") == self.run_id:
                        if r.get("report_type") == "window_final":
                            metrics_w.add(r["window_start"])
                        elif r.get("report_type") == "lsh_window":
                            lsh_w.add(r["window_start"])
                s1, s2, s3 = (read_json(self.run_dir / f"stage{i}_stats.json") or {} for i in (1, 2, 3))
                raw_total = self.topic_messages(c, parts, self.cfg.topics.raw)
                clean_total = self.topic_messages(c, parts, self.cfg.topics.clean)
                done2 = sum(s2.get(k, 0) for k in ("events_processed", "late_dropped", "bad_rows"))
                done3 = sum(s3.get(k, 0) for k in ("events_processed", "late_dropped", "bad_rows"))
                raw_lag = raw_total - s1.get("events_in", 0)
                lag1, lag2, lag3 = clean_total - s1.get("events_out", 0), clean_total - done2, clean_total - done3
                seen = metrics_w | lsh_w
                written = self.written_windows()
                missing = seen - written
                ok = raw_total > 0 and raw_lag == 0 and lag1 == 0 and lag2 == 0 and lag3 == 0 and not missing
                state = (raw_total, clean_total, s1.get("events_in"), done2, done3, len(metrics_w), len(lsh_w), len(written))
                if time.time() - last_print > 6:
                    last_print = time.time()
                    self.say(f"   lag raw {raw_lag} | clean: stage1 {lag1}, stage2 {lag2}, stage3 {lag3} | windows reported "
                             f"{len(metrics_w)} (stage2) / {len(lsh_w)} (stage3), written {len(written)}")
                if ok and state == last_state:
                    stable_since = stable_since or time.time()
                    if time.time() - stable_since >= STABLE_S:
                        self.say(f"   done: lag 0 everywhere, {len(written)} windows in results.jsonl")
                        return {"windows_stage2": len(metrics_w), "windows_stage3": len(lsh_w), "windows_written": len(written)}
                else:
                    stable_since = None
                last_state = state
                time.sleep(POLL_S)
            raise RuntimeError(f"not finished after {self.args.timeout}s: lag raw {raw_lag}, clean {lag1}/{lag2}/{lag3}, "
                               f"windows not yet written: {sorted(missing)}")
        finally:
            c.close()

    def eval_bloom(self):
        self.say("8/9 scripts/eval_bloom.py")
        r = subprocess.run([sys.executable, str(ROOT / "scripts/eval_bloom.py"), *self.set_args], cwd=ROOT, env=self.env,
                           capture_output=True, text=True)
        (self.run_dir / "eval_bloom.log").write_text(r.stdout + r.stderr)
        if r.returncode != 0:
            self.say("   eval_bloom failed (see eval_bloom.log); the summary will have no observed Bloom rates")

    # ---------------------------------------------------------------- stopping
    def stop_all(self):
        """SIGINT to each process group (final consumer first), then SIGTERM, then SIGKILL. Safe to call twice."""
        names = [n for n in reversed(list(self.procs)) if self.procs[n].poll() is None]
        for name in names:
            p = self.procs[name]
            for sig, wait in ((signal.SIGINT, 30), (signal.SIGTERM, 8), (signal.SIGKILL, 5)):
                try:
                    os.killpg(p.pid, sig)
                except ProcessLookupError:
                    break
                try:
                    p.wait(timeout=wait)
                    break
                except subprocess.TimeoutExpired:
                    continue
            self.say(f"   stopped {name}")
        for name in self.args.allow_restart:                         # a process restarted from outside: stop what the pid file names
            try:
                pid = int((self.run_dir / f"{name}.pid").read_text().strip())
                os.kill(pid, 0)
            except (OSError, ValueError):
                continue
            for sig, wait in ((signal.SIGINT, 30), (signal.SIGTERM, 8), (signal.SIGKILL, 5)):
                try:
                    os.killpg(pid, sig)
                except (ProcessLookupError, PermissionError):
                    break
                deadline = time.time() + wait
                while time.time() < deadline:
                    try:
                        os.kill(pid, 0)
                    except OSError:
                        break
                    time.sleep(0.3)
                else:
                    continue
                break
            self.say(f"   stopped restarted {name} (pid {pid})")
        for name, p in self.procs.items():                           # a stage that exited by itself may leave JVM children
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            (self.run_dir / f"{name}.pid").unlink(missing_ok=True)
        if self.started_kafka and not self.args.keep_kafka:
            subprocess.run([str(ROOT / "scripts/kafka_stop.sh")], cwd=ROOT, env=self.env, capture_output=True)
            self.say("   stopped Kafka (this script started it)")
            self.started_kafka = False
        elif self.started_kafka:
            self.say("   Kafka left running (--keep-kafka)")

    # ---------------------------------------------------------------- summary
    def summary(self, windows):
        lines = []
        if self.results_jsonl.exists():
            for line in open(self.results_jsonl):
                try:
                    d = json.loads(line)
                except ValueError:
                    continue
                if d.get("run_id") == self.run_id:
                    lines.append(d)
        prod, s1, s2, s3 = (read_json(self.run_dir / n) or {} for n in
                            ("producer_stats.json", "stage1_stats.json", "stage2_stats.json", "stage3_stats.json"))
        be = read_json(self.run_dir / "bloom_eval.json") or {}

        def mean(vals):
            vals = [v for v in vals if v is not None]
            return round(sum(vals) / len(vals), 4) if vals else None

        def worst(vals):
            vals = [v for v in vals if v is not None]
            return max(vals) if vals else None

        lsh = [l["lsh_settings"] for l in lines if l.get("lsh_settings")]
        out = {
            "run_id": self.run_id, "seconds": round(time.time() - self.t_start, 1),
            "settings": {"partitions": self.cfg.partitions, "consumers": self.cfg.consumers, "key_mode": self.cfg.key_mode,
                         "requested_rate": self.cfg.producer_rate, "events": self.cfg.num_events,
                         "allowed_lateness_seconds": self.cfg.allowed_lateness_seconds},
            "producer": {k: prod.get(k) for k in ("actual_rate", "total_sent", "duplicates_sent", "delayed_sent", "skew",
                                                  "messages_per_partition", "main_phase_seconds", "drain_seconds")},
            "stage1": {k: s1.get(k) for k in ("events_in", "events_out", "rejected", "bloom_seen_before", "eps_overall")},
            "stage2": {k: s2.get(k) for k in ("events_processed", "late_dropped", "windows_closed", "open_windows", "eps")},
            "stage3": {k: s3.get(k) for k in ("events_processed", "late_dropped", "windows_closed", "open_windows", "eps")},
            "bloom_observed": {"fp_rate": (be.get("by_arrival_order") or {}).get("fp_rate"),
                               "fn_rate": (be.get("by_arrival_order") or {}).get("fn_rate"),
                               "false_positive_examples": be.get("false_positive_examples_total"),
                               "m": be.get("m"), "k": be.get("k"), "n_inserted": be.get("n_inserted")} if be else None,
            "windows": {**windows, "lines_in_results_jsonl": len(lines),
                        "still_open_not_reported": s2.get("open_windows")},
            "quality": {"hll_error_pct_mean": mean([l["hll"]["error_pct"] for l in lines]),
                        "hll_error_pct_max": worst([l["hll"]["error_pct"] for l in lines]),
                        "dgim_error_pct_mean": mean([l["dgim"]["error_pct"] for l in lines]),
                        "sampling_error_pct_mean": mean([l["sampling"]["error_pct"] for l in lines]),
                        "lsh_recall_mean_20x5": mean([s[0]["recall"] for s in lsh if len(s) > 0]),
                        "lsh_recall_mean_25x4": mean([s[1]["recall"] for s in lsh if len(s) > 1])},
            "performance": {"latency_p50_ms_mean": mean([l["latency_p50_ms"] for l in lines]),
                            "latency_p95_ms_max": worst([l["latency_p95_ms"] for l in lines]),
                            "max_lag_clean_seen": worst([l.get("consumer_lag_max_clean") for l in lines]),
                            "max_lag_raw_seen": worst([l.get("consumer_lag_max_raw") for l in lines])},
            "files": {"directory": str(self.run_dir), "results_jsonl": str(self.results_jsonl)}}
        (self.run_dir / "run_summary.json").write_text(json.dumps(out, indent=2) + "\n")
        return out


def print_summary(o):
    s, p, q, perf, w = o["settings"], o["producer"], o["quality"], o["performance"], o["windows"]
    print("\n" + "=" * 100)
    print(f"RUN {o['run_id']} finished in {o['seconds']} s")
    print(f"  settings : {s['partitions']} partitions, {s['consumers']} consumers, key {s['key_mode']}, "
          f"{s['requested_rate']}/s requested, {s['events'] or 'all'} events, lateness {s['allowed_lateness_seconds']} s")
    print(f"  producer : {p['actual_rate']}/s actual, {p['total_sent']} messages ({p['duplicates_sent']} duplicates, "
          f"{p['delayed_sent']} delayed), busiest partition {p['skew']}, per partition {p['messages_per_partition']}")
    print(f"  stage 1  : {o['stage1']['events_in']} in, {o['stage1']['events_out']} out, {o['stage1']['rejected']} rejected, "
          f"{o['stage1']['bloom_seen_before']} marked seen before, {o['stage1']['eps_overall']} events/s")
    if o["bloom_observed"]:
        b = o["bloom_observed"]
        print(f"  bloom    : observed FP rate {b['fp_rate']}, FN rate {b['fn_rate']}, {b['false_positive_examples']} false positives "
              f"(m={b['m']}, k={b['k']}, inserted {b['n_inserted']})")
    print(f"  stage 2  : {o['stage2']['events_processed']} processed, {o['stage2']['late_dropped']} late dropped, "
          f"{o['stage2']['windows_closed']} windows closed, {o['stage2']['eps']} events/s")
    print(f"  stage 3  : {o['stage3']['events_processed']} processed, {o['stage3']['late_dropped']} late dropped, "
          f"{o['stage3']['windows_closed']} windows closed")
    print(f"  windows  : {w['lines_in_results_jsonl']} lines in results.jsonl ({w['windows_stage2']} from stage 2, "
          f"{w['windows_stage3']} from stage 3); {w['still_open_not_reported']} still open at the end of the stream, not reported")
    print(f"  quality  : HLL error mean {q['hll_error_pct_mean']}% (max {q['hll_error_pct_max']}%), DGIM error mean "
          f"{q['dgim_error_pct_mean']}%, sampling error mean {q['sampling_error_pct_mean']}%, LSH recall 20x5 "
          f"{q['lsh_recall_mean_20x5']}, 25x4 {q['lsh_recall_mean_25x4']}")
    print(f"  latency  : p50 mean {perf['latency_p50_ms_mean']} ms, worst p95 {perf['latency_p95_ms_max']} ms; "
          f"peak lag taxi.clean {perf['max_lag_clean_seen']}, taxi.raw {perf['max_lag_raw_seen']}")
    print(f"  files    : {o['files']['directory']}  (logs, pids, stats, run_summary.json), {o['files']['results_jsonl']}")
    print("=" * 100)


def main():
    ap = argparse.ArgumentParser(description="Run one complete experiment (see the module docstring)")
    ap.add_argument("--run_id", required=True)
    ap.add_argument("--partitions", type=int)
    ap.add_argument("--consumers", type=int)
    ap.add_argument("--key_mode", choices=["pickup_zone", "none"])
    ap.add_argument("--rate", type=int, help="producer_rate, events per second")
    ap.add_argument("--events", type=int, help="num_events (0 = the whole file)")
    ap.add_argument("--set", dest="sets", action="append", default=[], metavar="KEY=VALUE")
    ap.add_argument("--overwrite", action="store_true", help="replace an earlier run with the same run_id")
    ap.add_argument("--keep-kafka", action="store_true", help="do not stop Kafka at the end even if this script started it")
    ap.add_argument("--allow-restart", action="append", default=[], metavar="NAME",
                    help="stage1/stage2/stage3/final_consumer may be killed and restarted from outside (scripts/restart_test.sh)")
    ap.add_argument("--timeout", type=float, default=300, help="seconds to wait for the pipeline to drain after the producer ends")
    args = ap.parse_args()

    overrides = [f"run_id={args.run_id}"]
    for key, val in (("partitions", args.partitions), ("consumers", args.consumers), ("key_mode", args.key_mode),
                     ("producer_rate", args.rate), ("num_events", args.events)):
        if val is not None:
            overrides.append(f"{key}={val}")
    overrides += args.sets
    try:
        base = load_config(argv=[a for o in overrides for a in ("--set", o)])
        overrides.append(f"checkpoint_dir={Path(base.checkpoint_dir) / args.run_id}")      # one checkpoint per run
        set_args = [a for o in overrides for a in ("--set", o)]
        cfg = load_config(argv=set_args)
    except ConfigError as e:
        sys.exit(f"ERROR: {e}")

    run = Runner(args, set_args, cfg)
    rc, windows = 0, {}
    interrupted = []

    def on_signal(signum, _frame):
        interrupted.append(signum)
        raise KeyboardInterrupt

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    try:
        run.prepare()
        run.prereqs()
        run.kafka()
        run.topics()
        run.start_stages()
        run.producer()
        windows = run.wait_until_done()
        run.eval_bloom()
    except KeyboardInterrupt:
        print("\ninterrupted: stopping everything this script started ...", flush=True)
        rc = 130
    except RuntimeError as e:
        print(f"\nERROR: {e}", file=sys.stderr, flush=True)
        rc = 2
    finally:
        signal.signal(signal.SIGINT, signal.SIG_IGN)              # a second Ctrl-C must not leave things half stopped
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if run.procs or run.started_kafka:
            run.say("9/9 stopping")
            run.stop_all()
    if rc == 0:
        print_summary(run.summary(windows))
    else:
        print(f"run {args.run_id} did not complete (exit code {rc}); logs are in {run.run_dir}", flush=True)
    sys.exit(rc)


if __name__ == "__main__":
    main()
