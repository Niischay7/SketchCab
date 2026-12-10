#!/usr/bin/env bash
# Kill -9 Stage 2 in the middle of a run, restart it with the same checkpoint and state file, and report what happened.
#
#   scripts/restart_test.sh [--after 40] [--down 10] [--rate 1000] [--events 100000] [--partitions 4] [--consumers 4]
#                           [extra arguments for run_experiment.py, e.g. --set data_path=... --set results_dir=...]
#
# 1 starts a full run in the background (scripts/run_experiment.py, run_id "restart", replacing an earlier one)
# 2 waits --after seconds after the producer has started
# 3 kill -9 on Stage 2's whole process group (the Python process and its Spark JVM), as an out-of-memory kill or a crash would
# 4 for the next --down seconds Stage 2 stays down while the producer and Stages 1 and 3 keep going
# 5 restarts Stage 2 with exactly the command line it was started with (same checkpoint directory, same stage2_state.pkl)
# 6 lets the run finish (lag 0 everywhere) and prints: offsets before and after, whether the state was restored, how long the
#   recovery took, and the count check  sent - rejected - late_dropped = processed
# Lag on taxi.clean (events Stage 2 has not processed yet) is sampled every second from the moment the producer starts until the run
# ends and saved to <results_dir>/restart/lag_timeline.csv; the report is saved as restart_report.txt in the same folder.
# Expected: the state is restored from the last pickled batch, the interrupted batch is replayed from the Spark checkpoint, and the
# count check holds exactly. Reports of a replayed batch may be published twice (same report_id); the final consumer skips repeats.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
ROOT="$(pwd)"
AFTER=40; DOWN=10; RATE=1000; EVENTS=100000; PARTITIONS=4; CONSUMERS=""; PASS=(); SETS=()
args=("$@"); i=0
while [ "$i" -lt "${#args[@]}" ]; do
  a="${args[$i]}"
  case "$a" in
    --after)      i=$((i + 1)); AFTER="${args[$i]}" ;;
    --down)       i=$((i + 1)); DOWN="${args[$i]}" ;;
    --rate)       i=$((i + 1)); RATE="${args[$i]}" ;;
    --events)     i=$((i + 1)); EVENTS="${args[$i]}" ;;
    --partitions) i=$((i + 1)); PARTITIONS="${args[$i]}" ;;
    --consumers)  i=$((i + 1)); CONSUMERS="${args[$i]}" ;;
    --set)        i=$((i + 1)); PASS+=(--set "${args[$i]}"); SETS+=(--set "${args[$i]}") ;;
    *)            PASS+=("$a") ;;
  esac
  i=$((i + 1))
done
[ -z "$CONSUMERS" ] || PASS+=(--consumers "$CONSUMERS")
PY="${PYTHON:-}"
if [ -z "$PY" ]; then if [ -x .venv/bin/python ]; then PY=.venv/bin/python; else PY=python3; fi; fi

cfgval() { "$PY" - "$1" ${SETS[@]+"${SETS[@]}"} <<'PYV'
import sys
sys.path.insert(0, ".")
from common.config import load_config
key, *argv = sys.argv[1:]
print(getattr(load_config(argv=argv), key))
PYV
}
now_ms() { "$PY" -c 'import time; print(int(time.time() * 1000))'; }
RESULTS="$(cfgval results_dir)"; case "$RESULTS" in /*) ;; *) RESULTS="$ROOT/$RESULTS" ;; esac
RUN_DIR="$RESULTS/restart"
OUT="$(mktemp "${TMPDIR:-/tmp}/restart_run.XXXXXX")"
STOPFILE="$(mktemp -u "${TMPDIR:-/tmp}/restart_stop.XXXXXX")"
LOGPID=""; RUNPID=""

set -m      # background jobs get their own process groups, so kill -9 of Stage 2 and the final cleanup act on whole groups
cleanup() {
  [ -z "$LOGPID" ] || { touch "$STOPFILE"; wait "$LOGPID" 2>/dev/null; }
  if [ -n "$RUNPID" ] && kill -0 "$RUNPID" 2>/dev/null; then kill -INT -- "-$RUNPID" 2>/dev/null; wait "$RUNPID" 2>/dev/null; fi
  rm -f "$STOPFILE"
}
trap cleanup EXIT
trap 'echo; echo "interrupted"; exit 130' INT TERM

echo "restart test: $EVENTS events at $RATE/s, $PARTITIONS partitions; kill -9 Stage 2 ${AFTER}s after the producer starts, restart it ${DOWN}s later"
"$PY" scripts/run_experiment.py --run_id restart --overwrite --allow-restart stage2 --partitions "$PARTITIONS" --rate "$RATE" \
    --events "$EVENTS" --timeout 900 ${PASS[@]+"${PASS[@]}"} > "$OUT" 2>&1 &
RUNPID=$!

wait_for() {   # pattern, timeout seconds, file
  local n=0
  while [ "$n" -lt "$2" ]; do
    grep -q "$1" "$3" 2>/dev/null && return 0
    kill -0 "$RUNPID" 2>/dev/null || { echo "ERROR: run_experiment ended early:"; tail -15 "$OUT"; exit 1; }
    sleep 1; n=$((n + 1))
  done
  echo "ERROR: timed out waiting for '$1'"; tail -15 "$OUT"; exit 1
}
wait_for "6/9 producer" 400 "$OUT"
echo "producer started; sampling lag every second"

EVENTS_FILE="$RUN_DIR/restart_events.txt"; : > "$EVENTS_FILE"
BOOT="$(cfgval bootstrap_servers)"; RAW="$(cfgval topics.raw 2>/dev/null || echo taxi.raw)"
"$PY" - "$RUN_DIR" "$BOOT" "$EVENTS_FILE" "$STOPFILE" <<'PYLOG' &
import csv, json, os, sys, time
from confluent_kafka import Consumer, TopicPartition
run_dir, boot, events_file, stopfile = sys.argv[1:5]
c = Consumer({"bootstrap.servers": boot, "group.id": "restart-lag-logger", "enable.auto.commit": False, "log_level": 0,
              "broker.address.family": "v4"})
parts = {}
def total(topic):
    if topic not in parts:
        parts[topic] = sorted(c.list_topics(timeout=5).topics[topic].partitions)
    return sum(h - l for l, h in (c.get_watermark_offsets(TopicPartition(topic, p), timeout=3) for p in parts[topic]))
def rj(name):
    try:
        return json.load(open(os.path.join(run_dir, name)))
    except (OSError, ValueError):
        return {}
def marks():
    out = {}
    try:
        for line in open(events_file):
            k, v = line.split()
            out[k] = int(v)
    except OSError:
        pass
    return out
f = open(os.path.join(run_dir, "lag_timeline.csv"), "w", newline="")
w = csv.writer(f)
w.writerow(["t_s", "epoch_ms", "phase", "stage2_up", "clean_end", "stage2_processed", "lag_clean", "raw_end", "stage1_in", "lag_raw", "processed_offsets"])
t0 = time.time()
while not os.path.exists(stopfile):
    tick = time.time()
    try:
        m = marks(); s2 = rj("stage2_stats.json"); s1 = rj("stage1_stats.json")
        offs = s2.get("processed_offsets", {})
        proc = sum(offs.values())
        clean_end, raw_end = total("taxi.clean"), total("taxi.raw")
        lag = max(0, clean_end - proc)
        now_ms = int(time.time() * 1000)
        phase = "before"
        if "kill" in m: phase = "down"
        if "restart" in m: phase = "restarting"
        if "ready" in m: phase = "recovering" if lag > 0 else "drained"
        try:
            pid = int(open(os.path.join(run_dir, "stage2.pid")).read().strip()); os.kill(pid, 0); up = 1
        except (OSError, ValueError):
            up = 0
        w.writerow([round(tick - t0, 1), now_ms, phase, up, clean_end, proc, lag, raw_end, s1.get("events_in", 0),
                    max(0, raw_end - s1.get("events_in", 0)), ";".join(f"{k}:{v}" for k, v in sorted(offs.items()))])
        f.flush()
        if int(tick - t0) % 5 == 0:
            print(f"   [lag log] t={tick - t0:5.0f}s {phase:<10} stage2 {'up' if up else 'DOWN'} lag on taxi.clean {lag:>6}", flush=True)
    except Exception as e:                       # a broker hiccup must not stop the timeline
        print(f"   [lag log] sample failed: {e}", flush=True)
    time.sleep(max(0.0, 1.0 - (time.time() - tick)))
f.close()
PYLOG
LOGPID=$!

n=0; while [ "$n" -lt "$AFTER" ]; do kill -0 "$RUNPID" 2>/dev/null || { echo "ERROR: the run ended before the kill"; tail -8 "$OUT"; exit 1; }; sleep 1; n=$((n + 1)); done
S2PID="$(cat "$RUN_DIR/stage2.pid" 2>/dev/null)"
kill -0 "$S2PID" 2>/dev/null || { echo "ERROR: Stage 2 (pid '$S2PID') is not running"; exit 1; }
cp "$RUN_DIR/stage2_stats.json" "$RUN_DIR/restart_before_stats.json" 2>/dev/null
T_KILL="$(now_ms)"; echo "kill $T_KILL" >> "$EVENTS_FILE"
kill -9 -- "-$S2PID" 2>/dev/null || kill -9 "$S2PID"
echo ">>> kill -9 sent to Stage 2 (process group $S2PID: Python and its Spark JVM) at $(date +%H:%M:%S); down for ${DOWN}s"
sleep 1; kill -0 "$S2PID" 2>/dev/null && echo "WARNING: Stage 2 is still alive after kill -9"
sleep "$DOWN"

CMD="$(cat "$RUN_DIR/stage2.cmd")"
echo "---- Stage 2 restarted by restart_test.sh at $(date '+%H:%M:%S') with the same command line ----" >> "$RUN_DIR/stage2.log"
T_RESTART="$(now_ms)"; echo "restart $T_RESTART" >> "$EVENTS_FILE"
PYTHONUNBUFFERED=1 bash -c "exec $CMD" >> "$RUN_DIR/stage2.log" 2>&1 &
NEWPID=$!; echo "$NEWPID" > "$RUN_DIR/stage2.pid"
echo ">>> Stage 2 restarted (pid $NEWPID) at $(date +%H:%M:%S)"
n=0; while [ "$n" -lt 240 ]; do
  sed -n '/Stage 2 restarted by restart_test.sh/,$p' "$RUN_DIR/stage2.log" | grep -q "stage2 running" && break
  kill -0 "$NEWPID" 2>/dev/null || { echo "ERROR: restarted Stage 2 died:"; tail -15 "$RUN_DIR/stage2.log"; exit 1; }
  sleep 1; n=$((n + 1))
done
echo "ready $(now_ms)" >> "$EVENTS_FILE"; echo ">>> Stage 2 is running again after $n s; waiting for the run to drain (lag 0 everywhere)"

wait "$RUNPID"; RC=$?
touch "$STOPFILE"; wait "$LOGPID" 2>/dev/null; LOGPID=""
cp "$OUT" "$RUN_DIR/run_experiment.out" 2>/dev/null
[ "$RC" -eq 0 ] || { echo "ERROR: run_experiment exited with code $RC:"; tail -15 "$OUT"; }

"$PY" - "$RUN_DIR" "$RC" <<'PYREP' | tee "$RUN_DIR/restart_report.txt"
import csv, json, os, re, sys
run_dir, rc = sys.argv[1], int(sys.argv[2])
def rj(name):
    try: return json.load(open(os.path.join(run_dir, name)))
    except (OSError, ValueError): return {}
rows = list(csv.DictReader(open(os.path.join(run_dir, "lag_timeline.csv"))))
ev = {}
for line in open(os.path.join(run_dir, "restart_events.txt")):
    k, v = line.split(); ev[k] = int(v)
before, final, s1, prod = rj("restart_before_stats.json"), rj("stage2_stats.json"), rj("stage1_stats.json"), rj("producer_stats.json")
def offs(s): return {int(k): v for k, v in (s.get("processed_offsets") or {}).items()}
def parse(txt): return {int(a): int(b) for a, b in (p.split(":") for p in txt.split(";") if p)}
print("=" * 100)
print("RESTART TEST: kill -9 on Stage 2, restart with the same checkpoint and state file")
print("=" * 100)
# ---- timeline
def lag_at(ms):
    best = None
    for r in rows:
        if int(r["epoch_ms"]) <= ms: best = int(r["lag_clean"])
    return best
t_kill, t_restart, t_ready = ev["kill"], ev["restart"], ev.get("ready")
lag_kill = lag_at(t_kill); lag_peak = max(int(r["lag_clean"]) for r in rows if int(r["epoch_ms"]) >= t_kill)
pre = [int(r["lag_clean"]) for r in rows if int(r["epoch_ms"]) < t_kill and r["phase"] == "before"]
level = sorted(pre)[len(pre) // 2] if pre else 0
rec = next((r for r in rows if int(r["epoch_ms"]) >= t_ready and int(r["lag_clean"]) <= max(level * 1.5, 500)), None) if t_ready else None
zero = next((r for r in rows if int(r["epoch_ms"]) >= (t_ready or t_restart) and int(r["lag_clean"]) == 0), None)
print(f"timeline ({len(rows)} samples, one per second, saved to lag_timeline.csv)")
print(f"  steady lag before the kill (median)      : {level} events")
print(f"  down for                                 : {(t_restart - t_kill) / 1000:.1f} s (kill at the sample with lag {lag_kill}; lag kept growing while Stage 2 was down)")
print(f"  lag when Stage 2 was restarted           : {lag_at(t_restart)} events;   peak after the kill: {lag_peak} events")
if t_ready: print(f"  restart took until 'stage2 running'      : {(t_ready - t_restart) / 1000:.0f} s (JVM + Spark start-up)")
if rec: print(f"  back to the pre-kill lag level           : {(int(rec['epoch_ms']) - t_kill) / 1000:.0f} s after the kill ({(int(rec['epoch_ms']) - t_ready) / 1000:.0f} s after Stage 2 was running again)")
if zero: print(f"  lag 0 on taxi.clean                      : {(int(zero['epoch_ms']) - t_kill) / 1000:.0f} s after the kill")
# ---- offsets
print("\noffsets on taxi.clean that Stage 2 had processed (next offset to read, per partition)")
b, f = offs(before), offs(final)
first_after = next((parse(r["processed_offsets"]) for r in rows if int(r["epoch_ms"]) >= (t_ready or t_restart) and r["processed_offsets"] and parse(r["processed_offsets"]) != b), {})
end = None
last = rows[-1]; end_total = int(last["clean_end"])
print(f"  {'partition':>9}{'before kill':>14}{'first update after restart':>28}{'final':>12}")
for p in sorted(set(b) | set(f)):
    print(f"  {p:>9}{b.get(p, 0):>14,}{first_after.get(p, 0):>28,}{f.get(p, 0):>12,}")
print(f"  {'total':>9}{sum(b.values()):>14,}{sum(first_after.values()):>28,}{sum(f.values()):>12,}   (taxi.clean holds {end_total:,} messages: final lag {end_total - sum(f.values())})")
print(f"  no offset went backwards: {'yes' if all(f.get(p, 0) >= b.get(p, 0) for p in b) else 'NO'}")
# ---- state
log = open(os.path.join(run_dir, "stage2.log"), errors="replace").read()
after = log.split("Stage 2 restarted by restart_test.sh", 1)[-1]
m = re.search(r"restored state from stage2_state\.pkl \(batch (\d+), (\d+) events\)", after)
replay = re.search(r"batch (\d+) is being replayed: state rolled back to batch (\d+)", after)
print("\nstate")
if m:
    rb, rn = int(m.group(1)), int(m.group(2))
    print(f"  restored from stage2_state.pkl: YES, batch {rb} with {rn:,} events processed")
    print(f"  last stats written before the kill: batch {before.get('last_batch_id')}, {before.get('events_processed'):,} events processed "
          f"({'consistent' if rn >= before.get('events_processed', 0) else 'LESS than before the kill: state was lost'}; the pickle is saved just before the stats file, so it can be one batch ahead)")
else:
    print("  restored from stage2_state.pkl: NO (the restarted Stage 2 did not log a restore: it started from scratch)")
print("  interrupted batch replayed from the Spark checkpoint: " + (f"yes (batch {replay.group(1)}: state rolled back to batch {replay.group(2)} first)" if replay else "no rollback was needed (the kill fell between batches, or the batch never reached the state)"))
# ---- counts
sent, rej, late, proc, bad = prod.get("total_sent"), s1.get("rejected"), final.get("late_dropped"), final.get("events_processed"), final.get("bad_rows", 0)
exp = sent - rej - late - bad
print("\ncount check: messages sent - rejected by Stage 1 - late_dropped by Stage 2 = processed by Stage 2")
print(f"  {sent:,} - {rej:,} - {late:,} - {bad} bad = {exp:,};   Stage 2 processed {proc:,}   ->  {'OK, exact' if exp == proc else 'MISMATCH of ' + format(proc - exp, '+,')}")
if exp != proc: print("  (a positive difference means events were counted twice after the restart, a negative one that events were lost)")
# ---- results
lines = []
res = os.path.join(os.path.dirname(run_dir), "results.jsonl")
if os.path.exists(res):
    lines = [json.loads(l) for l in open(res) if '"run_id":"restart"' in l]
ws = [l["window_start"] for l in lines]
print(f"\nresults.jsonl: {len(lines)} windows for this run, {len(set(ws))} distinct ({'no window written twice' if len(ws) == len(set(ws)) else 'DUPLICATE WINDOWS'})")
print(f"run_experiment exit code: {rc}")
print("=" * 100)
PYREP
