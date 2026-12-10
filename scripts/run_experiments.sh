#!/usr/bin/env bash
# Run the whole experiment set, one run after the other, each with freshly recreated topics and a wiped checkpoint
# (scripts/run_experiment.py does that for every run), then the summariser.
#
#   scripts/run_experiments.sh [--low 1500] [--medium 6000] [--high 10000] [--events 300000] [--timeout 900]
#                              [--only P3,K2] [--overwrite] [--dry-run] [extra arguments for run_experiment.py, e.g. --set data_path=...]
#
#   run     partitions  consumers  key          rate
#   P1      1           1          pickup_zone  medium     partition / consumer experiments (spec 7.2)
#   P2      4           1          pickup_zone  medium
#   P3      4           4          pickup_zone  medium
#   P4      4           6          pickup_zone  medium
#   K1      4           4          pickup_zone  medium     key experiment (spec 7.3); K1 has the same settings as P3
#   K2      4           4          none         medium
#   LOW     4           4          pickup_zone  low        rate experiment (spec 7.4)
#   MEDIUM  4           4          pickup_zone  medium
#   HIGH    4           4          pickup_zone  high
#   P3R     4           4          pickup_zone  medium     a repeat of P3 to measure noise (P3, K1, MEDIUM and P3R are the same setup)
#
# The rates are NOT fixed by the assignment. The defaults (1,500 / 6,000 / 10,000 events/s) were measured on this Mac (M5, 16 GB) with
# 4 partitions, 4 consumers and 100,000 events: lag at window close stayed at about one second of data up to ~4,000/s (p50 latency
# 1.0 s at 1,500/s, 2.2 s at 4,000/s), began to queue at 6,000/s (lag up to 9,000 events, p50 3.1 s) and was clearly behind at
# 9,000/s (up to 28,000 events, p50 5.7 s). With 2 consumers the knee is about five times lower (~1,000-1,500/s), so on another
# machine or with other settings measure again: scripts/find_max_rate.py gives a rough LOWER bound (3,100/s for 4 consumers here),
# then confirm with full-length runs. Rates can also be set with the environment variables LOW, MEDIUM, HIGH, EVENTS, RUN_TIMEOUT.
# Before every run the script prints memory, swap and swap activity since the previous report and warns when the machine
# looks stressed (swap in use above 2 GB, less than 1.5 GB readily available, or memory_pressure below 25% free), because swapping
# makes rates and latencies unreliable. A run that fails does not stop the batch; the failures are listed at the end (exit code 1).
# With the defaults a full batch takes roughly 25-35 minutes (300,000 events: 50 s of sending at the medium rate, 200 s at the low
# rate, plus about 70 s of start-up and draining per run). Ctrl-C stops the current run cleanly and ends the batch.
# --overwrite replaces runs that already exist with the same run_id (otherwise they are refused and counted as failed).
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
ROOT="$(pwd)"

LOW="${LOW:-1500}"; MEDIUM="${MEDIUM:-6000}"; HIGH="${HIGH:-10000}"; EVENTS="${EVENTS:-300000}"; RUN_TIMEOUT="${RUN_TIMEOUT:-900}"
ONLY=""; OVERWRITE=(); DRY=0; PASS=(); SETS=()
args=("$@"); i=0
while [ "$i" -lt "${#args[@]}" ]; do
  a="${args[$i]}"
  case "$a" in
    --low)       i=$((i + 1)); LOW="${args[$i]}" ;;
    --medium)    i=$((i + 1)); MEDIUM="${args[$i]}" ;;
    --high)      i=$((i + 1)); HIGH="${args[$i]}" ;;
    --events)    i=$((i + 1)); EVENTS="${args[$i]}" ;;
    --timeout)   i=$((i + 1)); RUN_TIMEOUT="${args[$i]}" ;;
    --only)      i=$((i + 1)); ONLY="${args[$i]}" ;;
    --overwrite) OVERWRITE=(--overwrite) ;;
    --dry-run)   DRY=1 ;;
    --set)       i=$((i + 1)); PASS+=(--set "${args[$i]}"); SETS+=(--set "${args[$i]}") ;;
    *)           PASS+=("$a") ;;
  esac
  i=$((i + 1))
done

PLAN=(
  "P1|1|1|pickup_zone|$MEDIUM"
  "P2|4|1|pickup_zone|$MEDIUM"
  "P3|4|4|pickup_zone|$MEDIUM"
  "P4|4|6|pickup_zone|$MEDIUM"
  "K1|4|4|pickup_zone|$MEDIUM"
  "K2|4|4|none|$MEDIUM"
  "LOW|4|4|pickup_zone|$LOW"
  "MEDIUM|4|4|pickup_zone|$MEDIUM"
  "HIGH|4|4|pickup_zone|$HIGH"
  "P3R|4|4|pickup_zone|$MEDIUM"
)
selected() { [ -z "$ONLY" ] || case ",$ONLY," in *",$1,"*) return 0 ;; *) return 1 ;; esac; }
TOTAL=0
for line in "${PLAN[@]}"; do IFS='|' read -r id _ <<< "$line"; selected "$id" && TOTAL=$((TOTAL + 1)); done
[ "$TOTAL" -gt 0 ] || { echo "ERROR: --only '$ONLY' matches no run (runs: P1 P2 P3 P4 K1 K2 LOW MEDIUM HIGH P3R)" >&2; exit 1; }

PY="${PYTHON:-}"
if [ -z "$PY" ]; then if [ -x .venv/bin/python ]; then PY=.venv/bin/python; else PY=python3; fi; fi

# ---- memory report
PREV_SWAPOUTS=""; PREV_SWAPINS=""
mem_report() {
  local vm ps so si swap_used swap_total free_pct
  vm="$(vm_stat)"
  ps="$(printf '%s\n' "$vm" | sed -n 's/.*page size of \([0-9]*\) bytes.*/\1/p')"
  so="$(printf '%s\n' "$vm" | awk '/^Swapouts/ {print $2 + 0}')"
  si="$(printf '%s\n' "$vm" | awk '/^Swapins/ {print $2 + 0}')"
  swap_used="$(sysctl -n vm.swapusage | sed -n 's/.*used = \([0-9.]*\)M.*/\1/p')"
  swap_total="$(sysctl -n vm.swapusage | sed -n 's/.*total = \([0-9.]*\)M.*/\1/p')"
  free_pct="$(memory_pressure 2>/dev/null | sed -n 's/.*free percentage: \([0-9]*\)%.*/\1/p')"
  printf '%s\n' "$vm" | awk -v ps="$ps" -v so="$so" -v si="$si" -v pso="$PREV_SWAPOUTS" -v psi="$PREV_SWAPINS" \
      -v swu="${swap_used:-0}" -v swt="${swap_total:-0}" -v fp="${free_pct:-?}" '
    function gb(p) { return p * ps / 1073741824 }
    /^Pages free/ {free=$3+0} /^Pages active/ {act=$3+0} /^Pages inactive/ {inact=$3+0} /^Pages speculative/ {spec=$3+0}
    /^Pages wired down/ {wired=$4+0} /^Pages occupied by compressor/ {comp=$5+0}
    END {
      avail = gb(free + inact + spec)
      printf "  memory : free %.2f GB | active %.2f | inactive %.2f | wired %.2f | compressor %.2f | readily available (free+inactive+speculative) %.2f GB | memory_pressure free %s%%\n", gb(free), gb(act), gb(inact), gb(wired), gb(comp), avail, fp
      printf "  swap   : %.0f MB used of %.0f MB", swu, swt
      dso = (pso == "") ? 0 : (so - pso) * ps / 1048576
      if (pso != "") printf " | since the last report: %d pages swapped out (%.0f MB), %d swapped in (%.0f MB)", so - pso, dso, si - psi, (si - psi) * ps / 1048576
      printf "\n"
      warn = ""
      if (swu > 2048) warn = warn " swap in use above 2 GB;"
      if (avail < 1.5) warn = warn " under 1.5 GB readily available;"
      if (fp != "?" && fp + 0 < 25) warn = warn " memory_pressure below 25% free;"
      if (dso > 500) warn = warn " over 500 MB swapped out since the last report;"
      if (warn != "") printf "  WARNING: machine looks stressed:%s rates and latencies of this run may be unreliable\n", warn
    }'
  PREV_SWAPOUTS="$so"; PREV_SWAPINS="$si"
}

cfgval() { "$PY" - "$1" ${SETS[@]+"${SETS[@]}"} <<'PYV'
import sys
sys.path.insert(0, ".")
from common.config import load_config
key, *argv = sys.argv[1:]
print(getattr(load_config(argv=argv), key))
PYV
}

echo "Experiment batch: $TOTAL runs, $EVENTS events each, rates low $LOW / medium $MEDIUM / high $HIGH events/s, timeout ${RUN_TIMEOUT}s per run"
for line in "${PLAN[@]}"; do
  IFS='|' read -r id parts cons key rate <<< "$line"
  selected "$id" || continue
  printf '  %-7s %s partitions, %s consumers, key %-11s rate %s/s\n' "$id" "$parts" "$cons" "$key" "$rate"
done
if [ "$DRY" = 1 ]; then
  echo; echo "(dry run: nothing started)"; echo "memory right now:"; mem_report; exit 0
fi

# ---- Kafka (started once and kept; every run recreates the topics)
STARTED_KAFKA=0
cleanup() {
  if [ "$STARTED_KAFKA" = 1 ] && [ "${KEEP_KAFKA:-0}" != 1 ]; then echo; echo "stopping Kafka (this script started it; KEEP_KAFKA=1 leaves it running)"; scripts/kafka_stop.sh || true; fi
}
trap cleanup EXIT
trap 'echo; echo "interrupted: ending the batch"; exit 130' INT TERM
BOOT="$(cfgval bootstrap_servers)" || exit 1
if "$PY" - "$BOOT" <<'PYK'
import sys
from confluent_kafka.admin import AdminClient
try:
    AdminClient({"bootstrap.servers": sys.argv[1], "log_level": 0, "broker.address.family": "v4"}).list_topics(timeout=3)
except Exception:
    sys.exit(1)
PYK
then echo "Kafka already answering on $BOOT"; else scripts/kafka_start.sh || exit 1; STARTED_KAFKA=1; fi

# ---- the runs
FAILED=(); N=0; T0=$SECONDS
for line in "${PLAN[@]}"; do
  IFS='|' read -r id parts cons key rate <<< "$line"
  selected "$id" || continue
  N=$((N + 1))
  echo; echo "================ run $N/$TOTAL: $id | $parts partitions, $cons consumers, key $key, $rate events/s, $EVENTS events | batch time so far $(( (SECONDS - T0) / 60 )) min ================"
  mem_report
  R0=$SECONDS
  "$PY" scripts/run_experiment.py --run_id "$id" --partitions "$parts" --consumers "$cons" --key_mode "$key" --rate "$rate" \
      --events "$EVENTS" --timeout "$RUN_TIMEOUT" --keep-kafka ${OVERWRITE[@]+"${OVERWRITE[@]}"} ${PASS[@]+"${PASS[@]}"}
  rc=$?
  if [ "$rc" -ne 0 ]; then FAILED+=("$id (exit code $rc)"); echo ">>> run $id FAILED (exit code $rc) after $((SECONDS - R0)) s; continuing with the next run"; fi
  sleep 5
done

# ---- summary
echo; echo "================ summary table ================"
"$PY" scripts/summarise.py ${SETS[@]+"${SETS[@]}"}
RESULTS="$(cfgval results_dir)"; case "$RESULTS" in /*) ;; *) RESULTS="$ROOT/$RESULTS" ;; esac
"$PY" - "$RESULTS/experiment_summary.csv" <<'PYN'
import csv, sys
try:
    rows = {r["run_id"]: r for r in csv.DictReader(open(sys.argv[1]))}
except OSError:
    sys.exit(0)
group = [rows[k] for k in ("P3", "K1", "MEDIUM", "P3R") if k in rows]
if len(group) >= 2:
    print(f"\nNoise: {', '.join(r['run_id'] for r in group)} are the same setup (4 partitions, 4 consumers, key pickup_zone, same rate)")
    print(f"{'metric':<16}" + "".join(f"{r['run_id']:>10}" for r in group) + f"{'spread':>10}")
    for col in ("produced_eps", "stage1_eps", "stage2_eps", "max_lag_clean", "p50_ms", "p95_ms", "hll_err_pct", "lsh_recall_20x5"):
        vals = [float(r[col]) for r in group if r.get(col)]
        if len(vals) >= 2 and sum(vals) > 0:
            mean = sum(vals) / len(vals)
            print(f"{col:<16}" + "".join(f"{float(r[col]):>10.4g}" if r.get(col) else f"{'':>10}" for r in group) + f"{(max(vals) - min(vals)) / mean * 100:>9.0f}%")
    print("(spread = (max - min) / mean: how much two identical runs differ; differences between settings smaller than this are not trustworthy)")
PYN
echo; echo "Batch finished in $(( (SECONDS - T0) / 60 )) min. Results: $RESULTS/experiment_summary.csv, $RESULTS/results.jsonl, $RESULTS/<run_id>/"
if [ "${#FAILED[@]}" -gt 0 ]; then echo "FAILED RUNS: ${FAILED[*]}"; exit 1; fi
