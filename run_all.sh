#!/usr/bin/env bash
# One command from a fresh checkout to the results:
#   ./run_all.sh [extra arguments for scripts/run_experiment.py]
#
# 1 creates and activates .venv if it is missing        4 starts Kafka if it is not already running
# 2 installs requirements.txt (skipped if unchanged)    5 runs the default experiment: run_id default, 4 partitions,
# 3 checks the prerequisites and prints the exact          rate 1000, everything else from config.yaml
#   fix command for anything that is missing            6 writes results/experiment_summary.csv and prints where
#                                                           the results are
# Extra arguments come after the defaults, so they win:
#   ./run_all.sh --set producer_rate=2000        ./run_all.sh --rate 2000 --events 60000
#   ./run_all.sh --set data_path=/path/to/yellow_tripdata_2026-01.parquet
#   ./run_all.sh --run_id P3-medium --consumers 4 --key_mode none
# Without --run_id the run is called "default" and an earlier "default" run is replaced (--overwrite). With your own
# --run_id an existing run of that name is refused unless you add --overwrite.
#
# Needs: macOS, Homebrew Kafka (brew install kafka), JDK 17 (brew install openjdk@17), Python 3.10+, internet on the first
# run (pip packages, about 500 MB with pyspark, and the Spark Kafka jars), and the taxi file (data_path in config.yaml,
# or --set data_path=...). Docker is not used; Kafka runs natively, in ./.kafka-data.
# Kafka is stopped again at the end if this script started it; KEEP_KAFKA=1 leaves it running.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
ROOT="$(pwd)"

say() { printf '\n==> %s\n' "$*"; }
die() { echo "ERROR: $*" >&2; exit 1; }

# ---- what did the caller pass? (--set pairs are also given to the summariser and the prerequisite check)
SETS=(); HAS_RUN_ID=0; RUN_ID="default"; DATA_PATH_ARG=""
args=("$@"); i=0
while [ "$i" -lt "${#args[@]}" ]; do
  a="${args[$i]}"; v=""
  case "$a" in
    --set)         i=$((i + 1)); v="${args[$i]:-}"; SETS+=(--set "$v") ;;
    --set=*)       v="${a#--set=}"; SETS+=(--set "$v") ;;
    --run_id)      i=$((i + 1)); HAS_RUN_ID=1; RUN_ID="${args[$i]:-default}" ;;
    --run_id=*)    HAS_RUN_ID=1; RUN_ID="${a#--run_id=}" ;;
  esac
  case "$v" in data_path=*) DATA_PATH_ARG="${v#data_path=}" ;; run_id=*) RUN_ID="${v#run_id=}" ;; esac
  i=$((i + 1))
done

# ---- 1. virtual environment
say "1/6 Python environment"
PY_BOOT="${PYTHON:-python3}"
command -v "$PY_BOOT" >/dev/null 2>&1 || die "python3 not found. Install it with: brew install python"
"$PY_BOOT" -c 'import sys; sys.exit(sys.version_info < (3, 10))' \
  || die "Python 3.10 or newer is needed, found $("$PY_BOOT" --version 2>&1). Install it with: brew install python"
if [ ! -x .venv/bin/python ]; then
  echo "creating .venv with $("$PY_BOOT" --version 2>&1)"
  "$PY_BOOT" -m venv .venv
fi
set +u; source .venv/bin/activate; set -u
echo "using $(python --version 2>&1) from $(command -v python)"

# ---- 2. requirements (skipped when requirements.txt has not changed since the last install)
say "2/6 Python packages"
STAMP=.venv/.requirements.sha256
WANT="$(shasum -a 256 requirements.txt | cut -d' ' -f1)"
if [ -f "$STAMP" ] && [ "$(cat "$STAMP")" = "$WANT" ]; then
  echo "requirements.txt unchanged since the last install, skipping"
else
  echo "installing requirements.txt (the first time this downloads about 500 MB, mostly pyspark)"
  python -m pip install --disable-pip-version-check -r requirements.txt
  echo "$WANT" > "$STAMP"
fi

# ---- 3. prerequisites (prints a fix command for everything that is missing)
say "3/6 Prerequisites"
export PYTHON="$(command -v python)"
[ -z "$DATA_PATH_ARG" ] || export DATA_PATH="$DATA_PATH_ARG"
scripts/check_prereqs.sh || { echo; echo "Fix the items marked [MISSING] above, then run ./run_all.sh again." >&2; exit 1; }

# ---- 4. Kafka
cfgval() {   # cfgval KEY: a value from config.yaml with the caller's --set overrides applied
  python - "$1" ${SETS[@]+"${SETS[@]}"} <<'PY'
import sys
sys.path.insert(0, ".")
from common.config import load_config
key, *argv = sys.argv[1:]
print(getattr(load_config(argv=argv), key))
PY
}
STARTED_KAFKA=0
cleanup() {
  if [ "$STARTED_KAFKA" = 1 ] && [ "${KEEP_KAFKA:-0}" != 1 ]; then
    echo; echo "stopping Kafka (this script started it; KEEP_KAFKA=1 would leave it running)"
    scripts/kafka_stop.sh || true
  fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

say "4/6 Kafka"
BOOT="$(cfgval bootstrap_servers)"
if python - "$BOOT" <<'PY'
import sys
from confluent_kafka.admin import AdminClient
try:
    AdminClient({"bootstrap.servers": sys.argv[1], "log_level": 0, "broker.address.family": "v4"}).list_topics(timeout=3)
except Exception:
    sys.exit(1)
PY
then
  echo "Kafka already answering on $BOOT, leaving it as it is"
else
  scripts/kafka_start.sh
  STARTED_KAFKA=1
fi

# ---- 5. the default experiment
say "5/6 Experiment (run_id $RUN_ID)"
DEFAULTS=(--partitions 4 --rate 1000)
[ "$HAS_RUN_ID" = 1 ] || DEFAULTS=(--run_id default --overwrite "${DEFAULTS[@]}")
python scripts/run_experiment.py "${DEFAULTS[@]}" "$@" || {
  rc=$?
  echo >&2; echo "The experiment did not complete (exit code $rc). Logs: $(cfgval results_dir)/$RUN_ID/" >&2
  exit "$rc"
}

# ---- 6. summary table and where everything is
say "6/6 Summary table"
python scripts/summarise.py ${SETS[@]+"${SETS[@]}"}
RESULTS="$(cfgval results_dir)"; case "$RESULTS" in /*) ;; *) RESULTS="$ROOT/$RESULTS" ;; esac
echo
echo "Done. Where to look:"
echo "  $RESULTS/experiment_summary.csv     one row per run (all runs found in $RESULTS)"
echo "  $RESULTS/results.jsonl              one JSON line per closed window (standard output format)"
echo "  $RESULTS/$RUN_ID/run_summary.json   this run's summary; also its logs, pids, producer/stage stats and bloom_eval.json"
echo "  $RESULTS/$RUN_ID/*.log              stage1, stage2, stage3, final_consumer and producer logs"
