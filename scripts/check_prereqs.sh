#!/usr/bin/env bash
# Check what the pipeline needs. Prints a fix command for each missing item; exits 1 if any.
#   scripts/check_prereqs.sh
#   PYTHON=/path/to/python scripts/check_prereqs.sh    # default: .venv/bin/python if present, else python3
# Reads bootstrap_servers and data_path from config.yaml (command-line --set overrides are not applied), unless the
# environment variables BOOTSTRAP_SERVERS / DATA_PATH are set (scripts/run_experiment.py sets them from the resolved config).
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_kafka_common.sh"   # ROOT, find_java, find_bin, is_our_broker, broker_up

MIN_PY="3.10"
problems=0
ok()   { echo "[ok]      $*"; }
note() { echo "          $*"; }
bad()  { echo "[MISSING] $1"; shift; local f; for f in "$@"; do echo "          fix: $f"; done; problems=$((problems + 1)); }
cfg()  { sed -n "s/^$1:[[:space:]]*\([^[:space:]#]*\).*/\1/p" "$ROOT/config.yaml" 2>/dev/null | tr -d "\"'" | head -1; }

# ---- Java ----
if jh="$(find_java)"; then ok "Java $(java_major "$jh") at $jh"
else bad "Java 17+ not found" "brew install openjdk@17"; fi

# ---- Kafka binaries ----
missing_bins=""
for b in kafka-server-start kafka-storage kafka-topics kafka-broker-api-versions \
         kafka-console-producer kafka-console-consumer kafka-consumer-groups; do
  find_bin "$b" >/dev/null || missing_bins="$missing_bins $b"
done
if [ -z "$missing_bins" ]; then ok "Kafka binaries found ($(find_bin kafka-topics))"; have_kafka=1
else bad "Kafka binaries missing:$missing_bins" "brew install kafka"; have_kafka=0; fi

# ---- Python and packages ----
PY="${PYTHON:-}"
if [ -z "$PY" ]; then if [ -x "$ROOT/.venv/bin/python" ]; then PY="$ROOT/.venv/bin/python"; else PY=python3; fi; fi
using_venv=0; case "$PY" in "$ROOT"/.venv/*) using_venv=1 ;; esac; [ -n "${PYTHON:-}" ] && using_venv=1
py_ok=0
if ! command -v "$PY" >/dev/null 2>&1; then
  bad "Python not found ($PY)" "brew install python"
elif ! "$PY" -c "import sys; sys.exit(sys.version_info < tuple(map(int, '$MIN_PY'.split('.'))))"; then
  bad "Python $("$PY" -c 'import platform; print(platform.python_version())') is older than $MIN_PY" "brew install python"
else
  ok "Python $("$PY" -c 'import platform; print(platform.python_version())') ($PY)"; py_ok=1
fi

req="$ROOT/requirements.txt"
if [ ! -f "$req" ]; then
  bad "requirements.txt not found" "create $req (one package per line, e.g. confluent-kafka, pyyaml)"
elif [ "$py_ok" = 1 ]; then
  missing_pkgs=""
  while IFS= read -r name; do
    [ -z "$name" ] && continue
    ver="$("$PY" -c 'import sys, importlib.metadata as m; print(m.version(sys.argv[1]))' "$name" 2>/dev/null)" \
      && note "package $name $ver" || missing_pkgs="$missing_pkgs $name"
  done < <(sed -E 's/#.*//; s/^[[:space:]]*//; /^(-|$)/d; s/^([A-Za-z0-9._-]+).*/\1/' "$req")
  if [ -z "$missing_pkgs" ]; then ok "packages from requirements.txt are installed (presence only; versions are not compared)"
  elif [ "$using_venv" = 1 ]; then
    bad "packages missing:$missing_pkgs" "$PY -m pip install -r requirements.txt"
  else
    bad "packages missing:$missing_pkgs" "python3 -m venv .venv && .venv/bin/pip install -r requirements.txt"
    note "(plain 'pip install' into Homebrew Python is blocked by PEP 668; once .venv exists this script uses it automatically)"
  fi
fi

# ---- Kafka port ----
bootstrap="${BOOTSTRAP_SERVERS:-$(cfg bootstrap_servers)}"; bootstrap="${bootstrap:-localhost:9092}"
BOOTSTRAP="$bootstrap"; host="${bootstrap%%:*}"; port="${bootstrap##*:}"
case "$host" in
  localhost|127.0.0.1)
    holder="$(lsof -nP -iTCP:"$port" -sTCP:LISTEN 2>/dev/null | awk 'NR>1 {print $1 " (pid " $2 ")"; exit}')"
    if [ -z "$holder" ]; then
      ok "port $port is free (Kafka not running; start it with scripts/kafka_start.sh)"
      cport="$(sed -n 's/^listeners=.*CONTROLLER:\/\/[^:]*:\([0-9]*\).*/\1/p' "$ROOT/scripts/server.properties")"
      cholder="$(lsof -nP -iTCP:"${cport:-9093}" -sTCP:LISTEN 2>/dev/null | awk 'NR>1 {print $1 " (pid " $2 ")"; exit}')"
      [ -n "$cholder" ] && bad "controller port ${cport:-9093} is in use by $cholder" "kill ${cholder//[^0-9]/} (check it first with: lsof -nP -iTCP:${cport:-9093})"
    elif is_our_broker; then
      ok "Kafka already running on port $port (started by scripts/kafka_start.sh, pid $(cat "$PID_FILE"))"
    elif [ "$have_kafka" = 1 ] && broker_up; then
      ok "Kafka already running on port $port (not started by our scripts); scripts/kafka_start.sh will refuse to start another"
    else
      bad "port $port is in use by $holder, and it is not answering as Kafka" \
          "stop it: kill ${holder//[^0-9]/}   (see: lsof -nP -iTCP:$port -sTCP:LISTEN)" \
          "or use another address: set bootstrap_servers in config.yaml"
    fi ;;
  *)
    if [ "$have_kafka" = 1 ] && broker_up; then ok "Kafka answers at $bootstrap"
    else bad "no Kafka answering at $bootstrap" "check bootstrap_servers in config.yaml, or start a local broker with scripts/kafka_start.sh"; fi ;;
esac

# ---- Dataset ----
dp="${DATA_PATH:-$(cfg data_path)}"
case "$dp" in /*) dpath="$dp" ;; *) dpath="$ROOT/$dp" ;; esac
if [ -z "$dp" ]; then bad "data_path is not set in config.yaml" "add 'data_path: path/to/taxi.parquet' to config.yaml"
elif [ -f "$dpath" ]; then ok "dataset found: $dp ($(du -h "$dpath" | cut -f1))"
else bad "dataset not found: $dpath" \
         "mkdir -p \"$(dirname "$dpath")\" && cp /path/to/your/taxi_file \"$dpath\"" \
         "or point config.yaml at the real file: data_path: /full/path/to/taxi_file"; fi

echo
if [ "$problems" -eq 0 ]; then echo "All prerequisites are present."; else echo "$problems prerequisite(s) missing: see the fix lines above."; exit 1; fi
