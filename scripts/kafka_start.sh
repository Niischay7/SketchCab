#!/usr/bin/env bash
# Start a single-node KRaft Kafka in the background. Data, PID and log go to ./.kafka-data/.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_kafka_common.sh"

ensure_java
cd "$ROOT"   # log.dirs in server.properties is relative to here
mkdir -p "$DATA_DIR"

if is_our_broker; then echo "Kafka already running (pid $(cat "$PID_FILE"))"; exit 0; fi
rm -f "$PID_FILE"
if broker_up; then die "something else already answers on $BOOTSTRAP (another Kafka?). Stop it first"; fi

# Format storage only the first time (meta.properties marks a formatted directory).
if [ ! -f "$DATA_DIR/meta.properties" ]; then
  echo "Formatting KRaft storage in $DATA_DIR ..."
  "$(kbin kafka-storage)" format --standalone \
      -t "$("$(kbin kafka-storage)" random-uuid)" -c "$CONF" >"$DATA_DIR/format.log" 2>&1 \
    || { cat "$DATA_DIR/format.log" >&2; die "storage format failed"; }
fi

echo "Starting Kafka (JAVA_HOME=$JAVA_HOME) ..."
nohup "$(kbin kafka-server-start)" "$CONF" >"$LOG_FILE" 2>&1 &
echo $! >"$PID_FILE"

pid="$(cat "$PID_FILE")"
for _ in $(seq 1 60); do
  # Only check "alive" here: right after launch the process is still a bash wrapper, not yet java.
  if ! kill -0 "$pid" 2>/dev/null; then
    tail -n 20 "$LOG_FILE" >&2; rm -f "$PID_FILE"; die "Kafka exited during startup (log: $LOG_FILE)"
  fi
  if broker_up; then echo "Kafka is up on $BOOTSTRAP (pid $pid, log $LOG_FILE)"; exit 0; fi
  sleep 1
done
die "Kafka did not respond within 60s (log: $LOG_FILE)"
