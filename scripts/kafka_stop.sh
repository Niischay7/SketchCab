#!/usr/bin/env bash
# Stop the Kafka started by kafka_start.sh (uses the saved PID, so no other broker is touched).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_kafka_common.sh"

if ! is_our_broker; then echo "Kafka is not running (no live broker for $PID_FILE)"; rm -f "$PID_FILE"; exit 0; fi
pid="$(cat "$PID_FILE")"
kill "$pid"
for _ in $(seq 1 30); do
  kill -0 "$pid" 2>/dev/null || { rm -f "$PID_FILE"; echo "Kafka stopped"; exit 0; }
  sleep 1
done
echo "Kafka did not stop in 30s; sending SIGKILL" >&2
kill -9 "$pid" 2>/dev/null || true
rm -f "$PID_FILE"
