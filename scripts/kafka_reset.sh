#!/usr/bin/env bash
# Stop Kafka and wipe ./.kafka-data (all topics, offsets, logs). The next start re-formats storage.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_kafka_common.sh"

"$(dirname "${BASH_SOURCE[0]}")/kafka_stop.sh"
case "$DATA_DIR" in
  */.kafka-data) rm -rf "$DATA_DIR"; echo "Wiped $DATA_DIR" ;;
  *) die "refusing to delete unexpected path: $DATA_DIR" ;;
esac
