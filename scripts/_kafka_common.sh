# Shared helpers, sourced by kafka_start.sh / kafka_stop.sh / kafka_reset.sh.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATA_DIR="$ROOT/.kafka-data"
PID_FILE="$DATA_DIR/kafka.pid"
LOG_FILE="$DATA_DIR/kafka.log"
CONF="$ROOT/scripts/server.properties"
BOOTSTRAP="${BOOTSTRAP_SERVERS:-localhost:9092}"

die() { echo "ERROR: $*" >&2; exit 1; }

# Path of a Kafka tool; works for `kafka-x` (brew) and `kafka-x.sh` (tarball / $KAFKA_HOME/bin).
find_bin() {
  local name="$1"
  if command -v "$name" >/dev/null 2>&1; then command -v "$name"
  elif command -v "$name.sh" >/dev/null 2>&1; then command -v "$name.sh"
  elif [ -n "${KAFKA_HOME:-}" ] && [ -x "$KAFKA_HOME/bin/$name.sh" ]; then echo "$KAFKA_HOME/bin/$name.sh"
  else return 1
  fi
}
kbin() { find_bin "$1" || die "$1 not found. Install Kafka with: brew install kafka (or set KAFKA_HOME)"; }

# Kafka 4 needs Java 17+. Print a JAVA_HOME with JDK 17+ (the current JAVA_HOME if good), or fail.
java_major() { "$1/bin/java" -version 2>&1 | sed -n '1s/.*version "\([0-9]*\).*/\1/p'; }
find_java() {
  local c
  for c in "${JAVA_HOME:-}" \
           /opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home \
           "$(/usr/libexec/java_home -v 17 2>/dev/null || true)" \
           /opt/homebrew/opt/openjdk/libexec/openjdk.jdk/Contents/Home; do
    if [ -n "$c" ] && [ -x "$c/bin/java" ] && [ "$(java_major "$c")" -ge 17 ] 2>/dev/null; then
      echo "$c"; return 0
    fi
  done
  return 1
}
ensure_java() {
  JAVA_HOME="$(find_java)" || die "no JDK 17+ found. Install one with: brew install openjdk@17 (then rerun)"
  export JAVA_HOME
}

broker_up() { "$(kbin kafka-broker-api-versions)" --bootstrap-server "$BOOTSTRAP" >/dev/null 2>&1; }

is_our_broker() {  # PID file exists and the process is a Kafka broker
  [ -f "$PID_FILE" ] || return 1
  local pid cmd; pid="$(cat "$PID_FILE")"
  [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null || return 1
  cmd="$(ps -p "$pid" -o command= 2>/dev/null || true)"   # not piped into grep -q: SIGPIPE + pipefail
  case "$cmd" in *kafka.Kafka*) return 0 ;; *) return 1 ;; esac
}
