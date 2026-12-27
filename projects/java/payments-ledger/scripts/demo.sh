#!/usr/bin/env bash
# Runs the demo client (scripts/demo.py) against the service. If nothing answers at BASE_URL it builds the jar
# if needed, starts it with the demo profile (in memory with reproducible ids, or on Postgres/Redis/Kafka with
# random ones when DATABASE_URL, REDIS_URL and KAFKA_BOOTSTRAP_SERVERS are set), runs the demo, and stops it again.
#   make demo                          # in memory
#   DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/ledger_java \
#   REDIS_URL=redis://localhost:6379/10 KAFKA_BOOTSTRAP_SERVERS=localhost:9092 make demo
#
# Author: Animesh Kumar Dubey
set -euo pipefail

cd "$(dirname "$0")/.."
PORT="${PORT:-8080}"
BASE="${BASE_URL:-http://localhost:$PORT}"
OUT="${DEMO_OUT:-target/demo}"
started=""

up() { curl -sf --noproxy '*' "$BASE/readyz" >/dev/null 2>&1; }

if ! up; then
  jar=$(ls service/target/payments-ledger-service-*.jar 2>/dev/null | head -1 || true)
  if [[ -z "$jar" ]]; then
    (cd service && mvn -B -q package -DskipTests)
    jar=$(ls service/target/payments-ledger-service-*.jar | head -1)
  fi
  mkdir -p "$OUT"
  echo "Starting $jar on port $PORT (log: $OUT/service.log)"
  SPRING_PROFILES_ACTIVE=demo PORT="$PORT" java -jar "$jar" >"$OUT/service.log" 2>&1 &
  started=$!
  trap '[[ -n "$started" ]] && kill "$started" 2>/dev/null; wait "$started" 2>/dev/null || true' EXIT
  for _ in $(seq 1 120); do up && break; sleep 0.5; done
  up || { echo "service did not become ready, see $OUT/service.log" >&2; exit 1; }
fi

python3 scripts/demo.py --url "$BASE" --out "$OUT" "$@"
