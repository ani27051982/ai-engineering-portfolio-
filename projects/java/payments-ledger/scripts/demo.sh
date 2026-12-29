#!/usr/bin/env bash
# Runs the demo client (scripts/demo.py) against the service. If nothing answers at BASE_URL it builds the jar
# if needed, starts it with the demo profile (in memory with reproducible ids, or on Postgres/Redis/Kafka with
# random ones when DATABASE_URL, REDIS_URL and KAFKA_BOOTSTRAP_SERVERS are set), runs the demo, and stops it again.
#   make demo                          # in memory
#   DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/ledger_java \
#   REDIS_URL=redis://localhost:6379/10 KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
#   OIDC_ISSUER_URI=http://localhost:8082/realms/payments-ledger-java OIDC_AUDIENCE=payments-ledger-java-api make demo
# When the stack of docker compose is up on that port, the demo goes through its gateway.
#
# Author: Animesh Kumar Dubey
set -euo pipefail

cd "$(dirname "$0")/.."
PORT="${PORT:-8080}"
BASE="${BASE_URL:-http://localhost:$PORT}"
OUT="${DEMO_OUT:-target/demo}"
started=""

# 401: it is up and wants a sign-in, which demo.py then does.
answer() { curl -s --noproxy '*' -o /dev/null -w '%{http_code}' "$1/v1/me" 2>/dev/null || true; }
up() { [[ "$(answer "$BASE")" =~ ^(200|401)$ ]]; }
[[ "$(answer "$BASE")" != 401 && "$(answer "$BASE/api")" == 401 ]] && BASE="$BASE/api"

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
