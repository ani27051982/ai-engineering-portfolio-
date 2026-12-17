#!/usr/bin/env bash

# Author: Animesh Kumar Dubey

# End to end through Kafka, as CI runs it: create the topics and the schema, produce
# the synthetic stream (seed 7, 400 tickets), run the pipeline until every record has
# left it, stop it with SIGTERM (graceful drain and final commit), then:
#   - the dead letters equal the poison records the generator planted,
#   - a second pipeline run finds nothing left to consume (offsets were committed),
#   - the quality gates hold on the PostgreSQL + pgvector index.
# Needs DATABASE_URL, REDIS_URL and KAFKA_BOOTSTRAP_SERVERS; DB_SCHEMA, KAFKA_TOPIC_PREFIX,
# KAFKA_CONSUMER_GROUP and REDIS_KEY_PREFIX keep a run apart from other data.
set -euo pipefail

BIN=${BIN:-bin/embedpipe}
ADDR=${EMB_PIPELINE_ADDR:-127.0.0.1:9090}
export EMB_PIPELINE_ADDR=$ADDR LOG_FORMAT=${LOG_FORMAT:-text}
WORK=$(mktemp -d)

records_done() {
  curl -fsS "http://$ADDR/metrics" 2>/dev/null |
    awk '/^emb_pipeline_records_total\{/ {s += $2} END {printf "%d\n", s}'
}

metric() {
  curl -fsS "http://$ADDR/metrics" 2>/dev/null |
    awk -v m="$1" '$1 ~ "^"m {s += $2} END {printf "%d\n", s}'
}

start_pipeline() {
  "$BIN" pipeline > "$1" 2>&1 &
  PID=$!
  for _ in $(seq 1 60); do
    curl -fsS "http://$ADDR/healthz" > /dev/null 2>&1 && return 0
    sleep 0.5
  done
  echo "pipeline did not start"; cat "$1"; return 1
}

stop_pipeline() {
  kill -TERM "$PID"
  if ! wait "$PID"; then echo "pipeline exited with an error"; cat "$1"; return 1; fi
}

if [ -n "${DB_SCHEMA:-}" ]; then
  psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -qc "CREATE SCHEMA IF NOT EXISTS \"$DB_SCHEMA\""
fi
"$BIN" migrate
"$BIN" topics
"$BIN" generate --seed 7 --tickets 400 --kafka | tee "$WORK/stream.json"
events=$(jq '.events' "$WORK/stream.json")
poison=$(jq '.poison' "$WORK/stream.json")

start_pipeline "$WORK/pipeline-1.log"
for i in $(seq 1 180); do
  done_n=$(records_done)
  [ "$done_n" -ge "$events" ] && break
  [ "$i" -eq 180 ] && { echo "only $done_n of $events records done"; cat "$WORK/pipeline-1.log"; exit 1; }
  sleep 1
done
dlq=$(metric emb_dead_letters_total)
echo "records done: $done_n of $events; dead letters: $dlq (poison planted: $poison)"
curl -fsS "http://$ADDR/metrics" | grep -E '^emb_(pipeline_records_total|dead_letters_total|offset_commits_total)' || true
stop_pipeline "$WORK/pipeline-1.log"
[ "$dlq" -eq "$poison" ] || { echo "expected $poison dead letters, got $dlq"; exit 1; }

# A second member of the same group: everything was committed, so nothing is redelivered.
start_pipeline "$WORK/pipeline-2.log"
sleep 8
again=$(records_done)
stop_pipeline "$WORK/pipeline-2.log"
echo "records redelivered after a clean stop: $again"
[ "$again" -eq 0 ] || { echo "expected no redelivery"; exit 1; }

"$BIN" eval --use-store --json "$WORK/eval.json" \
  --min-similar-hit5 0.9 --min-similar-p5 0.8 --min-article-hit1 0.9 > /dev/null
jq '{similar_tickets: .similar_tickets.system, article_suggestions: .article_suggestions.system}' "$WORK/eval.json"
