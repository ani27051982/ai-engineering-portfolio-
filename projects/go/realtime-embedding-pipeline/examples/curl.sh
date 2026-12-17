#!/bin/sh

# Author: Animesh Kumar Dubey

# Walks through the query API. Start it first, either in memory with the synthetic
# stream flowing through an in-process pipeline:
#   make run                         (EMB_API_KEYS=dev-key-0001=demo,... embedpipe serve --demo)
# or the whole stack:
#   docker compose up --build
set -eu
API=${API:-http://localhost:8080}
KEY=${KEY:-dev-key-0001}
here=$(dirname "$0")

echo "== readiness"
curl -fsS "$API/readyz"; echo

echo "== live pipeline stats: throughput, lag percentiles, counters"
curl -fsS -H "X-API-Key: $KEY" "$API/v1/stats" |
  jq '{instances: .pipeline.instances, throughput: .pipeline.throughput, lag: .pipeline.lag,
       enrichment_failure_rate: .pipeline.enrichment_failure_rate, index: .index}'

echo "== semantic search with filters"
curl -fsS -H "X-API-Key: $KEY" -H 'Content-Type: application/json' \
  -d @"$here/search.json" "$API/v1/search" | jq '.hits[] | {entity_id, title, score}'

ticket=$(curl -fsS -H "X-API-Key: $KEY" "$API/v1/entities?kind=ticket&limit=1" | jq -r '.entities[0].entity_id')
echo "== ticket $ticket: similar tickets"
curl -fsS -H "X-API-Key: $KEY" "$API/v1/tickets/$ticket/similar?k=3" | jq '.hits[] | {entity_id, title, score}'

echo "== ticket $ticket: suggested articles with a cited answer"
curl -fsS -H "X-API-Key: $KEY" "$API/v1/tickets/$ticket/suggestions?k=2" | jq '{answer: .answer.text, citations: .answer.citations}'

echo "== ticket $ticket: version history"
curl -fsS -H "X-API-Key: $KEY" "$API/v1/entities/$ticket/history" | jq '.versions[] | {version, op, status, lag_ms}'

echo "== suggestions for a ticket that is not indexed"
curl -fsS -H "X-API-Key: $KEY" -H 'Content-Type: application/json' \
  -d @"$here/suggest.json" "$API/v1/suggest" | jq '.answer'

echo "== dead letters"
curl -fsS -H "X-API-Key: $KEY" "$API/v1/dlq?limit=5" | jq '.dead_letters[] | {reason, stage, error_message, offset}'
