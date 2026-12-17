#!/usr/bin/env sh

# Author: Animesh Kumar Dubey

# Walks through the HTTP API against a local server.
#   make run                       # in-memory, corpus loaded as tenant "demo"
#   docker compose up --build      # or the full stack (Kafka ingestion)
#   sh examples/curl.sh
set -eu
BASE=${BASE:-http://localhost:8080}
KEY=${KEY:-dev-key-0001}
DIR=$(dirname "$0")
H="X-API-Key: $KEY"

echo "== health"
curl -fsS "$BASE/healthz"; echo
curl -fsS "$BASE/readyz"; echo

echo "== submit a document (202 queued in kafka mode, 201 indexed in sync mode)"
curl -sS -H "$H" -H 'Content-Type: application/json' --data @"$DIR/submit-document.json" "$BASE/v1/documents"; echo

echo "== read it back (status moves queued -> indexed once the worker has run)"
sleep 1
curl -fsS -H "$H" "$BASE/v1/documents/pol-desk-booking"; echo

echo "== hybrid search with MMR"
curl -fsS -H "$H" -H 'Content-Type: application/json' --data @"$DIR/search.json" "$BASE/v1/search"; echo

echo "== ask, JSON answer (look at X-Cache on a repeat)"
curl -fsS -D - -o /dev/null -H "$H" -H 'Content-Type: application/json' --data @"$DIR/ask.json" "$BASE/v1/ask" | grep -i '^x-'
curl -fsS -H "$H" -H 'Content-Type: application/json' --data @"$DIR/ask.json" "$BASE/v1/ask"; echo

echo "== ask with a metadata filter"
curl -fsS -H "$H" -H 'Content-Type: application/json' --data @"$DIR/ask-filtered.json" "$BASE/v1/ask"; echo

echo "== ask, streamed as server-sent events"
curl -fsSN -H "$H" -H 'Content-Type: application/json' --data @"$DIR/ask.json" "$BASE/v1/ask/stream"

echo "== a question the corpus cannot answer is refused"
curl -fsS -H "$H" -H 'Content-Type: application/json' \
  --data '{"question":"What is the CEO'"'"'s favourite colour?"}' "$BASE/v1/ask"; echo

echo "== another tenant cannot see demo's documents"
curl -sS -H "X-API-Key: dev-key-0002" "$BASE/v1/documents/pol-desk-booking"; echo

echo "== stats and delete"
curl -fsS -H "$H" "$BASE/v1/stats"; echo
curl -sS -o /dev/null -w '%{http_code}\n' -X DELETE -H "$H" "$BASE/v1/documents/pol-desk-booking"
