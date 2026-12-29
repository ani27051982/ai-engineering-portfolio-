#!/usr/bin/env sh

# Author: Animesh Kumar Dubey

# Walks through the HTTP API against a local service (make run, or docker compose up).
#   BASE=http://localhost:8080 KEY=local-dev-key-change-me sh examples/requests.sh
# It can be run again: the collections it creates (notes, points) are dropped at the end.
# The key is ignored by a service without keys (make run).
set -eu
cd "$(dirname "$0")/.."
BASE=${BASE:-http://localhost:8080}
AUTH="Authorization: Bearer ${KEY:-local-dev-key-change-me}"
J="Content-Type: application/json"

curl -fsS "$BASE/readyz"; echo

# A text collection (embedded by the configured embedder) and two documents.
curl -fsS -X POST "$BASE/v1/collections" -H "$AUTH" -H "$J" \
  -d '{"name": "notes", "metric": "cosine", "m": 16, "ef_construction": 200, "ef_search": 64}'; echo
curl -fsS -X POST "$BASE/v1/collections/notes/documents" -H "$AUTH" -H "$J" -d @examples/documents.json; echo

# Search by text with a metadata filter, then ask with citations.
curl -fsS -X POST "$BASE/v1/collections/notes/search" -H "$AUTH" -H "$J" \
  -d '{"text": "how long are backups kept", "k": 3, "filter": {"eq": {"key": "team", "value": "storage"}}}'; echo
curl -fsS -X POST "$BASE/v1/collections/larkspur/ask" -H "$AUTH" -H "$J" \
  -d '{"question": "How long are automatic snapshots kept?"}'; echo

# The same question as server-sent events: retrieval, sentence..., done.
curl -fsSN -X POST "$BASE/v1/collections/larkspur/ask/stream" -H "$AUTH" -H "$J" \
  -d '{"question": "Which region do new projects use by default?"}'; echo

# A vector collection: explicit dimension, vectors supplied by the caller.
curl -fsS -X POST "$BASE/v1/collections" -H "$AUTH" -H "$J" -d '{"name": "points", "dimension": 3, "metric": "l2"}'; echo
curl -fsS -X POST "$BASE/v1/collections/points/vectors" -H "$AUTH" -H "$J" -d @examples/vectors.json; echo
curl -fsS -X POST "$BASE/v1/collections/points/search" -H "$AUTH" -H "$J" -d '{"vector": [0.1, 0.0, 0.9], "k": 2}'; echo

# Delete, snapshot, compact, drop.
curl -fsS -X DELETE "$BASE/v1/collections/points/documents/p2" -H "$AUTH" -o /dev/null -w '%{http_code}\n'
curl -fsS -X POST "$BASE/v1/collections/points/snapshot" -H "$AUTH"; echo
for name in points notes; do
  curl -fsS -X DELETE "$BASE/v1/collections/$name" -H "$AUTH" -o /dev/null -w '%{http_code}\n'
done
curl -fsS "$BASE/metrics" | grep '^vse_' | head -20
