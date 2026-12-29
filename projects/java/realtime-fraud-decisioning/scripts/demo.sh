#!/usr/bin/env bash

# Author: Animesh Kumar Dubey

# Walks through the README examples against a freshly started service (demo profile).
#   make run                          # in one terminal: everything in memory
#   make docker-up                    # or: the whole stack, which the demo enters through its sign-in gateway
#   make run-platform                 # or: Postgres, Redis, Kafka and Keycloak (plus `make run-worker` for the consumers)
#   make demo                         # in another; BASE_URL=http://host:port to point elsewhere
set -euo pipefail

BASE="${BASE_URL:-http://localhost:8080}"
C=(curl -sS --noproxy '*')

# 401: it is up and wants a sign-in. The gateway of docker compose has the API under /api.
answer() { "${C[@]}" -o /dev/null -w '%{http_code}' "$1/v1/me" 2>/dev/null || true; }
[[ "$(answer "$BASE")" != 401 && "$(answer "$BASE/api")" == 401 ]] && BASE="$BASE/api"
if [[ "$(answer "$BASE")" == 401 ]]; then
  realm="${OIDC_ISSUER_URI:-http://localhost:8082/realms/fraud-decisioning}"
  token=$("${C[@]}" --fail "$realm/protocol/openid-connect/token" -d grant_type=client_credentials \
    -d client_id=demo-robot -d client_secret="${DEMO_ROBOT_SECRET:-local-demo-robot-secret}" \
    | sed -E 's/.*"access_token":"([^"]+)".*/\1/')
  C+=(-H "Authorization: Bearer $token")
fi

score() {
  "${C[@]}" -X POST "$BASE/v1/transactions/score" -H 'Content-Type: application/json' -d "$1"
  echo
}

step() { printf '\n== %s\n' "$1"; }

step "1. Ordinary purchase (APPROVE)"
score '{"transactionId":"tx-1001","accountId":"acct-42","amount":42.50,"currency":"USD","merchantCategory":"grocery","country":"US","deviceId":"dev-a","timestamp":"2026-12-01T14:05:00Z"}'

step "2. Same transactionId again (served from the idempotency store, header Idempotent-Replay: true)"
"${C[@]}" -i -X POST "$BASE/v1/transactions/score" -H 'Content-Type: application/json' \
  -d '{"transactionId":"tx-1001","accountId":"acct-42","amount":42.50,"currency":"USD","merchantCategory":"grocery","country":"US","deviceId":"dev-a","timestamp":"2026-12-01T14:05:00Z"}' \
  | grep -iE '^idempotent-replay|^\{'

step "3. Night time, new device, new country, electronics (REVIEW)"
score '{"transactionId":"tx-1002","accountId":"acct-42","amount":899.00,"currency":"USD","merchantCategory":"electronics","country":"GB","deviceId":"dev-b","timestamp":"2026-12-02T02:10:00Z"}'

step "4. Fifteen minutes later: gift cards, another device and country, velocity building (DECLINE)"
score '{"transactionId":"tx-1003","accountId":"acct-42","amount":300.00,"currency":"USD","merchantCategory":"gift_cards","country":"FR","deviceId":"dev-d","timestamp":"2026-12-02T02:25:00Z"}'

step "5. Hard rules: blocked country, then amount over the limit (DECLINE)"
score '{"transactionId":"tx-1004","accountId":"acct-77","amount":15.00,"currency":"USD","merchantCategory":"grocery","country":"KP","deviceId":"dev-x","timestamp":"2026-12-02T09:00:00Z"}'
score '{"transactionId":"tx-1005","accountId":"acct-77","amount":15000.00,"currency":"USD","merchantCategory":"travel","country":"US","deviceId":"dev-x","timestamp":"2026-12-02T09:05:00Z"}'

step "6. Manual review queue, then resolve the case"
"${C[@]}" "$BASE/v1/reviews?status=PENDING"; echo
"${C[@]}" -X POST "$BASE/v1/reviews/tx-1002/resolve" -H 'Content-Type: application/json' \
  -d '{"outcome":"DECLINE","note":"customer did not recognise the purchase"}'; echo

step "7. Fallback: make the model slow, then failing (demo profile only)"
"${C[@]}" -X PUT "$BASE/v1/admin/fault-injection" -H 'Content-Type: application/json' -d '{"mode":"SLOW"}'; echo
score '{"transactionId":"tx-2001","accountId":"acct-90","amount":2600.00,"currency":"USD","merchantCategory":"travel","country":"US","deviceId":"dev-q","timestamp":"2026-12-03T10:00:00Z"}'
"${C[@]}" -X PUT "$BASE/v1/admin/fault-injection" -H 'Content-Type: application/json' -d '{"mode":"ERROR"}'; echo
score '{"transactionId":"tx-2002","accountId":"acct-90","amount":30.00,"currency":"USD","merchantCategory":"restaurant","country":"US","deviceId":"dev-q","timestamp":"2026-12-03T12:00:00Z"}'
"${C[@]}" -X PUT "$BASE/v1/admin/fault-injection" -H 'Content-Type: application/json' -d '{"mode":"NONE"}'; echo

step "8. Feature state, replay (event log in memory, decisions table with Postgres), feature state again (identical)"
"${C[@]}" "$BASE/v1/admin/features/acct-42"; echo
"${C[@]}" -X POST "$BASE/v1/admin/replay"; echo
"${C[@]}" "$BASE/v1/admin/features/acct-42"; echo

step "9. Validation error"
score '{"transactionId":"tx-bad","accountId":"acct-1","amount":-5,"currency":"USD","merchantCategory":"grocery","country":"USA","deviceId":"d","timestamp":"2026-12-02T09:05:00Z"}'

step "10. Stats and health"
"${C[@]}" "$BASE/v1/stats"; echo
if [[ "$BASE" == */api ]]; then
  echo "(the gateway keeps /actuator for the inside)"
else
  "${C[@]}" "$BASE/actuator/health" | head -c 200; echo
fi
