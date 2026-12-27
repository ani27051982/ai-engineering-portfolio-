# Draws the architecture diagram PNG for the multi-tenant LLM gateway: request
# path, usage pipeline, stores.
#
# Author: Animesh Kumar Dubey

import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from dlib import D, C, f, ink, quiet

W, H = 1800, 1665
DY = 80  # the top band is 80 px taller than before, to hold the web console above the client app
D2, D3, D4, D5 = 110, 150, 174, 190  # offsets of the lower bands, with room for the lines between them
g = D(W, H, "Multi-Tenant LLM Gateway: request, usage pipeline, stores",
      "Java 21 • Spring Boot 3.4 • PostgreSQL 16 + pgvector • Redis 7 • Kafka 3.9 • one POST /v1/chat call, step by step")
d = g.d
for i, (n, y0, y1) in enumerate([("API process (llm-gateway): request path", 140, 320 + DY),
                                   ("API process: model path", 340 + D2, 560 + D2),
                                   ("Providers, tools, Kafka", 580 + D3, 820 + D3),
                                   ("Billing worker (llm-gateway-billing) and stores", 840 + D4, 1110 + D4),
                                   ("Deployment", 1130 + D5, 1230 + D5)]):
    g.band(n, y0, y1, i)

# Row A: request path, left to right
Y0, Y1 = 170 + DY, 305 + DY
g.box(40, 170, 310, 262, "Gateway Console", ["Angular + nginx"], 'blue')
g.box(40, 274, 310, Y1, "Client app", ["POST /v1/chat", "X-Api-Key header"], 'gray')
g.arrow([(310, 204), (525, 204), (525, Y0 - 2)], "HTTPS /api", (336, 176))
g.box(370, Y0, 680, Y1, "Audit", ["request id, timer,", "records rejects too"], 'amber', step=1)
g.box(740, Y0, 1050, Y1, "Tenant auth", ["SHA-256 key hash", "lookup, 401 if unknown"], 'red', step=2)
g.box(1110, Y0, 1420, Y1, "Tenant policy", ["allow lists: 403;", "shared token bucket: 429"], 'red', step=3)
g.box(1480, Y0, 1760, Y1, "Response cache", ["shared, 5 min TTL,", "tenant+model+prompt"], 'teal', step=4)
for x0, x1 in [(310, 368), (680, 738), (1050, 1108), (1420, 1478)]:
    g.arrow([(x0, 237 + DY + 20), (x1, 237 + DY + 20)])

# Row B: model path, right to left
Y0, Y1 = 380 + D2, 535 + D2
g.box(1480, Y0, 1760, Y1, "RAG augmenter", ["pgvector HNSW search,", "tenant_id in every", "query"], 'purp', step=5)
g.box(1110, Y0, 1404, Y1, "Token budget", ["atomic reserve of the", "prompt estimate,", "settled after: else 429"], 'red', step=6)
g.box(740, Y0, 1050, Y1, "Model router", ["logical model: fast/smart", "ordered fallback,", "timeout per attempt"], 'blue', w=4, step=7)
g.box(370, Y0, 680, Y1, "Usage event", ["bounded queue, async:", "the request never", "waits for the broker"], 'amber', step=9)
g.box(40, Y0, 310, Y1, "Response", ["answer, provider,", "attempts, usage,", "sources"], 'green', w=4)
for x0, x1 in [(1480, 1406), (1110, 1052), (740, 682), (370, 312)]:
    g.arrow([(x0, 457 + D2), (x1, 457 + D2)])

# Row C: Kafka topic, providers, tool loop
Y0, Y1 = 620 + D3, 800 + D3
g.box(40, Y0, 380, Y1, "Kafka: gateway.usage", ["3 partitions,", "key = tenant id,", "acks=all, idempotent,", "JSON Schema v1"], 'green', w=4)
d.rounded_rectangle((440, Y0, 1410, Y1), radius=16, outline=C['blue'][0], fill=(248, 250, 255), width=3)
d.text((458, Y0 + 12), "LLM providers (plain RestClient adapters)", font=f(23, True), fill=ink)
for i, (n, l1, l2) in enumerate([("OpenAI", "on when", "key is set"), ("Anthropic", "on when", "key is set"),
                                 ("Echo", "offline", "default"), ("Failing", "fallback", "demo")]):
    x0 = 460 + i * 238
    g.box(x0, Y0 + 56, x0 + 220, Y1 - 14, n, [l1, l2], 'blue', w=2)
g.box(1500, Y0, 1760, Y1, "Tool loop", ["model replies", "/tool name args;", "calculator, time;", "bounded rounds"], 'amber', step=8)

# Row D: billing worker and stores
Y0, Y1 = 880 + D4, 1090 + D4
g.box(40, Y0, 380, Y1, "Dead-letter topic", ["gateway.usage.DLT", "poison: no retry;", "bad row: 3 retries;", "database down: not sent", "here, retried until it is up"], 'red')
g.box(440, Y0, 800, Y1, "Billing worker", ["group gateway-billing", "validates schema v1,", "one DB transaction,", "dedupe on request id,", "ack after commit"], 'green', w=4)
g.box(860, Y0, 1300, Y1, "PostgreSQL + pgvector", ["tenants, policies, key hashes", "(step 2); audit, ledger,", "daily totals; RAG chunks", "vector(512), HNSW (step 5);", "Flyway V1 to V3"], 'purp', w=4)
g.box(1360, Y0, 1760, Y1, "Redis (DB 1, gw:)", ["token bucket Lua (step 3)", "cache with TTL (step 4)", "budget reserve Lua (step 6)", "down: local limiter, cache", "miss, budget fails open"], 'teal', w=4)
g.arrow([(440, 985 + D4), (382, 985 + D4)])
g.arrow([(800, 985 + D4), (858, 985 + D4)])

# Deployment band
d.text((40, 1162 + D5), "Docker: one JRE image (non-root, HEALTHCHECK) runs both roles; an nginx image (non-root) serves the console. Compose: gateway,",
       font=f(19), fill=ink)
d.text((40, 1192 + D5), "billing, console, pgvector, Redis 7, Kafka 3.9 (KRaft) + topic init.  Kubernetes (kustomize): API, worker and console Deployments, HPA, PDBs.",
       font=f(19), fill=ink)

g.foot(1250 + D5,
       "1 audit  •  2 tenant auth  •  3 policy  •  4 cache  •  5 RAG  •  6 budget  •  7 route with fallback  •  8 tool loop  •  9 usage event",
       "Admin: audit, pipeline status, API key issue  •  GET /v1/usage  •  Liveness and readiness (Postgres only; Redis and Kafka outages degrade, not fail)",
       "Policy before spend; usage billed once: at-least-once delivery, idempotent writes keyed by request id",
       "Without DATABASE_URL, REDIS_URL or KAFKA_BOOTSTRAP_SERVERS it runs in memory. 170 offline + 28 integration tests (Postgres, Redis, Kafka); 61 web UI tests.")
# Lines between the bands, drawn after every band so no band covers them
g.arrow([(1620, 385), (1620, 488)], "miss", (1632, 412))
g.arrow([(1500, 385), (1500, 436), (295, 436), (295, 488)],
        "cache hit: answer returned at once, no tokens spent", (640, 411))
# rate limit and token budget are Lua scripts in Redis; the response cache reads and writes it too
g.arrow([(1360, 385), (1360, 412), (1440, 412), (1440, 1052)], "rate limit, budget: Lua", (1452, 1022))
d.line([(1404, 620), (1440, 620)], fill=(120, 130, 145), width=4)
g.arrow([(1760, 337), (1790, 337), (1790, 1160), (1762, 1160)], "get, put", (1706, 986))
g.arrow([(1500, 645), (1500, 668), (1470, 668), (1470, 994), (1200, 994), (1200, 1052)], "vector search", (1212, 1020))
g.arrow([(895, 645), (895, 768)], "try in order", (907, 666))
g.arrow([(1030, 645), (1030, 696), (1630, 696), (1630, 768)], "run tool, feed result back", (1130, 670), both=True)
g.arrow([(420, 645), (420, 696), (330, 696), (330, 768)], "one per request", (432, 670))
g.arrow([(300, 950), (300, 994), (620, 994), (620, 1052)], "consume", (470, 968))
# Compose and Kubernetes run the API, the billing worker and the console
g.arrow([(620, 1320), (620, 1266)], "runs", (632, 1292), dash=True)
g.arrow([(20, 1370), (8, 1370), (8, 216), (38, 216)], dash=True)
g.arrow([(8, 412), (450, 412), (450, 387)], "runs", (330, 388), dash=True)
g.key([('gray', 'Client app'), ('blue', 'Web console, model router and LLM providers'), ('amber', 'Audit, usage event and tool loop'),
       ('red', 'Checks that can reject a request, and the dead-letter topic'), ('teal', 'Response cache and Redis'),
       ('purp', 'RAG and the database it searches'), ('green', 'Response, usage topic and billing worker'), ('band', 'A layer')],
      [('solid', 'A call or data, in the direction of the arrow'), ('both', 'Call and result, repeated'), ('dash', 'The deployment runs it')])
g.save(sys.argv[1])
