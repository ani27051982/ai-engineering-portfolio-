import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from dlib import D, C, f, ink, quiet

W, H = 1800, 1490
g = D(W, H, "Multi-Tenant LLM Gateway: request, usage pipeline, stores",
      "Java 21 • Spring Boot 3.4 • PostgreSQL 16 + pgvector • Redis 7 • Kafka 3.9 • one POST /v1/chat call, step by step")
d = g.d
for i, (n, y0, y1) in enumerate([("API process (llm-gateway): request path", 140, 320),
                                   ("API process: model path", 340, 560),
                                   ("Providers, tools, Kafka", 580, 820),
                                   ("Billing worker (llm-gateway-billing) and stores", 840, 1110),
                                   ("Deployment", 1130, 1230)]):
    g.band(n, y0, y1, i)

# Row A: request path, left to right
Y0, Y1 = 170, 305
g.box(40, Y0, 310, Y1, "Client app", ["POST /v1/chat", "X-Api-Key header"], 'gray')
g.box(370, Y0, 680, Y1, "Audit", ["request id, timer,", "records rejects too"], 'amber', step=1)
g.box(740, Y0, 1050, Y1, "Tenant auth", ["SHA-256 key hash", "lookup, 401 if unknown"], 'red', step=2)
g.box(1110, Y0, 1420, Y1, "Tenant policy", ["allow lists: 403;", "shared token bucket: 429"], 'red', step=3)
g.box(1480, Y0, 1760, Y1, "Response cache", ["shared, 5 min TTL,", "tenant+model+prompt"], 'teal', step=4)
for x0, x1 in [(310, 368), (680, 738), (1050, 1108), (1420, 1478)]:
    g.arrow([(x0, 237), (x1, 237)])

# Row B: model path, right to left
Y0, Y1 = 380, 535
g.box(1480, Y0, 1760, Y1, "RAG augmenter", ["pgvector HNSW search,", "tenant_id in every", "query"], 'purp', step=5)
g.box(1110, Y0, 1420, Y1, "Token budget", ["atomic reserve of the", "prompt estimate,", "settled after: else 429"], 'red', step=6)
g.box(740, Y0, 1050, Y1, "Model router", ["logical model: fast/smart", "ordered fallback,", "timeout per attempt"], 'blue', w=4, step=7)
g.box(370, Y0, 680, Y1, "Usage event", ["bounded queue, async:", "the request never", "waits for the broker"], 'amber', step=9)
g.box(40, Y0, 310, Y1, "Response", ["answer, provider,", "attempts, usage,", "sources"], 'green', w=4)
g.arrow([(1620, 305), (1620, 378)], "miss", (1632, 322))
for x0, x1 in [(1480, 1422), (1110, 1052), (740, 682), (370, 312)]:
    g.arrow([(x0, 457), (x1, 457)])
g.arrow([(1500, 305), (1500, 345), (295, 345), (295, 378)], "cache hit: answer returned at once, no tokens spent", (640, 318))

# Row C: Kafka topic, providers, tool loop
Y0, Y1 = 620, 800
g.box(40, Y0, 380, Y1, "Kafka: gateway.usage", ["3 partitions,", "key = tenant id,", "acks=all, idempotent,", "JSON Schema v1"], 'green', w=4)
d.rounded_rectangle((440, Y0, 1420, Y1), radius=16, outline=C['blue'][0], fill=(248, 250, 255), width=3)
d.text((458, Y0 + 12), "LLM providers (plain RestClient adapters)", font=f(23, True), fill=ink)
for i, (n, l1, l2) in enumerate([("OpenAI", "on when", "key is set"), ("Anthropic", "on when", "key is set"),
                                 ("Echo", "offline", "default"), ("Failing", "fallback", "demo")]):
    x0 = 460 + i * 238
    g.box(x0, Y0 + 56, x0 + 220, Y1 - 14, n, [l1, l2], 'blue', w=2)
g.box(1480, Y0, 1760, Y1, "Tool loop", ["model replies", "/tool name args;", "calculator, time;", "bounded rounds"], 'amber', step=8)
g.arrow([(895, 535), (895, 618)], "try in order", (907, 556))
g.arrow([(1030, 535), (1030, 575), (1620, 575), (1620, 618)], "run tool, feed result back", (1250, 547), both=True)
g.arrow([(420, 535), (420, 575), (330, 575), (330, 618)], "one per request", (440, 547))

# Row D: billing worker and stores
Y0, Y1 = 880, 1090
g.box(40, Y0, 380, Y1, "Dead-letter topic", ["gateway.usage.DLT", "poison: no retry;", "else 3 retries, 200 ms", "to 2 s; headers: error,", "original offset"], 'red')
g.box(440, Y0, 800, Y1, "Billing worker", ["group gateway-billing", "validates schema v1,", "one DB transaction,", "dedupe on request id,", "ack after commit"], 'green', w=4)
g.box(860, Y0, 1300, Y1, "PostgreSQL + pgvector", ["tenants, policies, key hashes", "(step 2); audit, ledger,", "daily totals; RAG chunks", "vector(512), HNSW (step 5);", "Flyway V1 to V3"], 'purp', w=4)
g.box(1360, Y0, 1760, Y1, "Redis (DB 1, gw:)", ["token bucket Lua (step 3)", "cache with TTL (step 4)", "budget reserve Lua (step 6)", "down: local limiter, cache", "miss, budget fails open"], 'teal', w=4)
g.arrow([(300, 800), (300, 840), (620, 840), (620, 878)], "consume", (470, 812))
g.arrow([(440, 985), (382, 985)], dash=True)
g.arrow([(800, 985), (858, 985)])

# Deployment band
d.text((40, 1162), "Docker: one multi-stage image (JRE, non-root, HEALTHCHECK) runs both roles. Compose: gateway, billing, pgvector/pgvector:pg16,",
       font=f(19), fill=ink)
d.text((40, 1192), "redis:7-alpine, apache/kafka:3.9.0 (KRaft) + topic init.  Kubernetes (kustomize): two Deployments, HPA and PDB; kind overlay adds StatefulSets.",
       font=f(19), fill=ink)

g.foot(1250,
       "1 audit  •  2 tenant auth  •  3 policy  •  4 cache  •  5 RAG  •  6 budget  •  7 route with fallback  •  8 tool loop  •  9 usage event",
       "Admin: audit, pipeline status, API key issue  •  GET /v1/usage  •  Liveness and readiness (Postgres only; Redis and Kafka outages degrade, not fail)",
       "Policy before spend; usage billed once: at-least-once delivery, idempotent writes keyed by request id",
       "Without DATABASE_URL, REDIS_URL or KAFKA_BOOTSTRAP_SERVERS it runs in memory. 77 offline tests; 13 integration tests against local Postgres, Redis, Kafka.")
g.save(sys.argv[1])
