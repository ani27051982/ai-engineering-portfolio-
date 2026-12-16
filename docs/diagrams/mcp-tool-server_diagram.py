import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f
g=D(1800,1890,"MCP Tool Server: scoped, rate limited, audited tools","TypeScript • MCP SDK • Streamable HTTP and stdio • zod • PostgreSQL • Redis • Kafka • one tools/call, from AI client to audited result")
g.band("Request path",140,320,0); g.band("Policy pipeline",340,560,1); g.band("Tools and synthetic data",580,780,0)
g.band("Data stores (DATABASE_URL, REDIS_URL)",800,1040,1)
g.band("",1060,1465,0); g.d.text((80,1068),"Kafka (KAFKA_ENABLED)",font=f(18,True),fill=(75,85,99))
g.band("Deployment",1485,1630,1)
Y0,Y1=170,305
g.box(40,Y0,330,Y1,"AI client",["MCP SDK client or","desktop app; sends","Bearer API key"],'gray')
g.box(390,Y0,760,Y1,"Auth at /mcp",["SHA-256 of the key, looked","up in Postgres (cached in","Redis) or the clients file"],'blue',w=4,step=1)
g.box(820,Y0,1190,Y1,"Per-client MCP server",["stateless, built per request;","tools/list shows only the","tools the client may use"],'blue',step=2)
g.box(1250,Y0,1760,Y1,"Result",["structuredContent and text, or","isError with a code: denied,","rate_limited, invalid, error"],'green',w=4)
g.arrow([(330,237),(388,237)]); g.arrow([(760,237),(818,237)])
Y0,Y1=380,535
g.box(40,Y0,360,Y1,"Authorize",["scope and allowlist;","hidden and unknown tools","get the same answer"],'red',step=3)
g.box(400,Y0,720,Y1,"Rate limit",["token buckets in Redis,","one Lua script, shared","by every replica"],'amber',step=4)
g.box(760,Y0,1080,Y1,"Validate input",["zod: strict objects,","enums, lengths, ranges"],'purp',step=5)
g.box(1120,Y0,1440,Y1,"Run tool",["read tools, ticket write","(dry run by default),","AI incident summary"],'teal',step=6)
g.box(1480,Y0,1760,Y1,"Check output",["output schema and","32 KB size cap"],'green',step=7)
g.arrow([(1005,305),(1005,330),(240,330),(240,378)],"tools/call",(1017,306))
for x in (360,720,1080,1440): g.arrow([(x,457),(x+38,457)])
g.arrow([(1620,380),(1620,307)],"result",(1632,330))
Y0,Y1=615,765
g.box(90,Y0,450,Y1,"Read tools",["search_runbooks","get_service_status","query_metrics (seeded)"],'teal')
g.box(510,Y0,900,Y1,"Write tool",["create_incident_ticket: dry","run by default; with Kafka","a real ticket is queued"],'amber')
g.box(960,Y0,1350,Y1,"summarize_incident",["timeline to impact, cause,","next steps; the model's","JSON is zod validated"],'purp')
g.box(1410,Y0,1760,Y1,"LLM adapter",["stub stand-in by default;","OpenAI or Anthropic over","plain fetch when keys set"],'purp',w=4)
g.arrow([(1280,535),(1280,570),(330,570),(330,613)]); g.arrow([(705,570),(705,613)]); g.arrow([(1155,570),(1155,613)])
g.arrow([(1350,690),(1408,690)])
# Data stores
Y0,Y1=835,1025
g.box(90,Y0,600,Y1,"PostgreSQL (pgvector image)",["clients: key digest, scopes, revoked","audit_log: append-only hash chain,","gapless seq, link check in a trigger","incident_tickets, ticket_requests","(unique request_id), verifier state"],'blue',w=4,step=8)
g.box(650,Y0,900,Y1,"Redis",["token buckets","client cache 60 s","ticket dedupe","SET NX EX"],'red')
g.box(960,Y0,1350,Y1,"verify-audit",["file or --db: same chain","check, plus each client's","chain and the head row;","exit 1 on tampering"],'amber')
g.box(1410,Y0,1760,Y1,"/health and /metrics",["audit head hash, store","status; /livez for liveness;","Prometheus counters"],'gray')
g.arrow([(40,520),(12,520),(12,930),(88,930)],dash=True); g.arrow([(12,930),(12,1360),(88,1360)],dash=True); g.d.text((72,537),"every call, every outcome",font=f(18),fill=(75,85,99))
g.arrow([(600,930),(648,930)],both=True)
# Kafka band, row A: asynchronous tickets
Y0,Y1=1095,1235
g.box(90,Y0,450,Y1,"mcp.incident-commands",["incident.requested,","key = service name;","awaited, acks=all"],'teal')
g.box(510,Y0,900,Y1,"Ticket worker",["Redis dedupe, then insert","in Postgres: unique","request_id, retry, DLQ"],'blue',w=4)
g.box(960,Y0,1350,Y1,"mcp.incident-events",["incident.created or","incident.failed,","key = service name"],'teal')
g.box(1410,Y0,1760,Y1,"get_ticket_request",["each replica reads both","topics: queued, created,","failed (own group)"],'green')
for x in (450,900,1350): g.arrow([(x,1165),(x+58,1165)])
g.arrow([(900,735),(930,735),(930,1047),(400,1047),(400,1093)])
g.d.text((940,782),"dry_run false",font=f(16),fill=(75,85,99))
# Kafka band, row B: audit events and verification
Y0,Y1=1290,1430
g.box(90,Y0,450,Y1,"mcp.tool-calls",["tool.called, key = client id;","hash chain + client_seq;","buffered, never blocks"],'teal')
g.box(510,Y0,900,Y1,"Audit verifier",["per-client chain check;","chain heads and usage","counts in Postgres"],'red',w=4)
g.box(960,Y0,1350,Y1,"mcp.alerts",["audit.alert: hash_mismatch,","chain_broken, chain_gap,","repeated_denials"],'amber')
g.box(1410,Y0,1760,Y1,"Dead-letter topics",["poison or failed records","with origin and error","headers; then committed"],'gray')
for x in (450,900): g.arrow([(x,1360),(x+58,1360)])
g.arrow([(800,1430),(800,1450),(1585,1450),(1585,1432)])
g.arrow([(840,1235),(840,1263),(1585,1263),(1585,1288)])
g.d.text((1000,1432),"unparseable",font=f(16),fill=(75,85,99))
g.d.text((1000,1241),"failed after retries",font=f(16),fill=(75,85,99))
# Deployment
Y0,Y1=1515,1620
g.box(90,Y0,600,Y1,"Docker image",["multi-stage, non-root, HEALTHCHECK;","one image runs all processes"],'gray')
g.box(650,Y0,1160,Y1,"docker compose",["Postgres, Redis, Kafka, db-init,","server, verifier, ticket worker"],'gray')
g.box(1210,Y0,1760,Y1,"Kubernetes (kustomize)",["base: 3 Deployments, HPA, PDBs;","local overlay: Postgres, Redis, Kafka"],'gray')
g.foot(1650,"1 authenticate  •  2 per-client server  •  3 authorize  •  4 rate limit  •  5 validate  •  6 run  •  7 check output  •  8 audit",
       "Without DATABASE_URL and REDIS_URL: clients file, JSON Lines audit log, in-memory buckets  •  Redis is a fast path with fallbacks",
       "Every tool call is authorized, rate limited across replicas, validated, audited in one chain and verifiable",
       "Synthetic data for a fictional carrier. Runs offline by default. 103 offline tests; 24 more run against real Postgres, Redis and Kafka.")
g.save(sys.argv[1])
