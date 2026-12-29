# Draws the architecture diagram PNG for the MCP tool server, admin UI band
# included.
#
# Author: Animesh Kumar Dubey

import sys; from PIL import Image, ImageDraw; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f
g=D(1800,2146,"MCP Tool Server: scoped, rate limited, audited tools","TypeScript • MCP SDK • Streamable HTTP and stdio • zod • PostgreSQL • Redis • Kafka • React admin UI • one tools/call, client to audited result")

# The web UI band sits on top; every band of the original drawing moves down by O.
O=200
class _Down:
    """Draws on g with every y coordinate moved down by o."""
    def __init__(s,g,o): s.g,s.o=g,o
    def band(s,n,y0,y1,i): s.g.band(n,y0+s.o,y1+s.o,i)
    def box(s,x0,y0,x1,y1,*a,**k): s.g.box(x0,y0+s.o,x1,y1+s.o,*a,**k)
    def arrow(s,pts,label=None,lp=None,**k): s.g.arrow([(x,y+s.o) for x,y in pts],label,(lp[0],lp[1]+s.o) if lp else None,**k)
    def text(s,xy,*a,**k): s.g.d.text((xy[0],xy[1]+s.o),*a,**k)
    def foot(s,y,*a): s.g.foot(y+s.o,*a)
h=_Down(g,O)

g.band("Web UI (frontend/): React app served by unprivileged nginx; one origin, so the API needs no CORS",140,320,1)
Y0,Y1=170,305
g.box(40,Y0,520,Y1,"MCP Admin UI",["React 19, Vite, TanStack Query; clients,","tool catalog, playground, audit log","with chain check, rate-limit levels"],'blue',w=4)
g.box(580,Y0,1010,Y1,"nginx (UI container)",["serves the build; proxies only admin,","mcp and health under /api; keys stay","in the browser tab's sessionStorage"],'gray')
g.box(1100,Y0,1760,Y1,"Read-only admin API (/admin)",["clients, tools, audit, audit/verify,","rate-limits; needs the admin key (digest","in ADMIN_KEY_SHA256); off when unset"],'green')
g.arrow([(520,237),(578,237)],"/api",(527,205))
g.arrow([(1010,237),(1098,237)],"/admin",(1022,205))

h.band("Request path",140,320,0); h.band("Policy pipeline",340,560,1); h.band("",580,780,0); h.text((68,588),"Tools and synthetic data",font=f(18,True),fill=(75,85,99))
h.band("Data stores (DATABASE_URL, REDIS_URL)",830,1070,1)
h.band("",1090,1495,0); h.text((80,1098),"Kafka (KAFKA_ENABLED)",font=f(18,True),fill=(75,85,99))
h.band("Deployment",1530,1702,1)
Y0,Y1=170,305
h.box(40,Y0,330,Y1,"AI client",["MCP SDK client or","desktop app; sends","Bearer API key"],'gray')
h.box(390,Y0,760,Y1,"Auth at /mcp",["SHA-256 of the key, looked","up in Postgres (cached in","Redis) or the clients file"],'blue',w=4,step=1)
h.box(820,Y0,1190,Y1,"Per-client MCP server",["stateless, built per request;","tools/list shows only the","tools the client may use"],'blue',step=2)
h.box(1250,Y0,1760,Y1,"Result",["structuredContent and text, or","isError with a code: denied,","rate_limited, invalid, error"],'green',w=4)
h.arrow([(330,237),(388,237)]); h.arrow([(760,237),(818,237)])
Y0,Y1=380,535
h.box(40,Y0,360,Y1,"Rate limit",["token buckets in Redis,","one Lua script, shared","by every replica"],'amber',step=3)
h.box(400,Y0,720,Y1,"Authorize",["scope and allowlist;","hidden and unknown tools","get the same answer"],'red',step=4)
h.box(760,Y0,1080,Y1,"Validate input",["zod: strict objects,","enums, lengths, ranges"],'purp',step=5)
h.box(1120,Y0,1440,Y1,"Run tool",["read tools, ticket write","(dry run by default),","AI incident summary"],'teal',step=6)
h.box(1480,Y0,1760,Y1,"Check output",["output schema and","32 KB size cap"],'green',step=7)
h.arrow([(1005,305),(1005,330),(240,330),(240,378)],"tools/call",(1017,306))
for x in (360,720,1080,1440): h.arrow([(x,457),(x+38,457)])
h.arrow([(1620,380),(1620,307)],"result",(1632,330))
Y0,Y1=615,765
h.box(90,Y0,450,Y1,"Read tools",["search_runbooks","get_service_status","query_metrics (seeded)"],'teal')
h.box(510,Y0,900,Y1,"Write tool",["create_incident_ticket: dry","run by default; with Kafka","a real ticket is queued"],'amber')
h.box(960,Y0,1350,Y1,"summarize_incident",["timeline to impact, cause,","next steps; the model's","JSON is zod validated"],'purp')
h.box(1410,Y0,1760,Y1,"LLM adapter",["stub stand-in by default;","OpenAI or Anthropic over","plain fetch when keys set"],'purp',w=4)
h.arrow([(1280,535),(1280,570),(330,570),(330,613)]); h.arrow([(705,570),(705,613)]); h.arrow([(1155,570),(1155,613)])
h.arrow([(1350,690),(1408,690)])
# Data stores
Y0,Y1=865,1055
h.box(90,Y0,600,Y1,"PostgreSQL (pgvector image)",["clients: key digest, scopes, revoked","audit_log: append-only hash chain,","gapless seq, link check in a trigger","incident_tickets, ticket_requests","(unique request_id), verifier state"],'blue',w=4,step=8)
h.box(650,Y0,900,Y1,"Redis",["token buckets","client cache 60 s","ticket dedupe","SET NX EX"],'red')
h.box(960,Y0,1350,Y1,"verify-audit",["file or --db: same chain","check, plus each client's","chain and the head row;","exit 1 on tampering"],'amber')
h.box(1410,Y0,1760,Y1,"/health and /metrics",["audit head hash, store","status; /livez for liveness;","Prometheus counters"],'gray')
h.arrow([(40,520),(12,520),(12,960),(88,960)],dash=True); h.arrow([(12,960),(12,1390),(88,1390)],dash=True); h.text((72,537),"every call, every outcome",font=f(18),fill=(75,85,99))
h.arrow([(600,960),(648,960)],both=True)
# verify-audit --db reads audit_log; /health reads the audit head and the client count
h.arrow([(1155,865),(1155,812),(560,812),(560,863)],"read the audit chain",(1163,789))
h.arrow([(1585,865),(1585,812),(560,812),(560,863)],"audit head, client count",(1370,789))
# rate limit buckets in Redis
h.arrow([(56,535),(56,797),(775,797),(775,863)],both=True)
# Kafka band, row A: asynchronous tickets
Y0,Y1=1125,1265
h.box(90,Y0,450,Y1,"mcp.incident-commands",["incident.requested,","key = service name;","awaited, acks=all"],'teal')
h.box(510,Y0,900,Y1,"Ticket worker",["Redis dedupe, then insert","in Postgres: unique","request_id, retry, DLQ"],'blue',w=4)
h.box(960,Y0,1350,Y1,"mcp.incident-events",["incident.created or","incident.failed,","key = service name"],'teal')
h.box(1410,Y0,1760,Y1,"get_ticket_request",["each replica reads both","topics: queued, created,","failed (own group)"],'green')
for x in (450,900,1350): h.arrow([(x,1195),(x+58,1195)])
h.arrow([(900,735),(930,735),(930,1077),(400,1077),(400,1123)])
h.text((940,787),"dry_run false",font=f(16),fill=(75,85,99))
# the worker and the verifier keep their state in the stores
h.arrow([(560,1125),(560,1057)],both=True); h.arrow([(760,1125),(760,1057)],both=True)
# Kafka band, row B: audit events and verification
Y0,Y1=1320,1460
h.box(90,Y0,450,Y1,"mcp.tool-calls",["tool.called, key = client id;","hash chain + client_seq;","buffered, never blocks"],'teal')
h.box(510,Y0,900,Y1,"Audit verifier",["per-client chain check; waits","for late events; heads and","usage counts in Postgres"],'red',w=4)
h.box(960,Y0,1350,Y1,"mcp.alerts",["audit.alert: hash_mismatch,","chain_broken, chain_gap,","repeated_denials"],'amber')
h.box(1410,Y0,1760,Y1,"Dead-letter topics",["poison or failed records","with origin and error","headers; then committed"],'gray')
for x in (450,900): h.arrow([(x,1390),(x+58,1390)])
h.arrow([(510,1345),(480,1345),(480,1057)],both=True)
h.arrow([(800,1460),(800,1485),(1585,1485),(1585,1462)])
h.arrow([(840,1265),(840,1293),(1585,1293),(1585,1318)])
h.text((1000,1462),"unparseable",font=f(16),fill=(75,85,99))
h.text((1000,1271),"failed after retries",font=f(16),fill=(75,85,99))
# Deployment
Y0,Y1=1560,1665
h.box(90,Y0,600,Y1,"Docker image",["server image runs all processes;","UI image: nginx, non-root, port 8080"],'gray')
h.box(650,Y0,1160,Y1,"docker compose",["Postgres, Redis, Kafka, db-init, server,","verifier, ticket worker, ui"],'gray')
h.box(1210,Y0,1760,Y1,"Kubernetes (kustomize)",["base: 4 Deployments with the UI, HPA,","PDBs; local overlay adds the stores"],'gray')
h.arrow([(600,1612),(648,1612)],dash=True); h.text((604,1583),"image",font=f(14),fill=(75,85,99))
h.arrow([(345,1665),(345,1688),(1485,1688),(1485,1667)],dash=True); h.text((1497,1671),"image",font=f(16),fill=(75,85,99))
# compose starts the verifier (and the rest of the stack)
h.arrow([(700,1560),(700,1462)],"runs",(712,1503),dash=True)
h.foot(1720,"1 authenticate  •  2 per-client server  •  3 rate limit  •  4 authorize  •  5 validate  •  6 run  •  7 check output  •  8 audit",
       "Without DATABASE_URL and REDIS_URL: clients file, JSON Lines audit log, in-memory buckets  •  Redis is a fast path with fallbacks",
       "Every tool call is rate limited across replicas, authorized, validated, audited in one chain and verifiable",
       "Synthetic data for a fictional carrier. Runs offline by default. 194 offline tests; 41 more run against real Postgres, Redis and Kafka; 41 UI tests.")
# Drawn last so the bands below do not cover it: the playground calls tools through /mcp.
g.arrow([(680,305),(680,368)],"playground: POST /mcp",(692,318))
g.key([('blue',"UI, authentication, per-client server, ticket worker, Postgres"),('red',"authorization, audit verifier, Redis"),
       ('amber',"rate limit, write tool, audit check and alerts"),('purp',"input check, AI summary, LLM"),('teal',"running tools, read tools, Kafka topics"),
       ('green',"admin API, output check, results, ticket status"),('gray',"client, nginx, health, dead letters, deployment"),('band',"layer")],
      [('solid',"request, data or event"),('both',"read and write: buckets, cached client records, tickets, verifier state"),('dash',"audit of every call; deployment (image, what it runs)")])
# The Kubernetes base has four Deployments (UI, server, verifier, ticket worker): lines in added white space.
im=Image.new('RGB',(g.img.width+80,g.img.height),'white'); im.paste(g.img,(0,0)); g.img=im; g.d=ImageDraw.Draw(im)
g.arrow([(1760,1812),(1812,1812),(1812,230),(1782,230)],"runs",(1822,1150),dash=True)
for y in (430,650,890,1495): g.arrow([(1812,y),(1782,y)],dash=True)
g.save(sys.argv[1])
