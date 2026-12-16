import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D
g=D(1800,1260,"MCP Tool Server: scoped, rate limited, audited tools","TypeScript • MCP SDK • Streamable HTTP and stdio • zod • one tools/call, from AI client to audited result")
g.band("Request path",140,320,0); g.band("Policy pipeline",340,560,1); g.band("Tools and synthetic data",580,780,0); g.band("Audit, keys and operations",800,1005,1)
Y0,Y1=170,305
g.box(40,Y0,330,Y1,"AI client",["MCP SDK client or","desktop app; sends","Bearer API key"],'gray')
g.box(390,Y0,760,Y1,"Auth at /mcp",["SHA-256 of the key, constant","time compare; otherwise 401","before any MCP code runs"],'blue',w=4,step=1)
g.box(820,Y0,1190,Y1,"Per-client MCP server",["stateless, built per request;","tools/list shows only the","tools the client may use"],'blue',step=2)
g.box(1250,Y0,1760,Y1,"Result",["structuredContent and text, or","isError with a code: denied,","rate_limited, invalid, error"],'green',w=4)
g.arrow([(330,237),(388,237)]); g.arrow([(760,237),(818,237)])
Y0,Y1=380,535
g.box(40,Y0,360,Y1,"Authorize",["scope and allowlist;","hidden and unknown tools","get the same answer"],'red',step=3)
g.box(400,Y0,720,Y1,"Rate limit",["token bucket per client,","optional per tool;","returns retry_after_ms"],'amber',step=4)
g.box(760,Y0,1080,Y1,"Validate input",["zod: strict objects,","enums, lengths, ranges"],'purp',step=5)
g.box(1120,Y0,1440,Y1,"Run tool",["read tools, ticket write","(dry run by default),","AI incident summary"],'teal',step=6)
g.box(1480,Y0,1760,Y1,"Check output",["output schema and","32 KB size cap"],'green',step=7)
g.arrow([(1005,305),(1005,330),(240,330),(240,378)],"tools/call",(1017,306))
for x in (360,720,1080,1440): g.arrow([(x,457),(x+38,457)])
g.arrow([(1620,380),(1620,307)],"result",(1632,330))
Y0,Y1=615,765
g.box(90,Y0,450,Y1,"Read tools",["search_runbooks","get_service_status","query_metrics (seeded)"],'teal')
g.box(510,Y0,900,Y1,"Write tool",["create_incident_ticket:","dry_run defaults to true;","reporter email redacted"],'amber')
g.box(960,Y0,1350,Y1,"summarize_incident",["timeline to impact, cause,","next steps; the model's","JSON is zod validated"],'purp')
g.box(1410,Y0,1760,Y1,"LLM adapter",["stub stand-in by default;","OpenAI or Anthropic over","plain fetch when keys set"],'purp',w=4)
g.arrow([(1280,535),(1280,570),(330,570),(330,613)]); g.arrow([(705,570),(705,613)]); g.arrow([(1155,570),(1155,613)])
g.arrow([(1350,690),(1408,690)])
Y0,Y1=835,990
g.box(90,Y0,450,Y1,"Audit log",["JSON Lines, one per call;","prev_hash and SHA-256 hash;","sensitive args redacted"],'amber',w=4,step=8)
g.box(510,Y0,900,Y1,"verify-audit",["recomputes the chain,","reports the first bad line,","exits 1 on tampering"],'red')
g.box(960,Y0,1350,Y1,"Clients file",["SHA-256 key hashes, scopes,","rate limits; hash-key","script makes new keys"],'gray')
g.box(1410,Y0,1760,Y1,"/health and /metrics",["audit head hash;","Prometheus counters by","client, tool and outcome"],'gray')
g.arrow([(40,520),(27,520),(27,912),(88,912)],dash=True); g.d.text((72,537),"every call, every outcome",font=__import__('dlib').f(18),fill=(75,85,99))
g.arrow([(450,912),(508,912)])
g.foot(1030,"1 authenticate  •  2 per-client server  •  3 authorize  •  4 rate limit  •  5 validate  •  6 run  •  7 check output  •  8 audit",
       "Streamable HTTP at /mcp (stateless) and stdio (key from MCP_API_KEY)  •  runbooks as MCP resources  •  one prompt template",
       "Every tool call is authorized, rate limited, validated and written to a hash-chained audit log",
       "Synthetic data for a fictional carrier. Runs offline with a deterministic stand-in summariser. 51 automated tests.")
g.save(sys.argv[1])
