import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D
g=D(1800,1300,"Order Saga with a Guarded AI Issue Agent","TypeScript • Fastify • node:sqlite • OpenTelemetry • zod • one order from POST /orders to shipment or compensation")
g.band("API, orders service and transactional outbox",140,320,0); g.band("Broker: at-least-once delivery",340,560,1); g.band("Services: own tables, messages only",580,780,0); g.band("Order issue agent",800,1005,1)
Y0,Y1=170,305
g.box(40,Y0,310,Y1,"Client",["POST /orders with","Idempotency-Key","and traceparent"],'gray')
g.box(370,Y0,800,Y1,"Orders service",["order, saga state and the","first command written in","one SQLite transaction"],'blue',w=4,step=1)
g.box(860,Y0,1230,Y1,"Outbox table",["unpublished events, each","with the W3C traceparent","of the span that wrote it"],'amber',step=2)
g.box(1290,Y0,1760,Y1,"Outbox relay",["polls, publishes, then marks;","a crash in between publishes","the same message id again"],'amber',step=3)
g.arrow([(310,237),(368,237)]); g.arrow([(800,237),(858,237)]); g.arrow([(1230,237),(1288,237)])
Y0,Y1=380,535
g.box(40,Y0,560,Y1,"Idempotent consumers",["skip message ids already in","processed_messages; state change","and outgoing events in one tx"],'teal',w=4,step=5)
g.box(620,Y0,1100,Y1,"Message queue (SQLite)",["visibility timeout, retry with","exponential backoff and jitter,","5 attempts, then dead letter"],'blue',step=4)
g.box(1160,Y0,1760,Y1,"Dead letters",["GET /dead-letters, replay once;","a dead command sends","StepDeadLettered to the saga"],'red')
g.arrow([(1525,305),(1525,350),(860,350),(860,378)],"publish",(1380,318))
g.arrow([(620,457),(562,457)]); g.arrow([(1100,457),(1158,457)])
Y0,Y1=615,765
g.box(40,Y0,410,Y1,"Inventory",["reserve all or nothing,","release when the","saga compensates"],'gray')
g.box(470,Y0,840,Y1,"Payments",["authorize, void;","simulated card processor"],'gray')
g.box(900,Y0,1270,Y1,"Shipping",["address check, label","and tracking number"],'gray')
g.box(1330,Y0,1760,Y1,"Saga orchestrator",["reserve, authorize, ship; on","cancel compensates in reverse:","void payment, release stock"],'blue',w=4,step=6)
g.arrow([(520,535),(520,613)],"deliver",(532,548))
g.arrow([(1270,690),(1328,690)])
Y0,Y1=835,990
g.box(40,Y0,410,Y1,"Issue opened",["payment declined, stock","shortage, bad address","or a customer note"],'amber',step=7)
g.box(470,Y0,840,Y1,"LLM call",["offline rule-based stand-in,","or OpenAI or Anthropic;","once per issue id (cached)"],'purp',step=8)
g.box(900,Y0,1270,Y1,"Guardrails in code",["zod schema, action allowlist,","refund and substitution","limits, confidence 0.7"],'red',w=4,step=9)
g.box(1330,Y0,1760,Y1,"Decision or review",["IssueDecided via the outbox;","escalations wait in","GET /reviews for a person"],'green',step=10)
g.arrow([(1430,765),(1430,790),(300,790),(300,833)],"ResolveIssue",(560,762))
g.arrow([(410,912),(468,912)]); g.arrow([(840,912),(898,912)]); g.arrow([(1270,912),(1328,912)])
g.arrow([(1660,835),(1660,767)],"action",(1574,795))
g.foot(1030,"1 order + saga  •  2 outbox  •  3 relay  •  4 queue  •  5 dedupe  •  6 saga step  •  7 issue  •  8 LLM  •  9 guardrails  •  10 decision or human review",
       "Spans for the request, relay, every consumer and the LLM call share one trace through traceparent headers  •  replies to the saga also go through the outbox",
       "Malformed or out-of-policy agent output becomes escalate_to_human; the saga only runs the action the guardrails allow",
       "Synthetic catalog of a fictional outdoor shop. Runs offline with the stand-in agent. 57 automated tests.")
g.save(sys.argv[1])
