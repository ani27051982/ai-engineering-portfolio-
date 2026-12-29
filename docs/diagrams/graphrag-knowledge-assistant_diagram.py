# Draws the architecture diagram PNG for the GraphRAG knowledge assistant,
# Streamlit UI band included.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
# Drawn from projects/genai/graphrag-knowledge-assistant/docs/diagram-spec.md, plus the web UI band on top.
g=D(1800,1800,"GraphRAG Knowledge Assistant","Python • FastAPI • PostgreSQL + pgvector • Redis • Kafka • seeded Louvain communities • Streamlit UI • cited naive, local and global answers")

def box(x0,y0,x1,y1,name,lines,k='gray',w=3,step=None):
    # every line must fit inside its box
    for l in lines: assert g.d.textlength(l,font=_f(19))<=x1-x0-30,(name,l)
    assert g.d.textlength(name,font=_f(23,True))<=x1-x0-(70 if step else 30),name
    g.box(x0,y0,x1,y1,name,lines,k,w=w,step=step)

# ---- web UI ------------------------------------------------------------------------------
g.band("Web UI (frontend/): Streamlit; it calls the API from its own server",140,328,1)
Y0,Y1=172,313
box(40,Y0,620,Y1,"Knowledge Graph Explorer",["Streamlit 1.68, httpx, Altair: ask in one mode","or all four side by side, entity neighbourhood","graphs, community reports, evaluation, documents"],'blue',w=4)
box(680,Y0,1180,Y1,"Session and caching",["API key in st.session_state only;","reads cached 15 s; questions are not","(the API reports X-Cache hit or miss)"],'gray')
box(1240,Y0,1760,Y1,"Read endpoints added for the UI",["GET /entities?q= (name and alias search)","GET /communities/{id} (report, members)","GET /evaluation (KG_EVAL_REPORT)"],'green')
g.arrow([(620,238),(678,238)]); g.arrow([(1180,238),(1238,238)])

# ---- band 1: sources and entry points ----------------------------------------------------
g.band("Sources and entry points",372,560,0)
Y0,Y1=404,545
box(40,Y0,420,Y1,"Synthetic corpus",["46 Markdown docs about the","fictional company Corvane:","teams, services, incidents, ADRs"],'gray')
box(480,Y0,820,Y1,"CLI",["python -m graphrag_kb","migrate, index, query, eval,","worker, export-graph"],'gray')
box(880,Y0,1300,Y1,"FastAPI",["POST /documents, /index, /query","GET /entities, /communities,","/evaluation, /readyz, /metrics"],'blue',w=4)
box(1360,Y0,1760,Y1,"LLM providers",["OpenAI or Anthropic (httpx);","stand-ins when no key is set;","model names from env"],'purp')
g.arrow([(420,470),(478,470)],"index",(426,438))

# ---- band 2: indexing pipeline -----------------------------------------------------------
g.band("Indexing pipeline",640,828,1)
Y0,Y1=672,813
X=[(40,356),(400,716),(760,1076),(1120,1436),(1480,1760)]
box(X[0][0],Y0,X[0][1],Y1,"Chunk",["section aware, 160 tokens;","content hash per doc;","unchanged docs skipped"],'blue',step=1)
box(X[1][0],Y0,X[1][1],Y1,"Extract",["prompt extract_graph.v2,","strict pydantic models,","one retry, then skip"],'blue',step=2)
box(X[2][0],Y0,X[2][1],Y1,"Resolve",["union-find on names,","aliases and tokens; name","cosine >= 0.88"],'blue',step=3)
box(X[3][0],Y0,X[3][1],Y1,"Communities",["hand-written seeded","Louvain, levels L0..L2,","connectivity split"],'blue',step=4)
box(X[4][0],Y0,X[4][1],Y1,"Reports",["one per community;","extractive or LLM;","reused if unchanged"],'blue',step=5)
for i in range(4): g.arrow([(X[i][1],742),(X[i+1][0]-2,742)])

# ---- band 3: stores ----------------------------------------------------------------------
g.band("Stores and caches",880,1068,0)
Y0,Y1=912,1053
box(40,Y0,440,Y1,"In-memory store",["default, no services;","JSON snapshot (KG_SNAPSHOT)"],'green')
box(500,Y0,1180,Y1,"PostgreSQL + pgvector",["documents, chunks, entities, relations, mentions,","claims, communities, reports; extraction_runs","with tokens and cost; HNSW, numbered migrations"],'green',w=4)
box(1240,Y0,1760,Y1,"Redis (DB 10, prefix kg:)",["LLM cache: model, prompt version, hash;","answer cache keyed by graph revision;","rate limit per key or client"],'red')

# ---- band 4: query path ------------------------------------------------------------------
g.band("Query path",1100,1302,1)
Y0,Y1=1148,1287
box(X[0][0],Y0,X[0][1],Y1,"Router",["auto: heuristic or LLM;","an entity name: local;","thematic cue: global"],'amber',w=4,step=6)
box(X[1][0],Y0,X[1][1],Y1,"Naive",["vector top-k chunks;","the baseline"],'amber')
box(X[2][0],Y0,X[2][1],Y1,"Local",["seeds from names; paths","of up to 3 hops (CTE);","chunks in a budget"],'amber')
box(X[3][0],Y0,X[3][1],Y1,"Global",["map over community","reports, reduce to","cited points"],'amber')
box(X[4][0],Y0,X[4][1],Y1,"Answer gate",["support >= 0.5; id","and name guards; each","sentence cites a chunk"],'red',w=4,step=7)
g.arrow([(X[0][1],1217),(X[1][0]-2,1217)])
g.arrow([(X[3][1],1217),(X[4][0]-2,1217)])

# ---- band 5: event-driven indexing and evaluation ----------------------------------------
g.band("Event-driven indexing (Kafka mode) and evaluation",1360,1552,0)
Y0,Y1=1396,1537
X5=[(40,400),(440,760),(800,1100),(1140,1440),(1480,1760)]
box(X5[0][0],Y0,X5[0][1],Y1,"kg.document.ingested",["key = doc_id,","3 partitions, JSON","Schema validated"],'purp')
box(X5[1][0],Y0,X5[1][1],Y1,"Extract worker",["group kg-extract; write","the graph, then commit;","retries, then .dlt"],'purp',w=4)
box(X5[2][0],Y0,X5[2][1],Y1,"kg.graph.updated",["key = graph,","1 partition"],'purp')
box(X5[3][0],Y0,X5[3][1],Y1,"Community worker",["group kg-communities;","debounced rebuild of","communities and reports"],'purp',w=4)
box(X5[4][0],Y0,X5[4][1],Y1,"Evaluation",["48 labelled questions;","fact, evidence recall,","citations, refusals"],'gray')
for i in (0,2): g.d.rounded_rectangle((X5[i][0]+6,Y0+6,X5[i][1]-6,Y1-6),radius=12,outline=(124,58,237),width=1)
for i in range(3): g.arrow([(X5[i][1],1466),(X5[i+1][0]-2,1466)])

g.foot(1572,"UI: Streamlit over HTTP  •  1 chunk  •  2 extract  •  3 resolve  •  4 communities  •  5 reports  •  6 route  •  7 answer gate",
       "Kafka mode: POST /documents stores and publishes kg.document.ingested (202); without Kafka the API indexes in the request (201)",
       "Offline stand-ins, 48 questions: auto fact recall 1.000, refusals 1.000, citations 1.000",
       "Stand-in numbers show retrieval structure, not LLM quality. 227 offline and 32 integration tests, 49 UI tests.")
# ---- lines between the bands, drawn after every band so no band covers them ---------------
g.arrow([(330,313),(330,346),(1090,346),(1090,402)],"HTTP (API_BASE_URL)",(1104,346))
# CLI and FastAPI (sync mode) into the pipeline
g.arrow([(650,545),(650,570),(300,570),(300,670)])
g.arrow([(1000,545),(1000,570),(652,570)],"sync: index on upload",(730,548))
# FastAPI in Kafka mode: store, publish, answer 202 (left edge)
g.arrow([(940,545),(940,595),(10,595),(10,1466),(38,1466)],"Kafka mode: publish",(24,599))
# FastAPI reads the caches in Redis, then sends a cache miss to the router (right edge)
g.arrow([(1110,545),(1110,595),(1458,595),(1458,910)],"rate limit, answer cache",(1122,599))
g.arrow([(1230,545),(1230,570),(1790,570),(1790,1080),(198,1080),(198,1146)],"POST /query (cache miss)",(1500,1084))
# extraction calls the model, through the LLM cache
g.arrow([(600,672),(600,628),(1560,628),(1560,547)],"LLM calls, cached",(1572,606),dash=True)
g.arrow([(620,813),(620,866),(1330,866),(1330,910)],"LLM cache",(632,842))
g.arrow([(1620,813),(1620,838),(840,838),(840,910)],"replace graph atomically, bump revision",(852,870))
g.arrow([(1620,838),(240,838),(240,910)])
# the query path reads the store
g.arrow([(640,1148),(640,1055)],"top-k chunks",(652,1086))
g.arrow([(860,1148),(860,1055)],"paths, chunks",(872,1086))
g.arrow([(1150,1148),(1150,1055)],"reports",(1162,1086))
g.d.line([(558,1148),(558,1126),(918,1126)],fill=(120,130,145),width=4)
g.arrow([(918,1148),(918,1126),(1458,1126),(1458,1190),(1478,1190)],"numbered context",(1266,1102))
g.arrow([(198,1287),(198,1320),(918,1320),(918,1289)],"mode",(210,1298))
g.arrow([(918,1320),(1278,1320),(1278,1289)])
g.arrow([(1620,1396),(1620,1344),(1700,1344),(1700,1289)],"scores every question in every mode",(1270,1352))
g.arrow([(600,1396),(600,1344),(1098,1344),(1098,1055)],"write graph, then commit offset",(612,1350))
# the community worker writes communities and reports into the same store
g.arrow([(1180,1396),(1180,1344),(1100,1344)])
g.key([('gray','Sources, CLI, UI session and the evaluation'),('blue','Web app, API and the indexing pipeline'),('purp','LLM providers; Kafka topics (double outline) and workers'),
       ('green','Stores, and the read endpoints added for the UI'),('amber','Query path: router and the three search modes'),('red','Redis, and the answer gate'),('band','A layer')],
      [('solid','A call or data, in the direction of the arrow'),('dash','LLM call, skipped when the answer is in the cache')])
g.save(sys.argv[1])
