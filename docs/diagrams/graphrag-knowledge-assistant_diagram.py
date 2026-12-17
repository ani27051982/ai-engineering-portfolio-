# Draws the architecture diagram PNG for the GraphRAG knowledge assistant,
# Streamlit UI band included.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D, f as _f
# Drawn from projects/genai/graphrag-knowledge-assistant/docs/diagram-spec.md, plus the web UI band on top.
g=D(1800,1660,"GraphRAG Knowledge Assistant","Python • FastAPI • PostgreSQL + pgvector • Redis • Kafka • seeded Louvain communities • Streamlit UI • cited naive, local and global answers")

def box(x0,y0,x1,y1,name,lines,k='gray',w=3,step=None):
    # every line must fit inside its box
    for l in lines: assert g.d.textlength(l,font=_f(19))<=x1-x0-30,(name,l)
    assert g.d.textlength(name,font=_f(23,True))<=x1-x0-(70 if step else 30),name
    g.box(x0,y0,x1,y1,name,lines,k,w=w,step=step)

# ---- web UI ------------------------------------------------------------------------------
g.band("Web UI (frontend/): Streamlit; it calls the API from its own server",140,320,1)
Y0,Y1=172,305
box(40,Y0,620,Y1,"Knowledge Graph Explorer",["Streamlit 1.68, httpx, Altair: ask in one mode","or all four side by side, entity neighbourhood","graphs, community reports, evaluation, documents"],'blue',w=4)
box(680,Y0,1180,Y1,"Session and caching",["API key in st.session_state only;","reads cached 15 s; questions are not","(the API reports X-Cache hit or miss)"],'gray')
box(1240,Y0,1760,Y1,"Read endpoints added for the UI",["GET /entities?q= (name and alias search)","GET /communities/{id} (report, members)","GET /evaluation (KG_EVAL_REPORT)"],'green')
g.arrow([(620,238),(678,238)]); g.arrow([(1180,238),(1238,238)])

# ---- band 1: sources and entry points ----------------------------------------------------
g.band("Sources and entry points",340,520,0)
Y0,Y1=372,505
box(40,Y0,420,Y1,"Synthetic corpus",["46 Markdown docs about the","fictional company Corvane:","teams, services, incidents, ADRs"],'gray')
box(480,Y0,820,Y1,"CLI",["python -m graphrag_kb","migrate, index, query, eval,","worker, export-graph"],'gray')
box(880,Y0,1300,Y1,"FastAPI",["POST /documents, /index, /query","GET /entities, /communities,","/evaluation, /readyz, /metrics"],'blue',w=4)
box(1360,Y0,1760,Y1,"LLM providers",["OpenAI or Anthropic (httpx);","stand-ins when no key is set;","model names from env"],'purp')
g.arrow([(420,438),(478,438)],"index",(426,402))

# ---- band 2: indexing pipeline -----------------------------------------------------------
g.band("Indexing pipeline",540,720,1)
Y0,Y1=572,705
X=[(40,356),(400,716),(760,1076),(1120,1436),(1480,1760)]
box(X[0][0],Y0,X[0][1],Y1,"Chunk",["section aware, 160 tokens;","content hash per doc;","unchanged docs skipped"],'blue',step=1)
box(X[1][0],Y0,X[1][1],Y1,"Extract",["prompt extract_graph.v1,","strict pydantic models,","one retry, then skip"],'blue',step=2)
box(X[2][0],Y0,X[2][1],Y1,"Resolve",["union-find on names,","aliases and tokens; name","cosine >= 0.88"],'blue',step=3)
box(X[3][0],Y0,X[3][1],Y1,"Communities",["hand-written seeded","Louvain, levels L0..L2,","connectivity split"],'blue',step=4)
box(X[4][0],Y0,X[4][1],Y1,"Reports",["one per community;","extractive or LLM;","reused if unchanged"],'blue',step=5)
for i in range(4): g.arrow([(X[i][1],638),(X[i+1][0]-2,638)])
# CLI and FastAPI (sync mode) into the pipeline
g.arrow([(650,505),(650,530),(300,530),(300,570)])
g.arrow([(1000,505),(1000,530),(650,530)],"sync: index on upload",(1012,507))
# extraction calls the model
g.arrow([(600,572),(600,556),(1560,556),(1560,507)],"LLM calls, cached",(1400,531),dash=True)

# ---- band 3: stores ----------------------------------------------------------------------
g.band("Stores and caches",740,920,0)
Y0,Y1=772,905
box(40,Y0,440,Y1,"In-memory store",["default, no services;","JSON snapshot (KG_SNAPSHOT)"],'green')
box(500,Y0,1180,Y1,"PostgreSQL + pgvector",["documents, chunks, entities, relations, mentions,","claims, communities, reports; extraction_runs","with tokens and cost; HNSW, numbered migrations"],'green',w=4)
box(1240,Y0,1760,Y1,"Redis (DB 10, prefix kg:)",["LLM cache: model, prompt version, hash;","answer cache keyed by graph revision;","rate limit per key or client"],'red')
g.arrow([(1620,705),(1620,730),(840,730),(840,770)],"replace graph atomically, bump revision",(880,743))
g.arrow([(1620,730),(240,730),(240,770)])

# ---- band 4: query path ------------------------------------------------------------------
g.band("Query path",940,1140,1)
Y0,Y1=980,1113
box(X[0][0],Y0,X[0][1],Y1,"Router",["auto: heuristic or LLM;","an entity name: local;","thematic cue: global"],'amber',w=4,step=6)
box(X[1][0],Y0,X[1][1],Y1,"Naive",["vector top-k chunks;","the baseline"],'amber')
box(X[2][0],Y0,X[2][1],Y1,"Local",["seeds from names; paths","of up to 3 hops (CTE);","chunks in a budget"],'amber')
box(X[3][0],Y0,X[3][1],Y1,"Global",["map over community","reports, reduce to","cited points"],'amber')
box(X[4][0],Y0,X[4][1],Y1,"Answer gate",["support >= 0.5; id","and name guards; each","sentence cites a chunk"],'red',w=4,step=7)
g.arrow([(1300,470),(1330,470),(1330,523),(1790,523),(1790,930),(198,930),(198,978)],"POST /query (cache miss)",(1500,944))
g.arrow([(X[0][1],1046),(X[1][0]-2,1046)])
g.arrow([(198,1113),(198,1128),(918,1128),(918,1115)])
g.arrow([(918,1128),(1278,1128),(1278,1115)])
g.arrow([(X[3][1],1046),(X[4][0]-2,1046)])
g.arrow([(918,980),(918,966),(1458,966),(1458,1046),(1478,1046)],"numbered context",(1160,944))
g.arrow([(558,980),(558,966),(918,966)])

# ---- band 5: event-driven indexing and evaluation ----------------------------------------
g.band("Event-driven indexing (Kafka mode) and evaluation",1160,1360,0)
Y0,Y1=1195,1328
X5=[(40,400),(440,760),(800,1100),(1140,1440),(1480,1760)]
box(X5[0][0],Y0,X5[0][1],Y1,"kg.document.ingested",["key = doc_id,","3 partitions, JSON","Schema validated"],'purp')
box(X5[1][0],Y0,X5[1][1],Y1,"Extract worker",["group kg-extract; write","the graph, then commit;","retries, then .dlt"],'purp',w=4)
box(X5[2][0],Y0,X5[2][1],Y1,"kg.graph.updated",["key = graph,","1 partition"],'purp')
box(X5[3][0],Y0,X5[3][1],Y1,"Community worker",["group kg-communities;","debounced rebuild of","communities and reports"],'purp',w=4)
box(X5[4][0],Y0,X5[4][1],Y1,"Evaluation",["48 labelled questions;","fact, evidence recall,","citations, refusals"],'gray')
for i in (0,2): g.d.rounded_rectangle((X5[i][0]+6,Y0+6,X5[i][1]-6,Y1-6),radius=12,outline=(124,58,237),width=1)
for i in range(3): g.arrow([(X5[i][1],1262),(X5[i+1][0]-2,1262)])
g.arrow([(1620,1195),(1620,1150),(1700,1150),(1700,1115)],"scores every question in every mode",(1250,1166))
g.arrow([(600,1195),(600,1150),(1098,1150),(1098,907)],"write graph, then commit offset",(612,1166))

g.foot(1380,"UI: Streamlit over HTTP  •  1 chunk  •  2 extract  •  3 resolve  •  4 communities  •  5 reports  •  6 route  •  7 answer gate",
       "Kafka mode: POST /documents stores and publishes kg.document.ingested (202); without Kafka the API indexes in the request (201)",
       "Offline stand-ins, 48 questions: auto fact recall 1.000, refusals 1.000, citations 1.000; naive baseline 0.361",
       "Stand-in numbers show retrieval structure, not LLM quality. 124 offline and 22 integration tests, 42 UI tests: all pass locally.")
# UI to API, drawn last so the bands do not cover it
g.arrow([(330,305),(330,330),(1090,330),(1090,370)],"HTTP (API_BASE_URL)",(1110,322))
g.save(sys.argv[1])
