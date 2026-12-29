# Draws the architecture diagram PNG for the document QA with citations project.
#
# Author: Animesh Kumar Dubey

import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D
g=D(1800,2515,"Document QA with citations: hybrid retrieval, cited answers, refusals","Python • FastAPI • PostgreSQL + pgvector • Redis • Kafka • SQLite offline • React UI • Docker • Kubernetes; OpenAI or Anthropic optional")
_f=__import__('dlib').f
g.band("Ingestion: POST /documents (default, synchronous) or python -m docqa ingest",140,330,0)
g.band("Kafka mode (INGEST_MODE=kafka): 202, then a worker ingests",350,640,1)
g.band("Data stores: Postgres is the system of record when DATABASE_URL is set; Redis is optional and fails open",660,900,0)
g.band("Retrieval: /search and /ask",920,1230,1)
g.band("Answer: POST /ask",1250,1460,0)
g.band("Analytics: every answered POST /ask publishes question.answered without waiting",1480,1660,1)
g.band("Evaluation: python -m docqa eval",1680,1860,0)
g.band("Web UI: Document Q&A (frontend/, a separate image; talks to the API over HTTP only)",1880,2080,1)
g.band("Deployment (not run here: no Docker daemon or cluster)",2145,2260,0)

# ingestion
Y0,Y1=172,315
g.box(40,Y0,330,Y1,"Upload",["PDF, Markdown or text;","key and size checked first,","rate limit per key (Redis)"],'gray',step=1)
g.box(390,Y0,700,Y1,"Parse pages",["pypdf, page and time limits;","running footers removed,","lines and hyphens fixed"],'blue',step=2)
g.box(760,Y0,1070,Y1,"Chunk",["whole sentences, max","120 words, 1 sentence","overlap, page + offsets"],'blue',step=3)
g.box(1130,Y0,1400,Y1,"Embed",["stand-in: feature","hashing, 1024 dims;","or OpenAI embeddings"],'purp',step=4)
g.box(1460,Y0,1760,Y1,"Store",["one transaction; same","sha256 is skipped; then","INCR corpus:rev"],'amber',w=4)
g.arrow([(330,243),(388,243)]); g.arrow([(700,243),(758,243)]); g.arrow([(1070,243),(1128,243)]); g.arrow([(1400,243),(1458,243)])

# Kafka mode
Y0,Y1=405,565
g.box(40,Y0,330,Y1,"Upload, 202",["bytes by SHA-256 in","upload_blobs or a folder;","202 after acks=all"],'gray')
g.box(390,Y0,760,Y1,"document.uploaded",["topic, 3 partitions,","key = document id;","idempotent producer"],'teal',w=4)
g.box(820,Y0,1180,Y1,"Worker",["retries with backoff, waits","out a database outage;","commit after the write"],'blue',w=4)
g.box(1240,382,1760,492,"document.ingested",["key = document id; pages,","chunks, already_stored"],'teal')
g.box(1240,512,1760,622,"Dead-letter topic",["poison, corrupt or max attempts;","original record + error headers"],'red')
g.arrow([(330,485),(388,485)])
g.arrow([(760,485),(818,485)],"poll",(770,450))
g.arrow([(1180,437),(1238,437)])
g.arrow([(1180,545),(1238,545)])
g.arrow([(1000,405),(1000,317)],"same parse, chunk, embed, store",(680,329))
g.d.text((40,578),"JSON Schema per event, checked on produce and on consume  •  with Postgres the API and the worker share only the database",font=_f(17),fill=(75,85,99))
g.d.text((40,604),"At least once: the offset is committed after the store transaction; the content hash makes a redelivered record a no-op",font=_f(17),fill=(75,85,99))

# data stores
Y0,Y1=692,885
g.box(40,Y0,500,Y1,"Redis 7 (REDIS_URL)",["answer:<hash>, EX 300 s","emb:<model>:<hash>, EX 1 day","corpus:rev, INCR per write","upload limit per key (Lua)","down: no cache, no limit"],'red')
g.box(1460,Y0,1760,Y1,"SQLite (default)",["offline, one file;","float32 vectors;","same store interface"],'amber')
g.box(560,Y0,1400,Y1,"PostgreSQL 16 + pgvector: system of record",["chunks: vector(1024) HNSW cosine, tsvector GIN, terms[] GIN","documents, pages, corpus_state (revision, embedder)","ingest_jobs, upload_blobs: shared by the API and the worker","question_events + question_daily view (analytics sink)","numbered SQL migrations, advisory lock; psycopg pool"],'blue',w=4)
g.arrow([(1500,315),(1500,336),(1212,336),(1212,650),(1300,650),(1300,690)],"DATABASE_URL set",(1316,655))
g.arrow([(1700,315),(1700,336),(1788,336),(1788,790),(1762,790)],"DATABASE_URL unset",(1578,655),dash=True)

# retrieval
g.box(40,1000,300,1135,"Question",["POST /ask or","POST /search"],'gray')
g.box(350,1000,660,1135,"Answer cache",["key: question, k,","mode, corpus:rev;","hit: cached body"],'red')
g.box(720,950,1180,1065,"pg, pg-fts, pg-vector (SQL)",["ts_rank_cd full-text (OR query)","+ pgvector ORDER BY <=> (HNSW)"],'blue',step=5)
g.box(720,1090,1180,1205,"bm25, vector, hybrid",["own Okapi BM25 + numpy cosine,","chunks loaded per revision"],'teal',step=5)
g.box(1240,1000,1480,1135,"Fuse (RRF)",["w / (60 + rank),","in Python for","both paths"],'blue',w=4,step=6)
g.box(1530,1000,1760,1135,"Top k",["title, page, and","each retriever's","rank and score"],'green')
g.arrow([(300,1067),(348,1067)])
g.arrow([(480,885),(480,998)],None,None,both=True)
g.arrow([(1000,885),(1000,948)],"FTS, HNSW, idf in SQL",(1012,900))
g.arrow([(660,1010),(718,1010)]); g.arrow([(660,1120),(718,1120)])
g.d.text((664,1068),"miss",font=_f(17),fill=(75,85,99))
g.arrow([(1180,1007),(1210,1007),(1210,1060),(1238,1060)]); g.arrow([(1180,1147),(1210,1147),(1210,1080),(1238,1080)])
g.arrow([(1480,1067),(1528,1067)])
g.arrow([(1505,885),(1505,1180),(1182,1180)],"chunks",(1521,900),dash=True)

# answer
Y0,Y1=1285,1445
g.box(40,Y0,400,Y1,"Support gate",["idf weighted share of the","question terms (idf from","BM25 or SQL); below 0.45"],'red',step=7)
g.box(460,Y0,860,Y1,"Generate",["stand-in: extracts the best","sentences; or OpenAI or","Anthropic, numbered sources"],'purp',step=8)
g.box(920,Y0,1300,Y1,"Citation check",["parse [n] per sentence,","drop uncited or unknown n;","none left: refuse"],'red',step=9)
g.box(1360,Y0,1760,Y1,"Response",["answer with [n], citations;","or Not found in the documents;","model down: 503, no refusal"],'green',w=4)
g.arrow([(1645,1135),(1645,1240),(330,1240),(330,1283)],"top k passages",(1400,1205))
g.arrow([(400,1365),(458,1365)],"pass",(410,1332)); g.arrow([(860,1365),(918,1365)]); g.arrow([(1300,1365),(1358,1365)])

# analytics
Y0,Y1=1512,1648
g.box(40,Y0,400,Y1,"GET /health",["store, cache counters,","job counts, producers;","/livez for liveness"],'green')
g.box(460,Y0,860,Y1,"Analytics consumer",["refusal rate, support,","cache hits; stores events","in Postgres once per id"],'amber')
g.box(920,Y0,1300,Y1,"question.answered",["topic, key = question hash;","mode, cache_hit, support,","top source scores, no text"],'teal',w=4)
g.box(1360,Y0,1760,Y1,"Publish, never block",["bounded buffer of 10000;","drops and failures counted,","/ask never waits or fails"],'gray')
g.arrow([(1560,1445),(1560,1510)],"after the response is built",(1300,1486))
g.arrow([(1360,1580),(1302,1580)]); g.arrow([(920,1580),(862,1580)])

# evaluation
Y0,Y1=1712,1848
g.box(40,Y0,400,Y1,"Labelled queries",["40 queries: 32 with","relevant pages,","8 unanswerable"],'gray')
g.box(460,Y0,860,Y1,"Eval runner",["every mode the store has:","3 in process, 3 in SQL;","then ask every question"],'teal')
g.box(920,Y0,1300,Y1,"Retrieval metrics",["recall@1, 3 and 5,","MRR@10, nDCG@5,","at page level"],'blue')
g.box(1360,Y0,1760,Y1,"Answer metrics",["valid citations, cited page","precision, refusals, and a","support threshold sweep"],'amber')
g.arrow([(400,1780),(458,1780)]); g.arrow([(860,1780),(918,1780)]); g.arrow([(1300,1780),(1358,1780)])

# the eval runner searches in every mode and asks every question
g.arrow([(660,1712),(660,1670),(1790,1670),(1790,1067),(1762,1067)],"search in every mode, ask every question",(676,1677))
g.arrow([(1790,1365),(1762,1365)])

# web UI
Y0,Y1=1915,2065
g.box(40,Y0,330,Y1,"Browser",["Ask, Documents,","Search, System;","API key per tab"],'gray')
g.box(390,Y0,860,Y1,"Document Q&A (React 19, TS)",["[n] buttons highlight citations","(title, page, snippet); refusal","with its reason; mode picker"],'teal',w=4)
g.box(920,Y0,1300,Y1,"nginx, port 8080",["static build, SPA fallback,","/api/ proxied to the API,","security headers, /healthz"],'gray')
g.box(1360,Y0,1760,Y1,"FastAPI (docqa.api)",["/health lists the modes;","/documents, /search, /ask;","queued uploads polled"],'green')
# the API takes uploads and questions and serves GET /health: one line up the left margin
g.arrow([(1560,1915),(1560,1870),(10,1870),(10,243),(38,243)],"the API takes uploads and questions and serves /health",(960,1878))
g.arrow([(10,485),(38,485)]); g.arrow([(10,1067),(38,1067)]); g.arrow([(10,1580),(38,1580)])
g.arrow([(330,1990),(388,1990)]); g.arrow([(860,1990),(918,1990)]); g.arrow([(1300,1990),(1358,1990)])

# deployment: compose and Kubernetes both start the containers, joined by one line below the web UI
Y0,Y1=2177,2250
g.box(40,Y0,560,Y1,"compose",[],'gray')
g.d.text((182,Y0+18),"pgvector, redis, kafka, init jobs, ui",font=_f(19),fill=(75,85,99))
g.box(660,Y0,1160,Y1,"Docker",[],'gray')
g.d.text((780,Y0+18),"multi-stage, non-root, HEALTHCHECK",font=_f(19),fill=(75,85,99))
g.box(1260,Y0,1760,Y1,"Kubernetes",[],'gray')
g.d.text((1438,Y0+18),"base (+ UI, Ingress) + kind",font=_f(19),fill=(75,85,99))
g.arrow([(660,2214),(562,2214)],"images",(588,2187)); g.arrow([(1160,2214),(1258,2214)],"images",(1176,2187))
g.arrow([(40,2214),(10,2214),(10,2118),(1110,2118),(1110,2067)]); g.arrow([(1560,2177),(1560,2067)])
g.d.line([(1108,2118),(1560,2118)],fill=(120,130,145),width=4)
g.d.text((200,2091),"compose and Kubernetes each run the UI, the API and the ingest worker of Kafka mode",font=_f(18),fill=(75,85,99))

g.foot(2275,"1 upload  •  2 parse  •  3 chunk  •  4 embed and store  •  5 keyword and vector search  •  6 fuse  •  7 support gate  •  8 generate  •  9 check citations",
       "Every answer sentence must cite a retrieved source [n]; each [n] maps to a title and page  •  Kafka, Postgres and Redis are off by default (SQLite, no cache)",
       "Answers are grounded or refused: unsupported questions get Not found in the documents",
       "Synthetic sample corpus; runs offline with no API key or server. 261 offline tests; 37 integration tests (Postgres 25, Redis 6, Kafka 5, all three 1); 37 web UI tests.")
g.key([('gray','inputs, uploads, event publisher, nginx, deployment'),('blue','parse, chunk, worker, SQL search, fusion, retrieval metrics, Postgres'),
       ('purp','embedding, generation'),('amber','store step, SQLite, analytics, answer metrics'),('teal','Kafka topics, in-process search, eval runner, web UI'),
       ('red','Redis and its cache, support and citation checks, dead letters'),('green','results, health, API'),('band','one layer')],
      [('solid','call or data (from deployment: what it builds or runs), in the arrow\'s direction'),('both','read and write'),('dash','only when DATABASE_URL is unset')])
g.save(sys.argv[1])
