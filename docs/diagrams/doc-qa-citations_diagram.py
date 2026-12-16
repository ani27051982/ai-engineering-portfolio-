import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D
g=D(1800,1860,"Document QA with citations: hybrid retrieval, cited answers, refusals","Python • FastAPI • SQLite • numpy • pypdf • own BM25 • Kafka (confluent-kafka) • offline stand-ins; OpenAI or Anthropic optional")
g.band("Ingestion: POST /documents (default, synchronous) or python -m docqa ingest",140,330,0)
g.band("Kafka mode (INGEST_MODE=kafka): POST /documents answers 202, a worker process ingests",350,640,1)
O=310  # vertical shift of the original retrieval, answer and evaluation bands
g.band("Retrieval: POST /search, and the first step of POST /ask",350+O,660+O,0)
g.band("Answer: POST /ask",680+O,890+O,1)
g.band("Analytics: every POST /ask publishes question.answered without waiting",1220,1400,0)
g.band("Evaluation: python -m docqa eval",1420,1610,1)

# ingestion (unchanged)
Y0,Y1=172,315
g.box(40,Y0,330,Y1,"Upload",["PDF, Markdown or text;","API key header","for uploads"],'gray',step=1)
g.box(390,Y0,700,Y1,"Parse pages",["pypdf text per page,","running footers removed,","lines and hyphens fixed"],'blue',step=2)
g.box(760,Y0,1070,Y1,"Chunk",["whole sentences, max","120 words, 1 sentence","overlap, page + offsets"],'blue',step=3)
g.box(1130,Y0,1400,Y1,"Embed",["stand-in: feature","hashing, 1024 dims;","or OpenAI embeddings"],'purp',step=4)
g.box(1460,Y0,1760,Y1,"SQLite store",["documents, pages, chunks,","float32 vectors; same","sha256 is skipped"],'amber',w=4)
g.arrow([(330,243),(388,243)]); g.arrow([(700,243),(758,243)]); g.arrow([(1070,243),(1128,243)]); g.arrow([(1400,243),(1458,243)])

# Kafka mode
Y0,Y1=405,565
g.box(40,Y0,330,Y1,"Upload, 202",["file kept in a blob","store by SHA-256;","202 after acks=all"],'gray')
g.box(390,Y0,760,Y1,"document.uploaded",["topic, 3 partitions,","key = document id;","idempotent producer"],'teal',w=4)
g.box(820,Y0,1180,Y1,"Worker",["group docqa-ingest;","retry with backoff;","commit after the write"],'blue',w=4)
g.box(1240,382,1760,492,"document.ingested",["key = document id; pages,","chunks, already_stored"],'teal')
g.box(1240,512,1760,622,"Dead-letter topic",["poison, corrupt or max attempts;","original record + error headers"],'red')
g.arrow([(330,485),(388,485)])
g.arrow([(760,485),(818,485)],"poll",(770,450))
g.arrow([(1180,437),(1238,437)],"ack, then commit",(1062,382))
g.arrow([(1180,545),(1238,545)])
g.arrow([(1000,405),(1000,317)],"same parse, chunk, embed, store",(1012,355))
_f=__import__('dlib').f(17)
g.d.text((40,578),"JSON Schema per event (schemas/*.v1.json), checked on produce and on consume  •  schema-version and correlation-id headers",font=_f,fill=(75,85,99))
g.d.text((40,604),"At least once: the offset is committed after the SQLite write; the content hash makes a redelivered record a no-op",font=_f,fill=(75,85,99))

# retrieval
g.box(40,440+O,360,575+O,"Question",["free text, from","POST /ask or","POST /search"],'gray')
g.box(420,385+O,900,500+O,"BM25 (own Okapi)",["k1 1.5, b 0.75, stopwords,","light stemming; score and rank"],'teal',step=5)
g.box(420,525+O,900,640+O,"Vector search",["cosine similarity of the","question and chunk vectors"],'purp',step=5)
g.box(960,440+O,1290,575+O,"Fuse (RRF)",["sum of w / (60 + rank)","per retriever;","weights configurable"],'blue',w=4,step=6)
g.box(1350,440+O,1760,575+O,"Top k passages",["title, page, fused score","plus each retriever's","rank and score"],'green')
g.arrow([(360,490+O),(390,490+O),(390,442+O),(418,442+O)]); g.arrow([(360,525+O),(390,525+O),(390,582+O),(418,582+O)])
g.arrow([(900,442+O),(930,442+O),(930,490+O),(958,490+O)]); g.arrow([(900,582+O),(930,582+O),(930,525+O),(958,525+O)])
g.arrow([(1290,507+O),(1348,507+O)])
g.arrow([(1610,315),(1610,341),(1785,341),(1785,651),(660,651),(660,383+O)],"load chunks and vectors (cached per store revision)",(980,660))

# answer
Y0,Y1=712+O,875+O
g.box(40,Y0,400,Y1,"Support gate",["idf weighted share of the","question terms in a top","passage; below 0.45: refuse"],'red',step=7)
g.box(460,Y0,860,Y1,"Generate",["stand-in: extracts the best","sentences; or OpenAI or","Anthropic, numbered sources"],'purp',step=8)
g.box(920,Y0,1300,Y1,"Citation check",["parse [n] per sentence,","drop uncited or unknown n;","none left: refuse"],'red',step=9)
g.box(1360,Y0,1760,Y1,"Response",["answer with [n], citations:","title, page, snippet;","or Not found in the documents"],'green',w=4)
g.arrow([(1555,575+O),(1555,668+O),(300,668+O),(300,710+O)],"top k passages",(1380,620+O))
g.arrow([(400,793+O),(458,793+O)],"pass",(410,760+O)); g.arrow([(860,793+O),(918,793+O)]); g.arrow([(1300,793+O),(1358,793+O)])

# analytics
Y0,Y1=1252,1388
g.box(40,Y0,400,Y1,"GET /health",["job counts and","producer counters;","worker logs its lag"],'green')
g.box(460,Y0,860,Y1,"Analytics consumer",["refusal rate, mean support,","latency, citations;","duplicate event ids skipped"],'amber')
g.box(920,Y0,1300,Y1,"question.answered",["topic, key = question hash;","refused, support, latency,","top source scores, no text"],'teal',w=4)
g.box(1360,Y0,1760,Y1,"Publish, never block",["bounded buffer of 10000;","drops and failures counted,","/ask never waits or fails"],'gray')
g.arrow([(1560,875+O),(1560,1250)],"after the response is built",(1310,1199))
g.arrow([(1360,1320),(1302,1320)]); g.arrow([(920,1320),(862,1320)])

# evaluation
Y0,Y1=1452,1595
g.box(40,Y0,400,Y1,"Labelled queries",["40 queries: 32 with","relevant pages,","8 unanswerable"],'gray')
g.box(460,Y0,860,Y1,"Eval runner",["search in bm25, vector and","hybrid mode, then ask","every question"],'teal')
g.box(920,Y0,1300,Y1,"Retrieval metrics",["recall@1, 3 and 5,","MRR@10, nDCG@5,","at page level"],'blue')
g.box(1360,Y0,1760,Y1,"Answer metrics",["valid citations, cited page","precision, refusals, and a","support threshold sweep"],'amber')
g.arrow([(400,1523),(458,1523)]); g.arrow([(860,1523),(918,1523)]); g.arrow([(1300,1523),(1358,1523)])
g.foot(1630,"1 upload  •  2 parse  •  3 chunk  •  4 embed and store  •  5 BM25 and vector search  •  6 fuse  •  7 support gate  •  8 generate  •  9 check citations",
       "Every answer sentence must cite a retrieved source [n]; each [n] maps to a document title and page  •  Kafka is off by default: ingestion stays synchronous",
       "Answers are grounded or refused: unsupported questions get Not found in the documents",
       "Synthetic sample corpus; runs offline with no API key or broker; docker compose runs Kafka, api and worker. 99 automated tests, plus 3 that need a live broker.")
g.save(sys.argv[1])
