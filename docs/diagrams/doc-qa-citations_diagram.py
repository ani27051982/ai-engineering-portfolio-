import sys; sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__))); from dlib import D
g=D(1800,1400,"Document QA with citations: hybrid retrieval, cited answers, refusals","Python • FastAPI • SQLite • numpy • pypdf • own BM25 • stand-in or OpenAI embeddings • stand-in, OpenAI or Anthropic answers")
g.band("Ingestion: POST /documents or python -m docqa ingest",140,330,0); g.band("Retrieval: POST /search, and the first step of POST /ask",350,660,1)
g.band("Answer: POST /ask",680,890,0); g.band("Evaluation: python -m docqa eval",910,1100,1)
Y0,Y1=172,315
g.box(40,Y0,330,Y1,"Upload",["PDF, Markdown or text;","API key header","for uploads"],'gray',step=1)
g.box(390,Y0,700,Y1,"Parse pages",["pypdf text per page,","running footers removed,","lines and hyphens fixed"],'blue',step=2)
g.box(760,Y0,1070,Y1,"Chunk",["whole sentences, max","120 words, 1 sentence","overlap, page + offsets"],'blue',step=3)
g.box(1130,Y0,1400,Y1,"Embed",["stand-in: feature","hashing, 1024 dims;","or OpenAI embeddings"],'purp',step=4)
g.box(1460,Y0,1760,Y1,"SQLite store",["documents, pages, chunks,","float32 vectors; same","sha256 is skipped"],'amber',w=4)
g.arrow([(330,243),(388,243)]); g.arrow([(700,243),(758,243)]); g.arrow([(1070,243),(1128,243)]); g.arrow([(1400,243),(1458,243)])
g.box(40,440,360,575,"Question",["free text, from","POST /ask or","POST /search"],'gray')
g.box(420,385,900,500,"BM25 (own Okapi)",["k1 1.5, b 0.75, stopwords,","light stemming; score and rank"],'teal',step=5)
g.box(420,525,900,640,"Vector search",["cosine similarity of the","question and chunk vectors"],'purp',step=5)
g.box(960,440,1290,575,"Fuse (RRF)",["sum of w / (60 + rank)","per retriever;","weights configurable"],'blue',w=4,step=6)
g.box(1350,440,1760,575,"Top k passages",["title, page, fused score","plus each retriever's","rank and score"],'green')
g.arrow([(360,490),(390,490),(390,442),(418,442)]); g.arrow([(360,525),(390,525),(390,582),(418,582)])
g.arrow([(900,442),(930,442),(930,490),(958,490)]); g.arrow([(900,582),(930,582),(930,525),(958,525)])
g.arrow([(1290,507),(1348,507)])
g.arrow([(1610,315),(1610,341),(660,341),(660,383)],"load chunks and vectors (cached per store revision)",(980,350))
Y0,Y1=712,875
g.box(40,Y0,400,Y1,"Support gate",["idf weighted share of the","question terms in a top","passage; below 0.45: refuse"],'red',step=7)
g.box(460,Y0,860,Y1,"Generate",["stand-in: extracts the best","sentences; or OpenAI or","Anthropic, numbered sources"],'purp',step=8)
g.box(920,Y0,1300,Y1,"Citation check",["parse [n] per sentence,","drop uncited or unknown n;","none left: refuse"],'red',step=9)
g.box(1360,Y0,1760,Y1,"Response",["answer with [n], citations:","title, page, snippet;","or Not found in the documents"],'green',w=4)
g.arrow([(1555,575),(1555,668),(300,668),(300,710)],"top k passages",(1380,620))
g.arrow([(400,793),(458,793)],"pass",(410,760)); g.arrow([(860,793),(918,793)]); g.arrow([(1300,793),(1358,793)])
Y0,Y1=942,1085
g.box(40,Y0,400,Y1,"Labelled queries",["40 queries: 32 with","relevant pages,","8 unanswerable"],'gray')
g.box(460,Y0,860,Y1,"Eval runner",["search in bm25, vector and","hybrid mode, then ask","every question"],'teal')
g.box(920,Y0,1300,Y1,"Retrieval metrics",["recall@1, 3 and 5,","MRR@10, nDCG@5,","at page level"],'blue')
g.box(1360,Y0,1760,Y1,"Answer metrics",["valid citations, cited page","precision, refusals, and a","support threshold sweep"],'amber')
g.arrow([(400,1013),(458,1013)]); g.arrow([(860,1013),(918,1013)]); g.arrow([(1300,1013),(1358,1013)])
g.foot(1130,"1 upload  •  2 parse  •  3 chunk  •  4 embed and store  •  5 BM25 and vector search  •  6 fuse  •  7 support gate  •  8 generate  •  9 check citations",
       "Every answer sentence must cite a retrieved source [n]; each [n] maps to a document title and page  •  stand-in embedder and answerer run offline",
       "Answers are grounded or refused: unsupported questions get Not found in the documents",
       "Sample corpus: 4 generated PDFs and 1 Markdown file for a fictional company. Runs offline with no API key; Dockerfile included. 66 automated tests.")
g.save(sys.argv[1])
