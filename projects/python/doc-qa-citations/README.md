# Document QA with Citations: Hybrid Retrieval, Page Level Citations and Refusals

A personal reference implementation of question answering over a document collection that cites its sources. It ingests PDFs, Markdown and plain text, splits each page into sentence based chunks that remember their document, page and character offsets, and retrieves with a hand written BM25 index and a vector index fused by Reciprocal Rank Fusion. Answers cite a numbered source after every sentence; a post-processing step checks every citation, drops sentences that cite nothing or cite a source that was not retrieved, and maps each `[n]` to a document title and page. When the documents do not support an answer the service replies "Not found in the documents." instead of guessing. An `eval` command measures retrieval quality (recall@k, MRR, nDCG) for each retriever and checks citations and refusals on a labelled query set. Everything runs offline with deterministic stand-ins for the embedding model and the answer generator; OpenAI or Anthropic models switch on when an API key is set. It is built from scratch, with SQLite and numpy as the only storage and math, small enough to read in one sitting.

## Architecture

![Architecture: ingestion, hybrid retrieval, cited answers and evaluation](docs/architecture.png)

<details>
<summary>Text version of the diagram (Mermaid)</summary>

```mermaid
flowchart LR
    subgraph ING["Ingestion: POST /documents or python -m docqa ingest"]
        UP["PDF, Markdown, text"] --> PARSE["parse pages<br/>pypdf, footers removed"]
        PARSE --> CHUNK["sentence chunks<br/>page + char offsets"]
        CHUNK --> EMB["embed<br/>stand-in or OpenAI"]
    end
    EMB --> DB[("SQLite<br/>documents, pages,<br/>chunks, float32 vectors")]

    Q["Question"] --> BM["BM25 (own Okapi)"]
    Q --> VEC["Vector search (cosine)"]
    DB -->|"load index"| BM
    DB -->|"load index"| VEC
    BM --> RRF["Reciprocal Rank Fusion<br/>w / (60 + rank)"]
    VEC --> RRF
    RRF --> TOP["top k passages<br/>with both retrievers' scores"]

    TOP --> GATE{"support gate<br/>idf weighted term coverage"}
    GATE -->|"below MIN_SUPPORT"| NF["Not found in the documents."]
    GATE -->|"pass"| GEN["generate<br/>extractive stand-in,<br/>OpenAI or Anthropic"]
    GEN --> CHECK["citation check<br/>parse [n], drop invalid sentences"]
    CHECK -->|"no valid sentence"| NF
    CHECK --> ANS["answer + citations<br/>title, page, snippet"]

    EVQ["queries.jsonl<br/>labelled pages"] --> EV["eval: recall@k, MRR, nDCG,<br/>citations, refusals"]
    EV -.-> TOP
    EV -.-> ANS
```

</details>

## Design decisions

* **Chunks never cross a page.** Each page is normalised on its own (wrapped lines joined, hyphenated line breaks repaired, running headers and footers that repeat on most pages removed), split into sentences and grouped into chunks of at most 120 words with a one sentence overlap. A chunk stores its page number and character offsets into the stored page text, so a citation always names exactly one page and `page_text[start:end]` gives back the chunk.
* **Idempotent ingestion by content hash.** A document's id is the first 16 hex characters of the SHA-256 of the file bytes. Ingesting the same bytes again, under any file name, returns the existing document without re-chunking or re-embedding. A changed file with the same name replaces the old version in one transaction.
* **BM25 written by hand.** Okapi BM25 with the Lucene style idf `ln(1 + (N - df + 0.5) / (df + 0.5))`, configurable `k1` and `b`, a small stopword list and a light suffix stripper (plural, -ing, -ed, final -e), not a full stemmer. The document title is indexed with every chunk.
* **Embedder behind a protocol, with an honest stand-in.** The offline default is `HashingEmbedder`, a stand-in and not a trained model: stemmed word unigrams, word bigrams and character trigrams are hashed (BLAKE2b) into 1024 signed dimensions, log scaled and L2 normalised. It only captures surface overlap. `OpenAIEmbedder` calls the embeddings endpoint over plain HTTP when `OPENAI_API_KEY` is set. The store records which embedder built its vectors and re-embeds every chunk if a different one is configured.
* **Fusion by rank, not by score.** BM25 scores and cosine similarities live on different scales, so hybrid mode uses weighted Reciprocal Rank Fusion, `sum of w / (k + rank)` with `k = 60`. Every hit returns its fused score plus each retriever's rank and raw score, so the ranking can be explained.
* **Refuse before generating.** The support gate takes the idf weighted share of the question's terms that appear in each of the top three passages and refuses below `MIN_SUPPORT` (0.45). Terms that never occur in the corpus carry the largest idf, so a question about a "Denver office" scores low even when "office" matches. The gate runs before any model call, which also saves the call.
* **Citations are checked, not trusted.** The prompt numbers the sources and asks for `[n]` after every sentence or exactly "Not found in the documents.". The reply is split into sentences (`Sentence. [1]` and `Sentence [1].` are both accepted, as are `[1, 2]` and `[1][2]`); a sentence with no citation or with a number outside the retrieved sources is dropped (`CITATION_POLICY=drop`) or kept with its issue (`flag`). If no valid sentence remains, the answer becomes a refusal. The same check runs on the stand-in's output.
* **Extractive stand-in answerer.** Without a model key, `ExtractiveAnswerer` returns the one or two sentences from the top three passages that best cover the question's terms, verbatim, each with its source number. It is a stand-in for an LLM, not a language model: it never paraphrases or combines facts. For a list item it keeps the list's lead-in, so "The warranty does not cover:" is not lost.
* **Evaluation at page level.** Labels are (document, page) pairs, which survive changes to chunk size. Chunk rankings are collapsed to page rankings (first occurrence wins) before computing recall@k, MRR@10 and nDCG@5 with binary relevance.
* **Sample PDFs are generated and reproducible.** `scripts/pdfwriter.py` is a dependency free PDF 1.4 writer (Helvetica and Helvetica-Bold, standard glyph widths for wrapping, running footers). Its output is byte for byte deterministic, and a test checks that the committed PDFs match their source text.
* **Uploads are opt in.** `POST /documents` requires `X-API-Key`, compared in constant time. If `DOCQA_API_KEY` is not set it returns 503 instead of accepting unauthenticated writes. Read endpoints are open.

## Quick start

Requires Python 3.12 or 3.13. No API key is needed.

```bash
make install          # pip install -r requirements-dev.txt
make ingest-sample    # parse, chunk, embed and store the sample corpus in var/docqa.db
make ask              # asks the default question below
```

Output of `make ingest-sample`, local run:

```
added    data/sample/employee-handbook.pdf  id=783d81be6441fbb4 pages=4 chunks=11 title='Employee Handbook'
added    data/sample/it-security-policy.pdf  id=91058b2ae0314219 pages=4 chunks=8 title='IT Security Policy'
added    data/sample/office-guide.md  id=e189a07b1b1a7099 pages=1 chunks=2 title='Alder Falls Office Guide'
added    data/sample/product-warranty-guide.pdf  id=c3153854755f37c8 pages=4 chunks=8 title='Product Warranty Guide'
added    data/sample/travel-expense-policy.pdf  id=e4205707296ea8de pages=4 chunks=9 title='Travel and Expense Policy'
store: 5 documents, 38 chunks (hashing-stand-in-1024)
```

Running it again prints `skipped` for every file and the store keeps 5 documents and 38 chunks.

The sample corpus is synthetic: four policy and product documents and one office guide for Larkspur Field Instruments, a fictional maker of weather stations. The four PDFs (4 pages each) are generated from `data/sample/source/*.txt` with `make sample`; the office guide is Markdown.

### Ask from the command line

All outputs below are from a local run on the sample data with the stand-in embedder and the stand-in answerer.

```bash
make ask
# Full-time employees receive 27 days of paid annual leave per calendar year, in addition to public
# holidays [1].
# [1] Employee Handbook, page 3: Full-time employees receive 27 days of paid annual leave per calendar year, in addition to public holidays.
#
# support 1.000 (MIN_SUPPORT 0.45), generator extractive-stand-in

make ask Q="Can employees bring their dogs to the office?"
# Not found in the documents.
#
# refused: support 0.209 is below MIN_SUPPORT 0.45
```

`python -m docqa ask "..." --json` prints the full response, including per sentence citation checks and the scores of every retrieved passage.

Two limits of the stand-ins are visible on the sample set, and both are the reason a real embedding model and LLM are supported:

```bash
make ask Q="How many vacation days do full-time staff get per year?"
# Not found in the documents.
#
# refused: support 0.447 is below MIN_SUPPORT 0.45

make ask Q="How much does the Care Plus extended warranty cost?"
# Care Plus extends the warranty of an LF-200, LF-450 or LF-610 to a total of five years from the date
# of delivery [1]. After the first 12 months, recalibration is a paid service unless the customer has
# the Care Plus extended warranty [2].
```

The first is a false refusal: retrieval ranks the right page first (see the next section), but "vacation" never occurs in the documents, which say "annual leave", so the lexical support gate refuses. The second is a weak answer: the extractive stand-in picks the sentences with the most question terms and misses the sentence that states the price (15 percent of the list price). Both answers are still correctly cited.

### Search modes and per-retriever scores

```bash
make search Q="How many vacation days do full-time staff get per year?"
# 1. Employee Handbook, page 3  score 0.0328  bm25 #1 (7.021)  vector #1 (0.268)
#    Annual leave Full-time employees receive 27 days of paid annual leave per calendar year, ...
# 2. Employee Handbook, page 3  score 0.0323  bm25 #2 (5.930)  vector #2 (0.182)
#    A doctor's note is required from the fourth calendar day of sickness. Sick days do not ...
# 3. Employee Handbook, page 1  score 0.0313  bm25 #5 (3.449)  vector #3 (0.178)
#    The standard working week is 38 hours, spread over Monday to Friday. Larkspur uses ...
# (5 results, shortened here)
```

The fused score of the top hit is `1/61 + 1/61 = 0.0328`, because both retrievers ranked it first. `--mode bm25` and `--mode vector` show one retriever alone; there `score` is the BM25 score or the cosine similarity.

### HTTP API

```bash
make run              # serves on http://localhost:8000 with DOCQA_API_KEY=dev-api-key
```

In a second terminal:

```bash
export DOCQA_API_KEY=dev-api-key

curl -s localhost:8000/health
# {"status":"ok","documents":5,"chunks":38,"embedder":"hashing-stand-in-1024","generator":"extractive-stand-in"}

# uploads need the key
curl -s -o /dev/null -w '%{http_code}\n' -X POST localhost:8000/documents \
  -F file=@examples/calibration-lab-rules.md                                  # 401
curl -s -X POST localhost:8000/documents -H "X-API-Key: $DOCQA_API_KEY" \
  -F file=@examples/calibration-lab-rules.md
# {"created":true,"replaced":null,"id":"331bde37121e7ce9","slug":"calibration-lab-rules",
#  "title":"Calibration Laboratory Rules","source":"calibration-lab-rules.md",
#  "content_type":"text/markdown",...,"pages":1,"chunks":1,...}
# the same upload again returns "created":false and the same id
curl -s -o /dev/null -w '%{http_code}\n' -X POST localhost:8000/documents \
  -H "X-API-Key: $DOCQA_API_KEY" -F file=@Makefile                            # 415

curl -s -X POST localhost:8000/ask -H 'Content-Type: application/json' \
  -d @examples/ask_request.json
```

Excerpt of the `/ask` response (the full response also lists `sentences`, `dropped_sentences` and all five `sources`):

```json
{
  "question": "How often are reference thermometers recalibrated?",
  "answer": "Reference thermometers and pressure gauges are recalibrated by an accredited external laboratory every 12 months [1].",
  "refused": false,
  "reason": null,
  "support": 0.6806,
  "generator": "extractive-stand-in",
  "citations": [
    {"n": 1, "doc_id": "331bde37121e7ce9", "title": "Calibration Laboratory Rules", "page": 1,
     "chunk_id": 39,
     "snippet": "Reference thermometers and pressure gauges are recalibrated by an accredited external laboratory every 12 months."}
  ],
  "sources": [
    {"n": 1, "title": "Calibration Laboratory Rules", "page": 1, "score": 0.032787,
     "bm25": {"rank": 1, "score": 11.7388}, "vector": {"rank": 1, "score": 0.3382}},
    {"n": 2, "title": "Product Warranty Guide", "page": 2, "score": 0.032258,
     "bm25": {"rank": 2, "score": 2.6729}, "vector": {"rank": 2, "score": 0.2164}}
  ]
}
```

A question the documents do not cover:

```bash
curl -s -X POST localhost:8000/ask -H 'Content-Type: application/json' \
  -d '{"question": "Which airline gives the company a corporate discount?"}'
# "answer": "Not found in the documents.", "refused": true,
# "reason": "support 0.173 is below MIN_SUPPORT 0.45", "citations": []
```

### Retrieval and answer evaluation

`data/eval/queries.jsonl` holds 40 labelled queries: 32 answerable ones, each with the (document, page) pairs that answer it, several phrased with words the documents never use ("vacation days" for annual leave, "SMS codes" for text message codes), and 8 that the documents cannot answer. `make eval` ingests the sample into a separate store (`var/eval.db`, so API uploads do not change the numbers), runs every query and writes per query details to `var/eval_report.json`.

```bash
make eval
```

Local run on the sample data with the stand-in embedder (`hashing-stand-in-1024`) and the stand-in answerer:

| Mode | Recall@1 | Recall@3 | Recall@5 | MRR@10 | nDCG@5 |
|------|----------|----------|----------|--------|--------|
| bm25 | 0.984 | 1.000 | 1.000 | 1.000 | 0.998 |
| vector (stand-in) | 0.938 | 0.984 | 1.000 | 0.964 | 0.974 |
| hybrid (RRF) | 0.984 | 1.000 | 1.000 | 1.000 | 0.998 |

| Answer metric | Value |
|---------------|-------|
| Answerable queries answered | 26 of 32 |
| Answer sentences with a valid citation | 1.000 |
| Citations pointing to a labelled relevant page | 0.964 |
| Answerable queries with at least one relevant citation | 0.812 |
| Unanswerable queries refused | 8 of 8 |

How to read these numbers:

* The corpus is small (5 documents, 17 pages, 38 chunks), so retrieval is close to its ceiling and the numbers say little about large collections; the value is the harness. One query has two relevant pages, so the best possible recall@1 is 0.984. On this corpus hybrid search matches BM25 and does not beat it, because the stand-in embedder only sees surface overlap. With a real embedding model the vector side would add matches on meaning that BM25 cannot make.
* Valid citations are 1.000 by construction for the extractive stand-in; the metric matters for LLM answers, where the post-processing drops invalid sentences.
* The 6 unanswered answerable queries are false refusals: 4 by the support gate (paraphrases such as "vacation days" for "annual leave") and 2 by the stand-in answerer, which found no sentence that covers enough of the question.

The report also sweeps the support threshold, using the support score recorded for every query:

| MIN_SUPPORT | Answerable passing the gate | Unanswerable refused by the gate |
|-------------|-----------------------------|----------------------------------|
| 0.30 | 32 of 32 | 6 of 8 |
| 0.35 | 31 of 32 | 6 of 8 |
| 0.40 | 31 of 32 | 8 of 8 |
| 0.45 | 28 of 32 | 8 of 8 |
| 0.50 | 26 of 32 | 8 of 8 |
| 0.55 | 26 of 32 | 8 of 8 |
| 0.60 | 23 of 32 | 8 of 8 |

The default of 0.45 was chosen by looking at this same query set, so the refusal results above are optimistic; a held out set would be needed for an unbiased estimate.

### Use a real model

```bash
export OPENAI_API_KEY=...        # OpenAI embeddings and, unless Anthropic is also set, OpenAI answers
export ANTHROPIC_API_KEY=...     # Anthropic answers (preferred when both keys are set)
make ingest-sample               # the store re-embeds every chunk when the embedder changes
make ask
```

`LLM_PROVIDER=stub|openai|anthropic` and `EMBEDDINGS_PROVIDER=hashing|openai` override the automatic choice. The adapters are plain `httpx` calls (OpenAI Chat Completions and embeddings, Anthropic Messages) and are tested against a mocked transport only; no real API was called while building this project, so no numbers are shown for them.

### Docker

```bash
docker build -t doc-qa-citations .
docker run -p 8000:8000 -e DOCQA_API_KEY=change-me doc-qa-citations
```

The image ingests the sample corpus at build time and runs as a non-root user with a health check on `/health`.

## API

| Method | Path | Auth | Purpose |
|--------|------|------|---------|
| GET | `/health` | none | status, document and chunk counts, active embedder and generator |
| POST | `/documents` | `X-API-Key` | multipart `file` (.pdf, .md, .txt); 201 with the document, `created` false for a duplicate, `replaced` set when a same name file was replaced; 401 bad key, 503 uploads disabled, 413 too large, 415 unsupported type, 422 unreadable or no text |
| GET | `/documents` | none | stored documents with page and chunk counts |
| POST | `/search` | none | `{query, mode: bm25, vector or hybrid, k}` returns passages with title, page, offsets, score and each retriever's rank and score |
| POST | `/ask` | none | `{question, k?}` returns `answer`, `refused`, `reason`, `support`, checked `sentences`, `dropped_sentences`, `citations` (title, page, snippet) and `sources` with scores |

## CLI

| Command | Purpose |
|---------|---------|
| `python -m docqa ingest PATH... [--recursive]` | add files or folders; prints added, skipped (same content) or replaced |
| `python -m docqa docs [--json]` | list stored documents |
| `python -m docqa search QUERY [--mode bm25\|vector\|hybrid] [--k 5] [--json]` | retrieve passages with per retriever scores |
| `python -m docqa ask QUESTION [--k 5] [--json]` | answer with page citations or refuse |
| `python -m docqa eval [--queries FILE] [--out FILE] [--json]` | retrieval and answer metrics on a labelled set |

`--db FILE` before the command overrides `DOCQA_DB`. Make targets: `install`, `sample`, `ingest-sample`, `run`, `ask`, `search` (both take `Q="..."`), `eval`, `test`, `clean`.

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `DOCQA_DB` | `docqa.db` (`var/docqa.db` with make) | SQLite file |
| `DOCQA_API_KEY` | unset (uploads disabled) | value expected in `X-API-Key`; `make run` sets `dev-api-key` |
| `MAX_UPLOAD_MB` | `20` | upload size limit |
| `CHUNK_MAX_WORDS` | `120` | maximum words per chunk |
| `CHUNK_OVERLAP_SENTENCES` | `1` | sentences repeated at the start of the next chunk |
| `BM25_K1`, `BM25_B` | `1.5`, `0.75` | BM25 term frequency saturation and length normalisation |
| `RRF_K` | `60` | Reciprocal Rank Fusion constant |
| `BM25_WEIGHT`, `VECTOR_WEIGHT` | `1.0`, `1.0` | fusion weights |
| `RETRIEVAL_CANDIDATES` | `50` | results taken from each retriever before fusion |
| `ANSWER_K` | `5` | passages given to the generator |
| `MIN_SUPPORT` | `0.45` | support gate threshold (0 to 1) |
| `CITATION_POLICY` | `drop` | `drop` or `flag` sentences with missing or invalid citations |
| `LLM_PROVIDER` | anthropic if its key is set, else openai if its key is set, else `stub` | answer generator |
| `ANTHROPIC_API_KEY`, `ANTHROPIC_MODEL` | unset, `claude-sonnet-5-5` | Anthropic Messages API |
| `OPENAI_API_KEY`, `OPENAI_MODEL` | unset, `gpt-4o-mini` | OpenAI Chat Completions |
| `OPENAI_BASE_URL` | `https://api.openai.com/v1` | used for chat and embeddings |
| `EMBEDDINGS_PROVIDER` | `openai` if `OPENAI_API_KEY` is set, else `hashing` | embedder |
| `OPENAI_EMBED_MODEL` | `text-embedding-3-small` | OpenAI embeddings model |
| `HTTP_TIMEOUT` | `60` | seconds, for model calls |

## Tests

```bash
make test
```

66 tests (pytest and FastAPI `TestClient`, about 1.5 seconds locally) cover text normalisation, sentence spans and footer removal; the PDF writer and a check that the committed sample PDFs match their source; chunk offsets, overlap and over long sentences; idempotent ingestion and replacement of a changed file; BM25 against a hand computed score; the stand-in embedder; RRF math and weights; all three search modes on the sample corpus; re-embedding when the embedder changes; citation parsing in several styles, the drop and flag policies and refusals; the extractive stand-in and the LLM path with a fake model; the OpenAI and Anthropic adapters and the OpenAI embedder over `httpx.MockTransport` (request shape, parsing, errors); provider selection; the metrics against hand computed values and the eval runner; every API endpoint with its auth and error cases; and the CLI.

## Project structure

```
docqa/
  api.py           FastAPI app, upload auth
  service.py       DocQA: ingest, search, ask (support gate, generation, citation check)
  ingest.py        PDF, Markdown and text loading; sentence chunking with offsets
  text.py          normalisation, footer removal, sentence splitting, tokenizer and stemmer
  store.py         SQLite schema and access (documents, pages, chunks, vectors)
  bm25.py          Okapi BM25
  embeddings.py    Embedder protocol, HashingEmbedder (stand-in), OpenAIEmbedder
  retrieval.py     BM25, vector and hybrid search, Reciprocal Rank Fusion
  answer.py        prompt, extractive stand-in, LLM answerer, citation parsing and checks
  llm.py           OpenAI and Anthropic chat adapters over httpx
  evaluation.py    recall@k, MRR, nDCG, answer metrics, threshold sweep
  cli.py           python -m docqa
  config.py        settings from environment variables
scripts/           pdfwriter.py (PDF 1.4 writer), build_sample_pdfs.py
data/sample/       generated PDFs, office-guide.md, source/ text for the PDFs
data/eval/         queries.jsonl
examples/          a Markdown file to upload and an /ask request body
tests/             pytest suite
```

## Built with AI assistance

This project was developed with Claude Code as an AI coding assistant. Every command and every number in this README was produced by running the code in this repository locally on the sample data.

## License

MIT, see [LICENSE](LICENSE).
