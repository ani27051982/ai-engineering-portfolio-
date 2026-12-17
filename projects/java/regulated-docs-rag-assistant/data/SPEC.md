# Shared data and algorithm specification

This folder is shared, byte for byte, by the Python and the Java implementations of
regulated-docs-rag-assistant. Both read the same corpus and golden set and define the metrics
the same way, so their evaluation reports can be compared. Everything here is synthetic:
Northwind Payments Ltd is a fictional firm and the documents were written for this project.

## Corpus (`corpus/*.md`)

* Front matter between two `---` lines, one `key: value` per line: `doc_id`, `title`,
  `version` (digits and dots), `effective_date` (YYYY-MM-DD), `owner`, `supersedes`
  (empty, or `doc_id:version` of the version it replaces).
* A numbered heading is `##` to `######`, a space, a section number (`4` or `4.2`), a space and
  the heading text. Every numbered heading with body text is a section. Text under an
  unnumbered heading (the `#` title and the line after it) is the preamble and is not indexed.
* Chunking: a section of at most 160 words (whitespace separated) is one chunk. A longer section
  is packed sentence by sentence into chunks of at most 160 words, and the last sentence of a
  chunk is repeated at the start of the next one (overlap within a section, never across).
  Every section of the committed corpus fits in one chunk.
* Chunk id: `doc_id:version:section:n`, n counted from 1. The committed corpus has 9 files,
  8 documents, 71 chunks.
* Versions in force on a date D: for each doc_id, the version with the latest effective date
  on or before D (ties: the higher version). Retrieval only sees chunks of versions in force on
  the request's `as_of` date (default: today). `data-retention-policy` 1.0 (2022-09-01) is
  superseded by 2.0 (2025-01-15).

## Text rules

* Tokens: lower case, split on every character that is not `a-z` or `0-9`, drop stopwords
  (the list in `regrag/text.py`), then strip a plural: a token longer than 4 characters ending
  in `ies` becomes `...y`; a token longer than 3 ending in `s` but not `ss`, `us` or `is` loses
  the `s`.
* Sentences: paragraphs split on blank lines, list items (`- `) are sentences, otherwise split
  after `.`, `!` or `?` followed by whitespace and an upper case letter or digit.
* Text a retriever indexes for a chunk: `title + " " + section + " " + heading + " " + text`.

## Retrieval

* BM25: k1 = 1.2, b = 0.75, idf = ln(1 + (N - df + 0.5) / (df + 0.5)), N and df over the chunks
  in force.
* Stand-in embedder (not a model), dimension 384: for each token t of the index text, feature
  `w|t` with weight 1.0 and, for each character trigram g of `<t>`, feature `c|g` with weight 0.5.
  Each feature string is hashed with 32-bit FNV-1a over its UTF-8 bytes (offset 2166136261,
  prime 16777619); index = h mod 384, sign = -1 if bit 31 of h is set else +1. The vector is the
  signed weighted sum, L2 normalised. Dense score = dot product (cosine).
* Hybrid: Reciprocal Rank Fusion of the BM25 and dense rankings (top 50 candidates each),
  score = sum of 1 / (60 + rank), ranks from 1. Ties in any ranking are broken by chunk id
  ascending.

## Answers and refusals

Checks run in this order; the first that fires decides the refusal reason:

1. `PII_DETECTED`: the question contains a Luhn-valid 13 to 19 digit card number (spaces or
   dashes allowed), an email address, a UK national insurance number, an IBAN or a phone number.
   The question text is never echoed or stored; the audit keeps a redacted copy.
2. `REQUIRES_PROFESSIONAL_ADVICE`: the question asks for legal advice or a decision on a
   specific case (patterns such as "should I", "should we", "is it legal", "legal advice").
3. `OUT_OF_SCOPE`: no question term belongs to the domain lexicon of regulated payments.
4. `NO_EVIDENCE`: support of the best of the top 3 fused chunks is below 0.5, where support is
   the idf weighted share of the question's distinct terms that occur in the chunk (a term
   that occurs in no chunk gets the largest possible idf). Question words are left out of
   this share (not out of retrieval): the stemmed terms `long often quickly soon many much
   happen take place make get given need used held put look most once time frame back`
   (`QUESTION_WORDS` in `regrag/text.py`).
5. `UNSUPPORTED_ANSWER`: the citation checker removed every sentence of the generated answer.

Every answer sentence ends with one or more markers `[doc_id §section]`. A sentence is
supported by a cited chunk when at least 0.6 of the sentence's distinct terms occur in that
chunk, and a marker is valid only if it names a chunk that was retrieved for this request.

## Golden set (`eval/golden.jsonl`)

One JSON object per line: `id`, `question`, `as_of` (null or YYYY-MM-DD), `answerable`,
`expected_chunk_ids` (the relevant set, empty when unanswerable), `expected_refusal` (null or a
reason code), `key_facts` (phrases a correct answer must contain, matched case-insensitively),
`tags`. 79 items: 62 answerable (including 3 that query a superseded version with `as_of`,
4 paraphrases and 1 that needs two sections) and 17 unanswerable (6 NO_EVIDENCE, 4 OUT_OF_SCOPE,
4 REQUIRES_PROFESSIONAL_ADVICE, 3 PII_DETECTED).

## Metric definitions

Retrieval metrics are averaged over the answerable items, binary relevance:

* recall@k = |relevant in top k| / |relevant|; precision@k = |relevant in top k| / k;
  MRR = 1 / rank of the first relevant chunk in the top 10 (0 if none);
  nDCG@10 = DCG@10 / ideal DCG@10 with gain 1 / log2(rank + 1).

Answer metrics:

* citation precision = cited chunks that are relevant / all cited chunks, over answered
  answerable items (micro average).
* citation recall = relevant chunks cited / relevant chunks, over answered answerable items.
* citation coverage = final answer sentences with at least one valid citation / final sentences.
* hallucination rate = answer sentences not supported by any chunk they cite / all answer
  sentences, measured on the generator's output BEFORE the checker removes anything
  (`hallucination_rate_pre`), and on the final answers (`hallucination_rate_residual`).
* refusal recall = unanswerable items refused (any reason) / unanswerable items;
  refusal precision = refused items that are unanswerable / refused items;
  refusal reason accuracy = refused unanswerable items with the expected reason / unanswerable
  items; false refusal rate = answerable items refused / answerable items.
* key-fact recall = key facts found in the final answer / key facts, over all answerable items
  (a refusal finds none).
* latency p50 and p95 of the whole ask path, in milliseconds.

Gate (`eval gate`): fails when recall@5 of the retrieval mode the configuration answers with drops by more than 0.02, the residual
hallucination rate rises by more than 0.02, or refusal recall drops at all, compared with the
baseline report.
