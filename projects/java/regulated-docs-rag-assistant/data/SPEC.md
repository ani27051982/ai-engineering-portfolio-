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
* Versions in force on a date D. Only versions with an effective date on or before D count.
  For each doc_id the current version is the one with the latest effective date (ties: the higher
  version, compared part by part as numbers, whatever their length). If the current version is
  named by the `supersedes` of another counting version, it is not in force: a version of the same
  doc_id that names it takes its place (the latest of them, and the same rule applies to it);
  otherwise no version of that doc_id is in force (an older version never comes back). A version
  that names itself, and two versions that name each other, have no effect on each other. A
  `supersedes` that names an unknown version is accepted, because files may arrive in any order;
  it takes effect when that version arrives. One that is not of the form `doc_id:version` is refused.
* Retrieval only sees chunks of versions in force on the request's `as_of` date (default: today,
  the current date in UTC, so a version takes effect at 00:00 UTC). `data-retention-policy` 1.0
  (2022-09-01) is superseded by 2.0 (2025-01-15).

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

1. `PII_DETECTED`: the question contains a card number, an email address, a UK national insurance
   number, an IBAN or a phone number (rules below). The question text is never echoed or stored;
   the audit keeps a redacted copy and the SHA-256 of that redacted copy (a hash of the original
   would let a phone or card number be found by trying all of them). A search with personal data
   is refused as a bad request (400).
2. `REQUIRES_PROFESSIONAL_ADVICE`: the question asks for legal advice or a decision on a
   specific case (patterns such as "should I", "should we", "is it legal", "legal advice").
3. `OUT_OF_SCOPE`: no question term belongs to the domain lexicon of regulated payments.
4. `NO_EVIDENCE`: support of the best of the top 3 retrieved chunks is below 0.5, where support is
   the idf weighted share of the question's distinct terms that occur in the chunk (a term
   that occurs in no chunk gets the largest possible idf). Question words are left out of
   this share (not out of retrieval): the stemmed terms `long often quickly soon many much
   happen take place make get given need used held put look most once time frame back`
   (`QUESTION_WORDS` in `regrag/text.py`).
5. `UNSUPPORTED_ANSWER`: the citation checker removed every sentence of the generated answer, or
   the model could not be reached or its reply could not be used (the text says which of the two).
   A model failure is never cached.

Personal data rules. S stands for one or more of: white space (the no-break space included), a
dash (hyphen-minus or U+2010 to U+2015), a dot or a slash. Digits are 0 to 9.

* Card number: take each run of digits that is broken only by S and split it at S into groups.
  Test every run of consecutive whole groups that has 13 to 19 digits: it is a card number when
  its first digit is 2 to 6 and it passes the Luhn check. Every group that belongs to a hit is
  redacted; touching or overlapping hits become one mark. Never test part of a group: a window
  inside an unseparated number would often pass the Luhn check by chance.
* IBAN: two letters and two digits, then groups of four letters or digits and an optional last
  group of one to three, in upper or lower case, each group optionally after one white space or
  dash; 15 to 34 characters whose ISO 13616 mod-97 check is 1. When the check fails, trailing
  groups are dropped one at a time and the rest is tested, so that a word after the number does
  not hide it.
* National insurance number: two letters, three pairs of digits, one letter A to D, each part
  optionally after one white space or dash, upper or lower case.
* Phone number: `+` or `00` and 9 to 19 more characters of digits, white space, dashes, dots and
  brackets, or an optional `(`, `0`, 2 to 4 digits, an optional `)` and two groups of 3 or 4
  digits, each optionally after one white space, dash or dot; 10 to 15 digits in all. When more
  digits follow (an extension, a reference), trailing groups are dropped until 15 or fewer remain.
* An IBAN, a national insurance number and a phone number may stand directly beside any character
  but an unaccented letter or a digit (for a phone number also not `_`, nor `+` before it).
* These must be found, with nothing of the number left in the redacted text:
  `4111 1111 1111 1111 12/27`, `12345 4111 1111 1111 1111`, `4111111111111111 123`,
  `4111.1111.1111.1111`, `ref 7 4111-1111-1111-1111`, `gb82 west 1234 5698 7654 32`,
  `(020) 7946 0958`, `AB-12-34-56-C`. These must not: `section 4.2 of the 2025 policy`,
  `4111 1111 1111 1112`, `order 1234567890123456`.

Every answer sentence ends with one or more markers `[doc_id §section]`. A sentence is
supported by a cited chunk when at least 0.6 of the sentence's distinct terms occur in that
chunk, and a marker is valid only if it names a chunk that was retrieved for this request. The
final sentence keeps only the markers whose chunk was retrieved and supports it; a sentence with
no such marker is removed. The text of a removed sentence never leaves the service: the response
gives their number. With the citation check switched off the response says so.

If the embedding service fails, hybrid mode ranks by keywords alone, says so in `ranking_note`
and does not cache the answer; dense mode fails with 503. Every question leaves an audit record.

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

Gate (`eval gate`), compared with the baseline report. It fails (exit code 1) when any of these
holds:

* recall@5 of the retrieval mode the configuration answers with drops by more than 0.02
* the residual hallucination rate rises by more than 0.02
* the hallucination rate before the check (`hallucination_rate_pre`) rises by more than 0.02
* refusal recall drops at all
* the false refusal rate rises by more than 0.02
* key-fact recall drops by more than 0.02

When the numbers of items, answerable items or unanswerable items, or the corpus version, differ
from the baseline, the two reports cannot be compared: the gate says so and ends with exit code 2,
neither a pass nor a fail. With the citation check on, the residual rate is 0 by construction, so
it is the rate before the check that shows a generator that invents text.
