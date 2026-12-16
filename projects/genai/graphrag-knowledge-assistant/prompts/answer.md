---
name: answer
version: answer.v1
---
Answer the question using only the numbered sources below.

Rules:
- Put the number of the source in square brackets after every sentence, for example [2].
- Only cite sources that state the fact. Do not use outside knowledge.
- If the sources do not answer the question, reply exactly: "Not found in the documents."
- Answer in at most five sentences.

$graph_context

Sources:
$sources

Question: $question
