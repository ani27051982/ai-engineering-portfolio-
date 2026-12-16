---
name: global_map
version: global_map.v1
---
You are given one report about a group of related entities in an organisation's documents.
List the points from this report that help answer the question.

Return ONLY a JSON object: {"points": [{"description": str, "score": integer 0-100 (how much
the point helps answer the question), "chunk_ids": [chunk ids cited by the finding]}]}
Return {"points": []} if the report does not help.

Question: $question

Report:
$report
