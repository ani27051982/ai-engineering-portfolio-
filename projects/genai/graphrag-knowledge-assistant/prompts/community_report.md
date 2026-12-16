---
name: community_report
version: community_report.v1
---
You write a short report about one community of a knowledge graph built from internal
engineering documents. The community's entities, relations and claims are listed below;
each line ends with the ids of the source chunks in brackets.

Return ONLY a JSON object:
{"title": str, "summary": str, "rating": number 0-10 (how important this community is to
 the organisation's risk and delivery), "findings": [{"summary": str, "explanation": str,
 "chunk_ids": [chunk ids from the brackets that support it]}]}

Write at most $max_findings findings. Every finding must cite at least one chunk id from the
lists below and must only state what those lines say.

Entities:
$entities

Relations:
$relations

Claims:
$claims
