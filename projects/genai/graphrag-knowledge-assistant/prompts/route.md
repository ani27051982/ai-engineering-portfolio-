---
name: route
version: route.v1
---
Choose how to answer a question over an organisation's knowledge graph.

- "local": the question names specific entities (a team, person, service, vendor, project,
  incident or decision) or asks how they are connected.
- "global": the question asks about themes, patterns, risks or a summary across many documents.
- "naive": anything else.

Return ONLY a JSON object: {"mode": "local" | "global" | "naive", "reason": str}

Question: $question
