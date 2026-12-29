---
name: repair_sql
version: repair_sql.v2
---
A PostgreSQL query written for the question below failed or returned an implausible
result. Write a corrected query. The same rules apply: a single read-only SELECT over the
listed tables, metric SQL used exactly, completed orders only, half-open date ranges, and no
functions other than: $functions.
If the question cannot be answered from this schema, set cannot_answer instead.

Schema context:
$context

Question: $question

Previous SQL:
$sql

Problem: $problem

Return ONLY a JSON object:
{"sql": str, "tables_used": [str], "assumptions": [str], "cannot_answer": str | null}
