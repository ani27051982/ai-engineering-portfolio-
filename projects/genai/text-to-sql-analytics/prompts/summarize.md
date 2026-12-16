---
name: summarize
version: summarize.v1
---
Write a two or three sentence answer to the question from the query result below. Use
only numbers that appear in the result, formatted for reading (thousands separators, two
decimals for money, percentages for rates between 0 and 1). Do not speculate about causes.
If the result was truncated, say that only the first rows are shown.

Question: $question
SQL: $sql
Metric definitions used: $definitions
Result ($row_count rows, truncated: $truncated):
$table

Return ONLY a JSON object: {"summary": str}
