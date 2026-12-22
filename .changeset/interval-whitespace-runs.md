---
'@core/sync-service': patch
---

Interval text in where clauses and subset parameters is parsed with whitespace runs collapsed, so a long run of spaces no longer costs time quadratic in its length. Interval text longer than 1024 bytes once collapsed is refused, as Postgres refuses it.
