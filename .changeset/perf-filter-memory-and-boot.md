---
"@core/sync-service": patch
---

Intern identical filter residual clauses and shape metadata templates per table in ETS, omit empty leaf entries in `where_cond_table`, compact equality index rows, deduplicate shared residual evaluation per leaf node, and replace O(N) routing-memo table scans with O(1) generation invalidation.
