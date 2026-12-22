---
'@core/sync-service': patch
---

`ILIKE` folds the case of the text once per evaluation instead of once for every `%`-separated part of the pattern, so a pattern with many `%` parts costs time linear in the text, as with `LIKE`. A `LIKE` or `ILIKE` pattern part that has to be retried at a great many offsets of the text (one that mixes literals with `_`, or for `ILIKE` holds a non-ASCII letter) now stops after a step budget: a row it cannot finish is treated as one the where clause cannot evaluate, and a constant fold of it is refused.
