---
'@core/sync-service': patch
---

Restart a subquery's inner shape when a column it does not read joins or leaves the primary key of its table. The inner shape went on under the old row keys, and the next update or delete of a row it held crashed its materializer.
