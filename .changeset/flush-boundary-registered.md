---
'@core/sync-service': patch
---

The position confirmed to Postgres now waits until every shape a transaction reached has flushed it. A flush from a later commit delivered ahead of an earlier one, or the first half of a key change ending a transaction, no longer confirms rows that are not on disk yet.
