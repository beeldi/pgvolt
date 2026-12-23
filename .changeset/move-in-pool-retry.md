---
'@core/sync-service': patch
---

A subquery shape whose move-in query cannot get a snapshot connection in time retries the query with backoff, up to ten attempts, instead of being removed with every shape built on it, so its clients no longer have to refetch.
