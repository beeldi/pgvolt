---
'@core/sync-service': patch
---

With the shared payload arena on, a reclaim scan of the shape logs now runs only for generations no earlier scan found referenced, online and at boot, and rescans referenced ones at most once an hour. A response still reading a log that compaction has replaced fails and is retried instead of discarding the shape when its arena generation has been reclaimed.
