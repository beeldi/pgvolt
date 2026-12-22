---
"@core/sync-service": patch
---

A shape on a partitioned table now receives the changes written to partitions that are partitioned themselves. It used to get its initial rows and nothing after.
