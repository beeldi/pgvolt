---
'@core/sync-service': patch
---

Default the SQLite shape catalog to `PRAGMA synchronous = NORMAL` and upgrade its schema to version 5 (`WITHOUT ROWID` with redundant indexes removed and indexed `source_positions`), isolate poison-pill catalog write failures per entry via savepoints, batch transaction-journal commits and boot scans with sealed-generation metadata sidecars, add rolling generations, online reclamation, vectored reads, and shard preparation deduplication to the payload arena and router workers, and cut redundant syncs and line-by-line reads in file storage.
