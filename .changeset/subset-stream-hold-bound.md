---
'@core/sync-service': patch
---

A streamed subset response keeps its snapshot-pool connection and transaction for at most 5 seconds. When the client is still reading after that, the service reads the remaining rows into memory, commits, and returns the connection to the pool. Set `ELECTRIC_SUBSET_STREAM_HOLD_TIME` to change the time.
