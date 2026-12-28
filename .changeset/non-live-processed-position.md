---
'@core/sync-service': patch
---

The `global_last_seen_lsn` of a non-live response no longer names a transaction that was processed while the request was reading the shape's offset and that the response does not hold. A request served from disk alone, or one that waited because its offset was ahead of the shape's log, reports the end of the log it read.
