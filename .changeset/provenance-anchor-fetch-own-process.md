---
"@core/sync-service": patch
---

With `full_xid_source_positions` on, the replication client fetches its provenance anchor in a monitored process of its own instead of a task under the stack task supervisor, so a loaded node can no longer kill the fetch before it starts, and a stop of the shape processes no longer stops it.
