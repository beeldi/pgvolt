---
"@core/sync-service": patch
---

With `full_xid_source_positions` on, a provenance anchor fetch that fails or cannot start in time is fetched again until the 30 second refresh deadline, instead of stopping replication at once and restarting every shape.
