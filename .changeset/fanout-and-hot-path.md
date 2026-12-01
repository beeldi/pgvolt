---
'@core/sync-service': patch
---

Reduce per-shape and per-row overhead on the replication, routing, materializer, and snapshot paths. Commit-tail changes and updates now reuse shared prepared payloads across matching shapes, non-filter updates evaluate shape filters once, `LIKE`/`ILIKE` evaluation runs in linear time without compiling regexes, and snapshot queries avoid unnecessary `pg_typeof` casts and transaction round-trips.
