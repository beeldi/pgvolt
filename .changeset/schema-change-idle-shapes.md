---
'@core/sync-service': patch
---

A schema change no longer starts a consumer for each idle shape of the table only to stop it. The
service removes those shapes directly, so a migration of a table with many shapes holds up the
changes of the other tables for less time. With
`ELECTRIC_SHAPE_DB_EXCLUSIVE_MODE`, that removal waits for a lock another process holds on the shape
catalog instead of failing on it.
