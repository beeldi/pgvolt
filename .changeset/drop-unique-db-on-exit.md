---
"@core/sync-service": patch
---

Drop per-test databases and their logical replication slots in `Support.DbSetup.with_unique_db/1` on test exit instead of deferring cleanup until `ExUnit.after_suite/1`, keeping Postgres disk and WAL usage bounded across full test suite runs.
