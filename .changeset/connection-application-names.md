---
'@core/sync-service': patch
---

Every connection to Postgres carries an `application_name` for its role (`electric-replication`, `electric-admin`, `electric-snapshot`), so `pg_stat_activity` and a slow query log show which queries are the service's.
