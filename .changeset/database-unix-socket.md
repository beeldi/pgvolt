---
'@core/sync-service': minor
---

The database URL can name the directory of a Unix socket, as `postgresql://user:password@/db?host=/var/run/postgresql`. The connection then uses neither TLS nor the TCP options. A URL without a password works where Postgres asks for none.
