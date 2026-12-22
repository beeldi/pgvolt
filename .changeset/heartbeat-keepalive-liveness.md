---
'@core/sync-service': patch
---

With `ELECTRIC_REPLICATION_HEARTBEAT_INTERVAL` set, Electric no longer requests logical decoding messages when it starts replication, so messages other database logins write are no longer sent to it. A heartbeat now keeps the stream active through the keepalive Postgres sends once it has decoded the heartbeat.
