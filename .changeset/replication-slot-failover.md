---
"@core/sync-service": minor
---

`ELECTRIC_REPLICATION_SLOT_FAILOVER=true` makes the replication slot a failover slot on PostgreSQL 17 and later, so a standby that synchronizes slots still has it after a promotion. A slot that already exists is converted in place. Off by default.
