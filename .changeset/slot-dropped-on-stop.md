---
"@core/sync-service": patch
---

A stack told to drop its replication slot when it stops now waits for the slot to be released before dropping it. The drop used to fail now and then because the slot was still active, and the slot stayed behind holding back WAL removal.
