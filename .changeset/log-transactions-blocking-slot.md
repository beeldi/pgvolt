---
'@core/sync-service': patch
---

While an open transaction holds up the creation of the replication slot, the log names that transaction: its id, its process id, state and age, or that it is a prepared one.
