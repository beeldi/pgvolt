---
'@core/sync-service': patch
---

An instance that creates a replication slot over shapes from an earlier one stops serving those shapes as soon as it records their purge. It served them read-only, with the new slot's position, until its snapshot pool connected.
