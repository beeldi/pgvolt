---
'@core/sync-service': patch
---

Creating a shape on a table with a long transaction open on it no longer stalls the table's other readers and writers. Electric now waits for that transaction before it asks Postgres for a lock on the table, where its queued lock request used to block them for several seconds at a time.
