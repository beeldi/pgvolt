---
'@core/sync-service': patch
---

Keep the columns a table's shapes were built with through a restart, until they are compared with the altered ones. A restart while replication was paused on a failed catalog read, or a crash while the change was routed, lost them, and the shapes went on under the old key, collation or generated column.
