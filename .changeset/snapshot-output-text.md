---
'@core/sync-service': patch
---

A snapshot writes `inet` columns and columns of a domain type as logical replication sends them, so a row keeps one key from the snapshot to its later changes. With such a column in the primary key, or in a table without one, a deleted or moved-out row stayed in the shape. Shapes created before this release keep their keys until they are recreated.
