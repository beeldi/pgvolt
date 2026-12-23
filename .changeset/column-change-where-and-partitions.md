---
"@core/sync-service": patch
---

A shape now starts over when a column its `where` clause reads changes type, when a column changes before anything is written to the table, and when a partitioned table changes. In each case the shape used to go on with the old column type, and could miss rows. The same goes for a column that gets another collation or another place in the primary key, or that is generated from another column.
