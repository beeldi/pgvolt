---
'@core/sync-service': patch
---

A where clause, or a subset `order_by`, whose tokens nest far deeper than the 100-level limit is refused with the same 400 before the SQL parser reads it, whatever scheduler stack size the VM was started with. A where clause an existing shape was created with is still read back.
