---
'@core/sync-service': patch
---

A subset `order_by` accepts sort keys only. A value that carries a clause after them (LIMIT, OFFSET, FETCH, FOR UPDATE) is refused with a 400, and the ORDER BY the service runs is rebuilt from the checked sort keys alone.
