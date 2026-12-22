---
'@core/sync-service': patch
---

A shape's log lines are stored for live readers once. Every commit used to store again all the lines
since the last flush, so many small transactions on one shape cost more CPU the more of them a flush
covered.
