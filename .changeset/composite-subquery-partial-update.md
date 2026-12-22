---
'@core/sync-service': patch
---

A composite subquery keeps its unchanged selected columns when it reads back a stored update that changed only some of them, after a nested move-in or at startup. The read raised, and the subquery's shape and every shape depending on it were removed, so their clients refetched.
