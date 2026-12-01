---
'@core/sync-service': patch
---

Make the ShapeDb damaged-page recovery test damage a file that holds every page, so a SQLite connection closing late can no longer undo the damage and fail CI at random. No runtime behaviour changes.
