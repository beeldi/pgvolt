---
'@core/sync-service': patch
---

New shapes whose filter compares text for equality or subquery membership over a column with a nondeterministic collation, such as a case-insensitive ICU collation, are refused with a 400. Add `COLLATE "C"` to the column to compare bytes. Existing shapes keep their handle.
