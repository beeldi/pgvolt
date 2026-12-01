---
"@core/sync-service": patch
---

Require byte-order collation for text ordering in new live shape filters. Use `COLLATE "C"` to set byte order when the column uses a locale collation.
