---
'@core/sync-service': patch
---

Serving a snapshot or log chunk that holds one large row costs time linear in the row's size. The finalized snapshot reader no longer re-splits the pending part of a long line on every 64 KiB block, and the log readers read the rest of a large entry, or of its key, at once instead of in 64 KiB appends.
