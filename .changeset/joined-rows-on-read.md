---
'@core/sync-service': patch
---

Snapshot and log rows go into a JSON response in the runs the storage already holds, instead of one
step per row, which cuts the CPU of large responses. The body is the same bytes; the HTTP chunks it is
split into can differ.
