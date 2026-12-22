---
'@core/sync-service': patch
---

A subset whose where fails to cast a row value while the query runs now answers 400 with a fixed message, `a cast in the subset where failed on a row value`, instead of the database's error text. Errors about the request's own literals keep their message.
