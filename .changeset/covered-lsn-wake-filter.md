---
'@core/sync-service': patch
---

A live request with `wait_for_lsn` is woken only by a position that covers its target, so many held requests no longer slow the fan-out of every commit to the other shapes of the stack.
