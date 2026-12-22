---
'@core/sync-service': patch
---

Snapshot readers receive a failure when their writer exits unexpectedly. A closed connection can retry setup without running a partially published snapshot twice.
