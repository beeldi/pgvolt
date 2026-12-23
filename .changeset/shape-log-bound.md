---
'@core/sync-service': patch
'@core/electric-telemetry': patch
---

`ELECTRIC_SHAPE_LOG_MAX_BYTES` bounds the bytes of log a shape holds: past it the shape is reported, and with `ELECTRIC_SHAPE_LOG_BOUND_MODE=enforce` removed so its clients load a fresh snapshot instead of replaying the whole log.
