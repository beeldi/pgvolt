---
'@core/sync-service': patch
---

The service tries its database connection options once at start-up when the replication connection and the pools have the same ones, which is the default. It used to try them twice.
