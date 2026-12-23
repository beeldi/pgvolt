---
'@core/sync-service': patch
---

The client address that traces and telemetry record is read from the forwarding headers (`Forwarded`, `X-Forwarded-For`, `X-Client-IP`, `X-Real-IP`) only when there are at most 8 of them holding at most 1 KB together. Otherwise the address of the connection's peer is kept.
