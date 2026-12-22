---
'@core/sync-service': patch
---

A live long poll over HTTP/1 whose client closes the connection now ends at once and gives back its admission permit, as an HTTP/2 stream reset already did, instead of holding it until the long-poll timeout.
