---
'@electric-sql/client': patch
---

`isConnected()` no longer turns false on a connected stream when a request that was aborted by a pause settles after the stream has resumed.
