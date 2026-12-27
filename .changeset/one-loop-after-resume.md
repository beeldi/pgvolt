---
'@electric-sql/client': patch
---

Keep one request loop when a stream is paused and resumed while the loop waits on its headers, a subscriber, a backoff or `onError`. Such a stream ran two loops, delivered each change twice and could ask `onError` twice for one failure. The retry after a 409 also keeps its cache buster through a pause.
