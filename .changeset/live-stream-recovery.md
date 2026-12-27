---
'@electric-sql/client': patch
---

Shape streams release visibility listeners on abort or terminal errors. Live requests now allow error bodies to keep arriving before handling a retry or shape rotation, and SSE message parsing failures reach the error handler at the last committed offset.
