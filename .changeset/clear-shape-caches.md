---
'@electric-sql/client': minor
---

Add `clearShapeCaches()`, which forgets what the client keeps about every shape in memory and in `localStorage`, to call when a user signs out. A response that was still being parsed when its stream was aborted no longer records anything there.
