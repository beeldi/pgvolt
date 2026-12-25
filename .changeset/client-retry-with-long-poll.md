---
'@electric-sql/client': minor
---

Add the experimental `retryWithLongPoll` option, which retries a long poll that failed or timed out with the same long poll. A `fetchClient` that carries the long polls of many streams in one request needs it: without it, each stream retries with a plain request of its own.
