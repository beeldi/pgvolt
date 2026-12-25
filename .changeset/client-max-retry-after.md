---
'@electric-sql/client': minor
---

Add the experimental `backoffOptions.maxRetryAfter`, the longest wait in milliseconds that a `Retry-After` header can ask for. Without it nothing changes: a number of seconds is followed whatever its size, and one past the longest timer the runtime has makes the client retry at once.
