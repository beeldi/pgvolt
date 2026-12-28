---
'@core/sync-service': patch
---

`ELECTRIC_TELEMETRY_REDACT_REQUEST_VALUES` now covers the paths that still exported request values. A failed move-in query, a shape consumer crash and a failed catalog write log the type of the error, without its message, the arguments of its stack frames or the shape's predicate. Sentry keeps only the request headers that traces allow, without `Referer`, instead of dropping five named ones. A streaming error keeps its operation and error type in Sentry, and a request body that gives subset fields both at its top level and under `subset` has all of them summarized in traces.
