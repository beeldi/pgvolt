---
'@core/sync-service': patch
---

Sentry error reports keep only a listed set of logger metadata keys, and redact credentials in the request query string, its parameters and URL headers. The router options carry the API secret as a function that returns it; the router still accepts a string.
