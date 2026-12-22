---
'@core/sync-service': patch
---

Without `ELECTRIC_OTLP_ENDPOINT` the tracing SDK is disabled, so a request or a transaction no
longer records spans that nothing exports. The trace context of a request is still read and passed
on. An error reported to Sentry has a trace id only if the request came with one; it keeps its
request id.
