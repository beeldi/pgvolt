---
'@core/sync-service': patch
---

Traces and Sentry mask credentials in the query string of a URL held by any request header, such as `Referer`. Before, traces exported the `Referer` as sent and Sentry checked five named headers. An integer request value that does not fit in 64 bits is exported to traces as text instead of as a different number.
