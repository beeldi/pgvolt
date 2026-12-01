---
'@core/sync-service': patch
'@core/elixir-client': patch
'@electric-sql/client': patch
---

Tighten regression tests and the oracle shape checker so each test fails when the behaviour it guards breaks. No runtime behaviour changes for callers.
