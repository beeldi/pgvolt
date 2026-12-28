---
'@core/elixir-client': patch
---

Concurrent polls keep rejecting expired handles while one poll retries without its expired handle parameter. Direct polls now finish stale retries internally. Empty arrays count toward the six-dimension limit.
