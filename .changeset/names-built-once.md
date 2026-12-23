---
'@core/sync-service': patch
---

The names of the per-stack tables and registries, which every request looks up several times, are no
longer rebuilt from the module name on each lookup.
