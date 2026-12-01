---
'@core/sync-service': patch
---

Shard `sync_service_tests.yml` pg18 unit/integration lanes across 3 ExUnit partitions and add a persisted `EtsInspector` column-info contract test guarding against silent shape wipeouts on schema-cache upgrades.
