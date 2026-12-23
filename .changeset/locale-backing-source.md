---
'@core/sync-service': patch
---

A locale-projected column is served from its generated `<column>_<locale>` column only when Postgres records that column as computed from the projected column alone. Any other generated column with that name is ignored, and the column is served as stored.
