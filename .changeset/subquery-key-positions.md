---
"@core/sync-service": patch
---

Subquery filters now support repeated columns in a composite key and reject JSON arrays that PostgreSQL cannot compare. Routing a key containing dates or times no longer scans every member of the subquery.
