---
'@core/sync-service': minor
'@electric-sql/client': minor
---

A subset can be sorted by a collation: `order_by` accepts `name COLLATE "de-x-icu" DESC`, and `orderByExpr` in the TypeScript client takes `collate` for each column. A collation Postgres refuses is answered with a 400 that names it, and so is a `COLLATE` in a where clause on a type that has no collation.
