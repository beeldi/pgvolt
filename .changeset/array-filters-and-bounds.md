---
"@core/sync-service": patch
"@electric-sql/client": patch
---

Live filters now follow Postgres when slicing, concatenating and ordering arrays, and reject results beyond its array limits. The TypeScript client reads arrays with explicit lower bounds into zero-based JavaScript arrays in element order.
