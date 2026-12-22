---
'@core/sync-service': patch
---

New shapes are refused with a 400 when a bigint constant past ±2^53 reaches a numeric or floating point comparison through arithmetic on literals, a cast or an array, as a bare literal already was. The `^` operator computes in double precision, as Postgres does, so a power past the double range is an error.
