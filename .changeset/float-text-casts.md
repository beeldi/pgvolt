---
"@core/sync-service": patch
---

A where clause that casts a float to text now compares the text Postgres writes: `1::float8::text` is `1` instead of a `400`, and a float column cast to text gives `1`, `1e+15` or, for a `real`, `0.1` instead of `1.0`, `1.0e15` or `0.10000000149011612`. A shape created before this change keeps the old comparison until it is recreated.
