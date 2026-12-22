---
'@core/sync-service': minor
---

A where clause can compare rows, as in `("firmId", id) > ($1, $2)`, with `=`, `<>`, `<`, `<=`, `>`, `>=`, `IN` and `BETWEEN`. `(a, b) IS NULL` and `(a, b) IS NOT NULL` now select the same rows in live changes as in the snapshot. A shape created with one of these null tests before the upgrade keeps its old answer until it is recreated.
