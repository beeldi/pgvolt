---
'@core/sync-service': patch
---

A shape whose where clause overlaps an array column with a multidimensional constant, such as `col && '{{a,b}}'` or a `$1` bound to one, now receives every change to a row that shares any one element with the constant. It used to miss the inserts, updates and deletes of rows that shared only part of a row of the constant.
