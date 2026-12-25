---
'@electric-sql/client': patch
---

When a subset snapshot request is answered with a 409 that moves the shape to a new handle, the stream now rotates as it does for its own requests: subscribers receive `must-refetch` before the subset's rows, so a `Shape` drops the rows of the superseded shape. A snapshot response for a handle the stream has rotated away from is fetched again.
