---
'@core/sync-service': patch
---

A shape or subset where clause is refused with a 400 when its evaluation tree would hold more than 150,000 terms, counting again each operand that `IN`, `BETWEEN SYMMETRIC` and `IS DISTINCT FROM` repeat. A where clause an existing shape was created with is still read back.
