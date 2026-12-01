---
'@core/sync-service': patch
---

A shape whose where clause, in the normalised form the service keeps, is longer than the SQL parser reads keeps its parsed clause in the routing filter. Removing such a shape parsed the kept text again, which the parser refused, and the removal raised.
