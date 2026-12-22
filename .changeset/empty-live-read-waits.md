---
'@core/sync-service': patch
---

A live request that finds no rows after its offset, though the shape has a later one, waits for the next change and gets it at once. It used to miss that change and answer only at the end of the long poll. A request that is woken for nothing also keeps its first deadline, where each wake used to start the timeout again. A connection no longer stays subscribed to a shape after a live request learned that it was replaced.
