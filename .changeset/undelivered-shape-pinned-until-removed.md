---
'@core/sync-service': patch
---

A shape that did not receive a transaction now holds the replication flush boundary until its removal goes through, whatever made its consumer exit. Until now a consumer that crashed or asked for its own removal released the boundary as soon as the removal was scheduled, so a restart in between restored the shape without the transaction and Postgres never sent it again.

A consumer that suspends while a transaction is handed out gets it redelivered, and one already started in its place is kept. A shape whose consumer is dead reports `global_last_seen_lsn` only up to the end of its own log. Router worker replies already received are read before a gather is declared stalled. The log collector's wait to remove shapes ends at its deadline even while a ShapeDb checkout is pending, and the readers of the shapes it had removed are still notified.
