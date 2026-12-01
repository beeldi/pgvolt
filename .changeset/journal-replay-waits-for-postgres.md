---
'@core/sync-service': patch
---

A Postgres restart during the boot replay of the transaction journal no longer takes the whole service down. Replaying a relation or the keys of a transaction asks Postgres, and a refused connection there crashed the shape log collector, which stopped the application. The collector now stays up and not ready, retries the event every second until Postgres answers, and goes on where the replay stopped. A journal generation the writer reclaimed meanwhile, which it does only once the consumers hold its transactions durably or when it holds none, is skipped; a generation missing for any other reason stops the collector, since Postgres will not send its transactions again.
