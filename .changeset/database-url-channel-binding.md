---
'@core/sync-service': minor
---

The database URL reads libpq's `channel_binding` option, `disable`, `prefer` or `require`, for the pools and the replication connection. `channel_binding=disable` lets the service log in through a proxy that ends TLS and relays the SCRAM exchange, which Postgres otherwise refuses with `SCRAM channel binding check failed`. Without the option nothing changes. A URL that already had `channel_binding=require`, ignored until now, is refused where the login cannot be bound.
