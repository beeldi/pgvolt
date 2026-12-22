---
'@core/sync-service': patch
---

A database URL whose host is an IP address is dialled in the family of that address, whatever `ELECTRIC_DATABASE_USE_IPV6` says. An IPv6 address used to need that option, and an IPv4 one was tried over IPv6 with it.
