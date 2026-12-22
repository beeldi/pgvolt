---
'@core/sync-service': patch
---

A request that arrives while another one creates the same shape is served from the new shape. It could find the handle before the service had recorded the shape, and was then told to refetch.
