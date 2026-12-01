---
"@core/sync-service": patch
---

Cache encoded `electric-schema` JSON headers in `EtsInspector` with generation-based invalidation, add a single-pass fast path for `reject_ambiguous_shape_params`, precompute CORS headers and cursor intervals without `DateTime` allocations, build `Api.Response.client_headers/2` directly as a map, skip `Stream.transform` cleanup on unsubscribed non-live responses, and reduce per-change map/string allocations in `LogItems.encode_changes/4`.
