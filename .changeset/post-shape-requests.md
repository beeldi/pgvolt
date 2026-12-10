---
"@core/sync-service": minor
---

Add an opt-in `post_shape_requests` feature flag (`ELECTRIC_FEATURE_FLAGS=post_shape_requests`) that allows `POST /v1/shape` with `Content-Type: application/json` to pass shape and tailing parameters in the JSON request body instead of the URL query string, bounded by `ELECTRIC_MAX_SHAPE_REQUEST_BODY_BYTES` (default 256 KiB). Requests normalize to the same shape definition and handle as equivalent `GET /v1/shape` requests, unconditionally emit `no-store` cache headers without `ETag`, reject query-vs-body parameter conflicts, and preserve baseline subset-only `POST /v1/shape` behaviour when the flag is off or when non-credential parameters appear in the query string. Also harden column-list validation so non-string list items return `400` cleanly on both `GET` and `POST`.
