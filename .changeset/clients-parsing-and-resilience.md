---
'@electric-sql/client': patch
'@core/elixir-client': patch
---

Speed up TypeScript client message parsing and response body reading by replacing the recursive `JSON.parse` reviver with a flat post-parse walk, a per-schema compiled row transformer with prototype-safe key lookups, and cached consumed response text that avoids re-encoding and re-decoding bodies. In the Elixir client, accumulate response chunks via O(N) iodata with a pre-append size check, clamp the retry backoff exponent to prevent bignum allocations on high retry counts, and add bounded positive jitter (up to 10%, capped at 5 seconds) to `Retry-After` waits.
