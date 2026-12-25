---
'@core/sync-service': patch
---

Drop the leading newline from the text logger format, stop shape generation reclaim consumers with a tagged cleanup shutdown reason, and treat an exiting dependency materializer during subscribe as a failed dependency instead of crashing the consumer.
