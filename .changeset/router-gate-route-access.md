---
'@core/sync-service': patch
---

The secret check of `Electric.Plug.Router` reads an access level each route declares instead of the matched path, so it holds when another `Plug.Router` forwards to the router under a prefix. A route that declares no access level needs the secret.
