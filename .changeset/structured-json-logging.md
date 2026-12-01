---
'@core/sync-service': patch
---

Add opt-in `ELECTRIC_LOG_FORMAT=json` structured logging (`Electric.Logger.JsonFormatter`) emitting single-line Cloud Logging JSON entries with native `severity` (`DEBUG` through `EMERGENCY`) and ANSI codes stripped while keeping `text` as the default.
