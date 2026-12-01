---
"@core/sync-service": patch
---

New shape filters return HTTP 400 for numeric literals past 15 significant digits and for implicit conversions of bigint literals outside the exact float64 integer range. In the normal double range, row values with up to 15 significant digits compare exactly against an accepted numeric literal, and longer row values round to the nearest double as upstream does, so they can compare equal to a literal that differs past the 15th digit. Numeric arithmetic uses binary floating point.
