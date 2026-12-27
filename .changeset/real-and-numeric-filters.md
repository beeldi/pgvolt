---
"@core/sync-service": patch
---

Live filters now round explicit real casts to single precision, keep the scale of numeric columns cast to text and distinguish numeric zero from underflow. Interval filters accept a trailing AGO attached to a clock field.
