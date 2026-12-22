---
'@electric-sql/client': patch
---

`snakeCamelMapper` maps a column whose segment ends with a digit, such as `address2_id`, back to its own name, where `address2Id` used to be sent as `address2id`.
