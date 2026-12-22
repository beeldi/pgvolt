---
'@core/elixir-client': minor
---

`Electric.Client.Message.ChangeMessage` has a `columns` field that lists the columns the server sent. When rows are mapped to a struct, it tells a column that an update set to `NULL` from a column the update did not carry.
