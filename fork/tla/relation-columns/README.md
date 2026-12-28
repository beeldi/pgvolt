# Relation columns

`RelationColumns.tla` models how the shape log collector ends the shapes of a table whose key, collation or
generated column changed. No relation message shows such a change, so the collector compares the columns the
inspector had cached with the ones it reads again. The model covers failed catalog reads, restarts and a purge in
between.

Checked against the collector of the commit that adds this folder (`fixed`) and the one before it (`head`). Each
action names what it traces to:

- `lib/electric/replication/shape_log_collector.ex`: `handle_relation/2`, `refresh_tables/2`,
  `refresh_partition_roots/3`, `compare_columns/2`, `init/1`;
- `lib/electric/replication/persistent_replication_state.ex`: what `set_tracked_relations/2` writes;
- `lib/electric/postgres/inspector/ets_inspector.ex`: the cache, and its copy on disk, which each miss writes whole;
- `lib/electric/shapes/consumer.ex`: a consumer that ends its shape on a relation and cleans the table;
- `lib/electric/connection/manager.ex`: the purge.

## Instance

Two tables, a partition (`leaf`) and the table above it (`root`), with one shape on each. The stream describes the
partition only. Two changes of a schema, two writes and two faults, in any order. A fault is a failed catalog read, a
restart of the collector alone or with the inspector, or a purge.

## Rules

| rule           | what is promised                                                                                                          |
| -------------- | ------------------------------------------------------------------------------------------------------------------------- |
| `NoStaleShape` | no shape gets a write made under columns newer than the ones it was built with                                            |
| `NothingLeft`  | with every write handled, storage holds no columns still to compare, which would end a shape for a change it did not miss |

## Runs

TLC v1.7.4, breadth first, on a Linux host.

| run                        | what differs from the code                                     | rules          | result             | distinct states |
| -------------------------- | -------------------------------------------------------------- | -------------- | ------------------ | --------------: |
| `head`                     | the old columns are in the collector's memory only             | `NoStaleShape` | violated           |          36,044 |
| `fixed`                    | nothing                                                        | both           | holds              |          56,588 |
| `alt-save-on-failure`      | they are written when a catalog read fails                     | `NoStaleShape` | violated           |          39,684 |
| `ctl-save-after-clean`     | they are written after the cache is cleaned                    | `NoStaleShape` | violated (control) |          40,098 |
| `ctl-clear-before-publish` | they are dropped once compared, before the change is published | `NoStaleShape` | violated (control) |          48,073 |
| `ctl-never-cleared`        | they are never dropped                                         | `NothingLeft`  | violated (control) |          18,003 |
| `ctl-purge-keeps-store`    | a purge leaves them in storage                                 | `NothingLeft`  | violated (control) |             393 |

A run that violates a rule stops there, so its count is not the size of the instance.

## Bug

### A restart before the comparison loses the old columns

1. A column joins the primary key of a table, and a row is written.
2. The collector gets the relation, notes the cached columns in memory and cleans the table from the inspector's
   cache. The next miss on any table writes the cache to disk without it.
3. The service restarts, or the collector crashes, before the change is published. The memory is gone, and the cache
   has no old columns either.
4. Postgres sends the relation again. The collector notes the columns it reads now as the old ones, finds no
   difference, and the shapes go on under the old key.

Run: `head`. The replays are in `packages/sync-service/test/electric/replication/shape_log_collector_test.exs`: "a
first relation redelivered after a restart still ends the shapes whose column changed since they were built" and "a
first relation whose routing failed still ends the shapes whose column changed since they were built".

The fix writes the old columns to storage before the clean, and drops them with the write that records the relation
as handled. Writing them only when a read fails (`alt-save-on-failure`) misses a crash between the clean and the
read.

## Where the model was wrong

Nowhere found: `head` breaks on the path the replays take, and `fixed` holds.

## What it leaves out

- A snapshot that fails because its table just changed: its consumer cleans the cache too, before the collector has
  compared the table.
- The tracker's own comparison of two relation messages, which sees types and names.
- Several shapes on one table, subqueries, and the order in which consumers end.
- Liveness: no action is fair, so the model never says that a paused relation is handled in the end.
