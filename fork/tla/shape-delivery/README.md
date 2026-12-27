# Shape delivery

`ShapeDelivery.tla` models how a commit reaches the consumers of two shapes while those consumers suspend, exit and are
started again and the cleaner removes shapes, and what the collector then tells Postgres (the flush boundary) and the
readers (`global_last_seen_lsn`).

Checked against this fork's sync service. Each action names the function it traces to:

- `lib/electric/shapes/consumer_registry.ex`: the lookup of every consumer, the monitor and send, the retry of the
  suspended ones;
- `lib/electric/shapes/consumer.ex`: applying an event, flushing, suspending, exiting;
- `lib/electric/replication/shape_log_collector.ex` and `shape_log_collector/flush_tracker.ex`: the end of a publish,
  flush pins, a writer's DOWN, the stall check, a shape's removal, the boundary;
- `lib/electric/shape_cache.ex` and `shape_cache/shape_cleaner.ex`: starting a consumer, the removal chain;
- `lib/electric/shapes/api.ex`: the position a response reports.

## Instance

Two shapes, both with a change in every commit. Two commits, four consumer starts per shape, two suspends and two
faults; `fix-c3` has three commits, three starts, one suspend and two faults. A fault is a consumer that exits, idle or
on an event: with a reason a teardown also gives (`:shutdown`, `:killed`), asking for its shape's removal
(`{:shutdown, :cleanup}`), or by a crash. A consumer may also be started from outside the broadcast, by a request or by
another router worker.

## Rules

| rule              | what is promised                                                                                     |
| ----------------- | ---------------------------------------------------------------------------------------------------- |
| `NoPassedGap`     | the slot never passes a commit that a served shape does not hold on disk                             |
| `NoHole`          | a served shape's log never holds a commit without the ones before it                                 |
| `ServedFrontier`  | a reader is told `global_last_seen_lsn` T only by a log that holds every commit up to T              |
| `OneWriter`       | a served shape never has two running consumers                                                       |
| `RemovedUnpinned` | a removed shape holds no part of the flush boundary                                                  |
| `CaughtUp`        | once the faults and suspends stop, the slot reaches the last commit (liveness, `System` weakly fair) |

## Variants

- The fix has four parts. The code before it had none.
  - `redeliver`: a consumer that is gone and left no dead registry entry had suspended, so its event goes to the next one.
  - `keepNext`: the retry deletes no registry entry, so it finds a consumer started in place of the suspended one.
  - `pinUntilRemoved`: a shape that did not get a commit holds the boundary until its removal.
  - `deadFrontier`: a shape whose registered consumer is dead is vouched for only up to the end of its log.
- The controls take out one part of the fix each, or break what surrounds it: `keepRemovedPin` (a removal leaves its
  flush pin) and `noStallCheck` (nothing asks again for the removal of a shape left pinned).

## Runs

TLC v1.7.4, breadth first. The count of a violated run depends on how many workers it had.

| run                   | variants                  | rules             | result             | distinct states |
| --------------------- | ------------------------- | ----------------- | ------------------ | --------------: |
| `fix-c2`              | the fix                   | the first five    | holds              |       9,656,361 |
| `fix-c3`              | the fix                   | the first five    | holds              |      10,808,543 |
| `fix-progress`        | the fix                   | `CaughtUp`        | holds              |       9,656,361 |
| `ctl-redeliver`       | without `redeliver`       | `NoHole`          | violated (control) |         139,256 |
| `ctl-keepNext`        | without `keepNext`        | `OneWriter`       | violated (control) |          22,664 |
| `ctl-pinUntilRemoved` | without `pinUntilRemoved` | `NoPassedGap`     | violated (control) |          13,607 |
| `ctl-deadFrontier`    | without `deadFrontier`    | `ServedFrontier`  | violated (control) |           7,128 |
| `ctl-keepRemovedPin`  | the fix, `keepRemovedPin` | `RemovedUnpinned` | violated (control) |          13,103 |
| `ctl-noStallCheck`    | the fix, `noStallCheck`   | `CaughtUp`        | violated (control) |         970,323 |

## Bugs

All four are fixed in this tree, each with an ExUnit test that fails on the code before.

### A shape that asked for its removal lets the slot pass what it lacks

1. A consumer stops with `{:shutdown, :cleanup}` on a commit. Its shape's removal is only scheduled.
2. The collector takes the removal as done and does not pin the commit; the slot passes it.
3. The service stops before the removal runs. The next start restores the shape from storage without the commit, and
   Postgres does not send it again: every reader of the shape misses it for good.

Run: `ctl-pinUntilRemoved`. Fix: `pinUntilRemoved`. Test: "holds the boundary for a shape that asked for its removal until the
removal lands" (`shape_log_collector_test.exs`).

### A consumer that suspends between its lookup and its monitor misses the commit

1. The registry looks up every consumer before it monitors the first one, and starting a missing one takes a while.
   Meanwhile a consumer already looked up suspends.
2. Its monitor answers `:noproc`, as for a killed process. The commit is not sent again; the shape is only pinned.
3. The next commit starts a consumer for the shape, which appends it. Its flush completes the pin: the log holds the
   second commit without the first, and the slot passes both.

Run: `ctl-redeliver`. Fix: `redeliver`. Test: "redelivers to a consumer that suspended between its lookup and its monitor"
(`consumer_registry_test.exs`).

### The retry drops a consumer already started in place of the suspended one

1. A consumer suspends on a commit. Before the retry, a request or another router worker starts the next one.
2. The retry deletes the shape's registry entry whoever it belongs to, and starts a third consumer: two processes
   write the same log.

Run: `ctl-keepNext`. Fix: `keepNext`. Test: "retries on the consumer already started in place of the one that suspended"
(`consumer_registry_test.exs`).

### A reader is told a log is complete up to a commit it lacks

1. A consumer exits on a commit with a reason a teardown also gives. Its shape is kept for the stall check to rule on.
2. The collector publishes the commit as processed. Until the stall check rules, a request for the shape gets
   `up-to-date` with a `global_last_seen_lsn` past the commit, from a log without it.

Run: `ctl-deadFrontier`. Fix: `deadFrontier`. Test: "vouches for a shape whose consumer is dead only up to the end of its
log" (`api_test.exs`, `multiplex_web_socket_test.exs`).

## Where the model was wrong

- In the first version a broadcast whose shapes were all gone never ended, so `CaughtUp` failed on the fix and the
  states after it were never reached. `Answered` and the `finalize` phase replaced it, and every run was done again.

## What it leaves out

- Bounds: two shapes, two or three commits of one fragment, two faults, two suspends.
- The router workers: a broadcast is one actor, and no two commits are gathered at once. The age of a gather, checked
  before the acks already received were read, is covered by a test only.
- A restart of the service: `NoPassedGap` states what one would find, and no action takes it.
- A removal of several shapes, the ShapeDb connection it waits for, and the ShapeDb write buffer: the deadline of that
  wait and the notice for the shapes removed before it ends are covered by tests only.
- The grace periods: the stall check may run as soon as a pin has no writer left.
- Subqueries and the materializer, snapshots, a shape added mid-stream, the journal.
