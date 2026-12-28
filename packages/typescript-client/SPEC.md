# ShapeStream State Machine Specification

Formal specification for the `ShapeStreamState` state machine in `@electric-sql/client`.
This document is the single source of truth for intended behavior. Tests are derived
from these invariants and constraints; the bidirectional checklist at the bottom
tracks enforcement.

## States

Seven states organized into three groups:

| Group    | State           | Kind          | Description                                    |
| -------- | --------------- | ------------- | ---------------------------------------------- |
| Fetching | InitialState    | `initial`     | No data yet; waiting for first response        |
| Fetching | SyncingState    | `syncing`     | Received first response; catching up to head   |
| Fetching | StaleRetryState | `stale-retry` | Response was stale; retrying with cache buster |
| Active   | LiveState       | `live`        | Up-to-date; streaming new changes              |
| Active   | ReplayingState  | `replaying`   | Re-fetching from cache after resume            |
| Delegate | PausedState     | `paused`      | Suspended; wraps previous state                |
| Delegate | ErrorState      | `error`       | Failed; wraps previous state + error           |

## Events

Ten events that can act on any state:

| Event             | Input                 | Notes                                   |
| ----------------- | --------------------- | --------------------------------------- |
| `response`        | ResponseMetadataInput | Server response headers arrived         |
| `messages`        | MessageBatchInput     | Message batch (may contain up-to-date)  |
| `sseClose`        | SseCloseInput         | SSE connection closed                   |
| `pause`           | (none)                | Client pauses the stream                |
| `resume`          | (none)                | Client resumes from pause               |
| `error`           | Error                 | Unrecoverable error occurred            |
| `retry`           | (none)                | Client retries from error               |
| `markMustRefetch` | handle?: string       | Server says data is stale; reset        |
| `withHandle`      | handle: string        | Update handle, preserve everything else |
| `enterReplayMode` | cursor: string        | Enter replay from cache                 |

## Transition Table

All 7 states x 10 events = 70 combinations are specified in `state-transition-table.ts`.
The type is `Record<ShapeStreamStateKind, Record<EventType, ExpectedBehavior>>` —
no `Partial`, so TypeScript enforces completeness at compile time.

### Summary of transitions

```
Initial ──response──► Syncing ──up-to-date──► Live
              │                                 │
              └──stale──► StaleRetry            │
                              │                 │
              Syncing ◄──response──┘            │
                                                │
Any ──────pause──────► Paused ───resume───► (previous)
Any ──────error──────► Error  ───retry────► (previous)
Any ──markMustRefetch─► Initial (offset = -1)
```

### No-op rules

- `resume` on a non-Paused state returns `this` (no-op)
- `retry` on a non-Error state returns `this` (no-op)
- `enterReplayMode(cursor)` returns `this` for states that don't support replay (base class default); callers should check `canEnterReplayMode()` first
- `pause` on PausedState returns `this` (idempotent)
- `messages`/`sseClose` on Paused return `this` (ignored)
- `response` on Paused delegates to `previousState`, preserving the Paused wrapper for `accepted` and `stale-retry` transitions; `ignored` returns `this`
- `response`/`messages`/`sseClose` on Error return `this` (ignored)

## Server Assumptions

Properties of the sync service that the client state machine depends on.

### S0: Shape handles are unique and never reused

The server generates handles as `{phash2_hash}-{microsecond_timestamp}`. Uniqueness
is enforced by monotonic timestamps, a SQLite `UNIQUE INDEX` on the handle column,
and ETS `insert_new` checks. Even after server restarts, old handles persist in
SQLite and new ones receive fresh timestamps, so collisions cannot occur.

**Implication for expired shapes cache**: Once a handle is marked expired (after a
409 response), the server will never issue that handle again. If a response contains
an expired handle, it must be coming from a caching layer (browser HTTP cache,
CDN, or proxy) — not from the server itself.

**Source**: `packages/sync-service/lib/electric/shapes/shape.ex` (`generate_id/1`),
`packages/sync-service/lib/electric/shape_cache/shape_status/shape_db/connection.ex`
(`shapes_handle_idx`).

## Invariants

Properties that must hold after every state transition. Checked automatically by
`assertStateInvariants()` and `assertReachableInvariants()` in the DSL.

### I0: Kind/instanceof consistency

`state.kind` and `state instanceof XxxState` must always agree. The mapping is
1:1: `initial` ↔ InitialState, `syncing` ↔ SyncingState, etc.

**Enforcement**: `KIND_TO_CLASS` map + `toBeInstanceOf` check in `assertStateInvariants`.

### I1: isUpToDate iff LiveState in delegation chain

`state.isUpToDate === true` only when LiveState is the state itself, or is reachable
via the `previousState` delegation chain of PausedState or ErrorState.

**Enforcement**: Runtime check in `assertStateInvariants`.

### I2: Immutability

Transitions always create new state objects; they never mutate existing ones.
Exception: no-op transitions return `this` (reference-equal).

**Enforcement**: The truth table tests `sameReference` expectations. All state fields
are `readonly`.

### I3: Pause/resume round-trip

For non-PausedState input: `state.pause().resume() === state` (reference equality).

For PausedState input: `paused.pause()` is idempotent (returns `this` by I8), so
`paused.pause().resume()` returns `paused.previousState`, not `paused`. Handle and
offset are still preserved through the round-trip for all states.

**Enforcement**: Algebraic property test across all 7 states (`state.pause().resume() === state`).
`assertReachableInvariants` verifies the pause/resume round-trip holds on every transition
recorded by the DSL scenario builder.

### I4: Error/retry preserves identity

`state.toErrorState(err).retry() === state` (reference equality).

Special case: when `state` is already an ErrorState, the constructor unwraps same-type
nesting (I12), so `errorState.toErrorState(newErr).retry()` returns
`errorState.previousState` (the inner state), not `errorState` itself.

**Enforcement**: Algebraic property test across all 7 states.

### I5: LiveState has lastSyncedAt

After transitioning TO LiveState from a non-Live state, `lastSyncedAt` is defined.

**Enforcement**: `assertReachableInvariants` checks this on every transition.

### I6: StaleRetryState tracking

When `state.kind === 'stale-retry'`:

- `staleCacheBuster` is defined (non-undefined)
- `staleCacheRetryCount > 0`

**Enforcement**: Runtime check in `assertStateInvariants`.

### I7: ReplayingState has cursor

When `state.kind === 'replaying'`: `replayCursor` is defined.

**Enforcement**: Runtime check in `assertStateInvariants`.

### I8: PausedState delegation

PausedState delegates ALL field getters to `previousState`:

- `handle`, `offset`, `schema`, `liveCacheBuster`, `lastSyncedAt`
- `isUpToDate`, `isCatchingUp`, `staleCacheBuster`, `staleCacheRetryCount`
- `sseFallbackToLongPolling`, `consecutiveShortSseConnections`, `replayCursor`
- `applyUrlParams` (URL params match inner state)

Additionally: `PausedState.pause()` is idempotent (returns `this`).

**Enforcement**: Field-by-field equality checks in `assertStateInvariants`.
Idempotence checked in algebraic property tests.

### I9: ErrorState delegation

ErrorState delegates ALL field getters to `previousState` (same list as I8 minus
`pause()` idempotence). Additionally:

- `isUpToDate` delegates to `previousState`
- `error` is always defined and instanceof Error
- `applyUrlParams` delegates to `previousState`

**Enforcement**: Field-by-field equality checks in `assertStateInvariants`.

### I10: markMustRefetch always resets

For any state, `state.markMustRefetch(handle)` produces an InitialState with:

- `offset === '-1'`
- `handle === handle` (the argument)
- `lastSyncedAt` preserved from previous state
- `schema === undefined`
- `liveCacheBuster === ''`

**Enforcement**: Algebraic property test across all 7 states; dedicated test
(`markMustRefetch resets to InitialState with correct defaults`).

### I11: withHandle preserves everything except handle

`state.withHandle(h)` produces a state of the same kind where:

- `handle === h`
- `offset` unchanged
- All other fields unchanged

**Enforcement**: Algebraic property test across all 7 states.

### I12: No same-type nesting of delegating states

`PausedState.previousState` is never a `PausedState`. `ErrorState.previousState` is
never an `ErrorState`. The constructors unwrap same-type nesting automatically:

- `Paused(Paused(X))` → `Paused(X)`
- `Error(Error(X))` → `Error(X)` (newer error replaces older)

Cross-type nesting (`Paused(Error(X))`, `Error(Paused(X))`) is preserved — it's
semantically meaningful. Alternating types can still produce chains longer than 2
(e.g. `Paused(Error(Paused(X)))`); the guard prevents only same-type stacking.

**Enforcement**: Runtime check in `assertStateInvariants` + dedicated algebraic test.

## Constraints

Things that must NOT happen.

### C1: StaleRetryState must not enter replay mode

`StaleRetryState.canEnterReplayMode()` returns `false`. Entering replay would
lose the stale cache retry count. The caller (`client.ts`) checks this before
calling `enterReplayMode()`.

**Enforcement**: Explicit test (`canEnterReplayMode returns false`).

### C2: LiveState enterReplayMode returns this

`LiveState.enterReplayMode()` returns `this` (base class default). Already
up-to-date; replay is meaningless.

**Enforcement**: Truth table entry (sameReference no-op).

### C3: Error ignores response/messages; Paused ignores messages/SSE close

- ErrorState:
  `handleResponseMetadata` returns `{ action: 'ignored', state: this }`
  and `handleMessageBatch` returns `{ state: this, suppressUpToDate: false, becameUpToDate: false }`
- PausedState:
  `handleMessageBatch` and `handleSseConnectionClosed` are no-ops
  and `handleResponseMetadata` delegates to `previousState`, preserving the paused wrapper for `accepted` and `stale-retry` transitions (`ignored` returns `this`)

**Enforcement**: Truth table entries (`error + response/messages` and `paused + response/messages/sseClose`).

### C4: Schema adoption is first-write-wins

`schema = this.schema ?? input.responseSchema` — once a schema is set, subsequent
responses cannot overwrite it.

**Enforcement**: Dedicated tests (`response adopts schema when state has none`,
`response does not overwrite existing schema`).

### C5: 204 vs 200 lastSyncedAt semantics

- 204 response: `lastSyncedAt` is set to `input.now` immediately
- 200 response: `lastSyncedAt` is NOT updated (deferred to `handleMessageBatch`)

**Enforcement**: Dedicated tests (`204 response sets lastSyncedAt`,
`200 response does not set lastSyncedAt`).

### C6: SSE offset update rules

- SSE up-to-date messages update offset via `upToDateOffset`, but only when it
  is strictly ahead of the current offset (LSN first, then op position). It is
  derived from the LSN alone (`${lsn}_0`), so it falls behind the response's
  offset when one LSN carries several operations, and taking it would replay
  them.
- Non-SSE up-to-date messages preserve existing offset
- SSE responses do not take the `electric-offset` header when they open.
  LiveState holds it and applies it at the body's next up-to-date, where the
  up-to-date's own offset replaces it only if it is ahead. An SSE body's
  messages are applied only at an up-to-date, and the header is the end of the
  chunk the body is about to send, so taking it at open would skip that chunk
  whenever the body ends first.
- An SSE body that ends (cleanly, with an error, or aborted) with messages no
  up-to-date has flushed drops them, and LiveState then sends plain requests
  from the same offset until the next up-to-date (C11). A body that ends cleanly
  before its up-to-date may be a complete catch-up chunk, so asking again over
  SSE could return the same chunk forever; a plain request reads the whole body
  before taking the header, so it moves past each chunk.

**Enforcement**: Dedicated tests in `shape-stream-state.test.ts`
(`SSE up-to-date message updates offset`,
`non-SSE up-to-date message preserves existing offset`, the
`SSE up-to-date offset ...` cases for behind, ahead, same LSN with a higher op
and the `0_inf` boundary, `SSE response keeps the offset until an up-to-date`,
`does not use SSE after a body ends with unflushed messages, until an up-to-date`)
and `SSE body that ends cleanly / breaks before its up-to-date` in
`stream.test.ts`.

### C7: Stale response always enters stale-retry

When a stale response arrives (responseHandle === expiredHandle), the state always
enters `stale-retry` regardless of whether the state has a valid local handle.
The `currentFields` (including any valid local handle) are preserved in the new
`StaleRetryState`, and a cache buster is added to ensure the retry URL is unique.

**Enforcement**: Dedicated stale-handle tests.

### C8: SSE state is private to LiveState

`sseFallbackToLongPolling`, `consecutiveShortSseConnections`, and C6's pending
SSE header, and C11's catch-up flag, are private fields on `LiveState`, not
carried in `SharedStateFields`. LiveState preserves them through its own
self-transitions (`handleResponseMetadata`, `handleMessageBatch`, `onUpToDate`,
`handleSseConnectionClosed`, `withHandle`) via a private `sseState` accessor,
except that `onUpToDate` clears the pending header and the catch-up flag,
`handleResponseMetadata` replaces the pending header with the new response's,
and C11 lists what else moves the flag.
Other states don't carry SSE state — when transitioning from a non-Live state
back to Live, SSE state resets to defaults.

**Enforcement**: Dedicated test (`SSE state is preserved through LiveState self-transitions`).

### C9: Replay suppression must not discard data messages

When a non-SSE replay reaches an up-to-date message with the same cursor as the
previous session, the duplicate `up-to-date` control message is suppressed. Every
other message in that batch, including inserts, updates, and deletes, is still
delivered to stream subscribers. If suppression leaves the batch empty (it carried
nothing but the duplicate `up-to-date`), subscribers are not notified at all rather
than receiving an empty batch. A fresh up-to-date message is delivered once the
cursor advances.

**Enforcement**: Dedicated tests (`should preserve change messages while suppressing a cached up-to-date`,
`should not notify subscribers for a batch emptied by replay suppression`).

**Reachability note**: This is a state-machine invariant, not a server scenario.
The server only sets `electric-cursor` on `live=true` responses, the client only
sends `live=true` from LiveState, and ReplayingState is only entered from a
fetching state — so against a conforming server the first up-to-date a replaying
stream sees never carries a cursor and suppression does not fire. The dedicated
test drives the branch with a synthetic cursor header on a non-live response.

### C10: An SSE response that moved the offset is not a short connection

`LiveState.handleSseConnectionClosed` counts a non-aborted SSE response that
ended within `minConnectionDuration` as a short connection, unless it delivered
messages and the stream's offset now differs from the offset the request was
made at. The offset header alone does not exempt a response. Three short
connections in a row fall back to long polling.

The server answers a live SSE request that is behind the log end with the
catch-up and then closes it, so a burst of writes ends several SSE responses
within milliseconds. Each delivered messages and moved the offset, so no proxy
buffered it: such a response neither increments nor resets the counter, and no
short-connection backoff follows. A response that carried messages but left the
offset where it was (a replay of the same operations) still counts, so a loop
at one offset still backs off and falls back.

A response that ended with messages no up-to-date had flushed (C6) is exempt in
the same way: it is a catch-up chunk the server closed at a chunk boundary, it
leaves the offset where it was by design, and the next request is a plain one.

**Enforcement**: Dedicated tests in `shape-stream-state.test.ts`
(`short connection that advanced the offset leaves the counter unchanged`,
`short connection that ended with unflushed messages leaves the counter unchanged`)
and `SSE short-connection fallback` in `stream.test.ts`, which covers both the
exempt and the still-counted responses.

### C11: A live stream with rows behind it catches up with plain requests

LiveState is catching up (`isCatchingUp`) from a response that left rows behind
it to the next up-to-date. While it is, `applyUrlParams` adds neither `live` nor
the live cursor, so the chunk buffer can prefetch the next chunks and a CDN can
share them, and `shouldUseSse` is false. `isUpToDate` stays true: the stream is
live and does not enter replay mode.

- A non-SSE batch without an up-to-date starts it, and so does an SSE body that
  ended with unflushed messages (C6).
- An up-to-date ends it, and so does a 204, which means "caught up".

**Enforcement**: `LiveState catching up` in `shape-stream-state.test.ts` and
`prefetches the chunks a long poll left behind it` in `live-catch-up.test.ts`.

### C12: A disconnected stream does not long-poll

The server holds the long poll of a quiet shape for its whole timeout, and
`isConnected()` would stay false all that time. So the retry of a failed long
poll, inside the fetch backoff or after `onError`, is a plain request, and the
stream long-polls again once that is answered. A live SSE request is not held
back: the stream is connected as soon as its response opens.

With `retryWithLongPoll`, that retry is the same long poll again, and
`isConnected()` stays false until it is answered. A refresh and a resume still
start with a plain request.

The answer to such a plain request says nothing about long polls. Until a long
poll is answered, the next one that fails goes on with the backoff and the
`maxRetries` budget of the last, and `onError` retries keep counting towards
their limit. Otherwise a server or proxy that only ever fails long polls would
be asked again at the shortest delay forever. Two things end this early: a
plain request that reaches `onError` too, since the failure was not about long
polls, and a new shape handle.

**Enforcement**: `live-catch-up.test.ts`, and
`counts the retries of a failed long poll and of its body as one budget` in
`stream.test.ts`.

## Subset snapshot stream-position semantics

`ShapeStream.requestSnapshot()` pauses the main request loop while it injects a
subset snapshot. A snapshot holds only its own subset, so it cannot stand in for
the changes to other rows that the log holds between the stream's offset and the
snapshot's.

### SS1: A snapshot only moves the stream to an earlier offset

When a snapshot is injected, its response offset replaces the stream's offset
only if the stream has no position yet (`"-1"` or `"now"`) or the snapshot's
offset is strictly before the stream's. An established stream keeps its offset,
resumes from there and replays every intervening change; `SnapshotTracker`
filters the changes already represented in the subset, and changes to keys
outside it remain visible.

Concurrent snapshots on a cold stream therefore end at the earliest of their
offsets, whatever order they return in, because each snapshot covers only its
own subset. A 409 during a snapshot moves the stream to the new handle, and the
snapshot's offset on that handle replaces the offset from the old handle when it
is earlier. The response handle is adopted in every case.

Offsets are ordered numerically by transaction, then operation, without losing
integer precision (`compareLogOffsets`). The `inf` operation sorts after all
finite operations at the same transaction offset; `0_inf` is a valid initial
snapshot boundary.

**Enforcement**: `requestSnapshot offset coordination` in `test/stream.test.ts`
covers an established stream, cold start at `now` and `-1`, both completion
orders of concurrent cold snapshots, the 409 case, and numeric and `inf`
boundaries.

## Shape notification semantics

The `Shape` class (`shape.ts`) wraps a `ShapeStream` and notifies subscribers
when the materialised `rows` change. These invariants define _when_ `#notify`
fires. They are separate from the ShapeStream state machine above; the stream
delivers every message, but the Shape decides when the resulting view is
consistent enough to surface to subscribers.

### N1: No notify before first up-to-date

Data messages (insert/update/delete) that arrive while `Shape.#status ===
'syncing'` apply to `#data` but do NOT call `#notify`. The first subscriber
notification fires when the shape transitions from `syncing` to `up-to-date`
via an `up-to-date` control message.

**Rationale**: the sync-service may send a response without an up-to-date
control message (e.g. the initial response for `offset === -1`, see
`api.ex:determine_up_to_date`). If the Shape notified subscribers on those
inserts, subscribers would observe a partial view AND the stream's
`lastSyncedAt()` would still be `undefined` (stream.ts `handleMessageBatch`
only writes `lastSyncedAt` when the batch contains an up-to-date). N1 ties
subscriber-visible snapshots to the stream-level "we've caught up" signal.

**Enforcement**: `Shape#process notification PBT > regression: subscriber
must not see undefined lastSyncedAt during initial sync with real
ShapeStream` in `test/pbt-micro.test.ts` and the broader PBT there.

### N2: Notify on change while up-to-date

Once `#status === 'up-to-date'`, any data message triggers a notification,
and the status then transitions back to `syncing` until the next up-to-date.
This is the mechanism that delivers the `[up-to-date, insert]`-in-one-batch
case (the insert runs after the up-to-date message has set status to
up-to-date, so the insert sees `wasUpToDate === true` and calls `#notify`).

**Enforcement**: `Shape#process notification PBT > deterministic:
[up-to-date, insert] — subscriber's last view must match shape` and the
broader PBT.

A `must-refetch` control message clears `#data` and `#insertedKeys` and
transitions `#status` back to `syncing`, which re-engages N1: subscribers
receive the post-rotation state on the next `up-to-date` without ever
observing an intermediate empty-rows notification. The
`should resync from scratch on a shape rotation` integration test in
`test/client.test.ts` pins this behavior.

## Bidirectional Enforcement Checklist

### Doc -> Code: Is each invariant enforced?

| Invariant | Types    | assertStateInvariants | assertReachableInvariants | Algebraic         | Truth Table         | Dedicated Test |
| --------- | -------- | --------------------- | ------------------------- | ----------------- | ------------------- | -------------- |
| I0        | -        | yes                   | -                         | -                 | -                   | -              |
| I1        | -        | yes                   | -                         | -                 | -                   | -              |
| I2        | readonly | -                     | -                         | -                 | yes (sameReference) | -              |
| I3        | -        | -                     | yes                       | yes               | -                   | -              |
| I4        | -        | -                     | -                         | yes               | -                   | -              |
| I5        | -        | -                     | yes                       | -                 | -                   | -              |
| I6        | -        | yes                   | -                         | -                 | -                   | -              |
| I7        | -        | yes                   | -                         | -                 | -                   | -              |
| I8        | -        | yes                   | -                         | yes (idempotence) | -                   | -              |
| I9        | -        | yes                   | -                         | -                 | -                   | -              |
| I10       | -        | -                     | -                         | yes               | -                   | yes            |
| I11       | -        | -                     | -                         | yes               | -                   | -              |
| I12       | -        | yes                   | -                         | yes               | -                   | yes            |

| Constraint | Types | Truth Table | Dedicated Test |
| ---------- | ----- | ----------- | -------------- |
| C1         | -     | -           | yes            |
| C2         | -     | yes         | yes            |
| C3         | -     | yes         | -              |
| C4         | -     | -           | yes            |
| C5         | -     | -           | yes            |
| C6         | -     | -           | yes            |
| C7         | -     | yes         | yes            |
| C8         | -     | -           | yes            |
| C9         | -     | -           | yes            |
| C10        | -     | -           | yes            |
| C11        | -     | -           | yes            |
| C12        | -     | -           | yes            |

### Code -> Doc: Is each test derived from the spec?

| Test File / Section            | Spec Reference              |
| ------------------------------ | --------------------------- |
| Tier 1: scenario builder tests | I0-I11 (via auto-check)     |
| Tier 2: transition truth table | All 70 cells                |
| Algebraic property tests       | I3, I4, I10, I11, I8        |
| Fuzz testing                   | I0-I12 (all invariants)     |
| Mutation testing               | I0-I12 (robustness)         |
| shouldUseSse guard tests       | LiveState SSE behavior      |
| SSE connection closed tests    | LiveState SSE fallback, C10 |
| applyUrlParams tests           | URL construction            |
| Schema adoption tests          | C4                          |
| 204/200 lastSyncedAt tests     | C5                          |
| SSE offset tests               | C6                          |
| Stale handle tests             | C7                          |
| ReplayingState suppress tests  | Replay cursor semantics, C9 |

### Gaps

| Gap                            | Status | Notes                                         |
| ------------------------------ | ------ | --------------------------------------------- |
| SSE fallback to long polling   | Tested | Direct construction only (DSL doesn't expose) |
| ReplayingState suppression     | Tested | Direct construction only (DSL doesn't expose) |
| ErrorState.reset()             | Tested | Direct construction (DSL doesn't have reset)  |
| handleMessageBatch no-messages | Tested | Direct construction (edge case)               |

## Client Fetch Loop Paths

Exhaustive enumeration of every code path in `client.ts` that loops back to make
another HTTP request. Each path must change the URL to avoid infinite loops.

### Invariant: loop-back URL progression

Any loop-back path that would otherwise resend a stuck non-live request must
change the next request URL via state advancement or an explicit cache buster.
This is enforced by the path-specific guards listed below. Live requests
(`live=true`) legitimately reuse URLs.

### Invariant: unconditional 409 cache buster

Every code path that handles a 409 response must unconditionally call
`createCacheBuster()` before retrying. This ensures unique retry URLs regardless
of whether the server returns a new handle, the same handle, or no handle. The
cache buster is stripped by `canonicalShapeKey` so it doesn't affect shape
identity or caching logic — it only affects the raw URL sent to the server/CDN.

**Enforcement**:

- Static analysis rule `conditional-409-cache-buster` in `shape-stream-static-analysis.mjs` — covers both L4 and L6 code paths at source level.
- L4 (main stream `#requestShape` 409 path): model-based property test commands `Respond409SameHandleCmd` and `Respond409NoHandleCmd` in `test/model-based.test.ts`.
- L6 (`fetchSnapshotWithRetry` 409 path): property tests in `test/pbt-micro.test.ts > Shape #fetchSnapshotWithRetry 409 loop PBT` — asserts every retry URL carries a unique `cache-buster` param across 409-new, 409-same, and 409-no-handle sequences, and that `#maxSnapshotRetries = 5` is strictly upheld.

### Snapshot cancellation

Snapshot GET and POST requests use the external `ShapeStreamOptions.signal`, so
aborting the stream also cancels in-flight `fetchSnapshot` and `requestSnapshot`
requests through the existing abort-aware fetch wrapper. They must not use the
internal live-request controller: acquiring the snapshot pause lock intentionally
aborts that controller while the snapshot must remain able to complete.

**Enforcement**: `stream.test.ts` covers both snapshot methods and HTTP methods,
asserting that the snapshot remains active until the external signal is aborted
and then rejects without another fetch attempt.

### Loop-back sites

Six sites in `client.ts` recurse or loop to issue a new fetch:

| #   | Method/path                         | Trigger                                                                                        | URL changes because                                                                                               | Guard                                                                                                                                                                                                                                                                                                         |
| --- | ----------------------------------- | ---------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| L1  | `#requestShape` normal loop         | Normal completion after `#fetchShape()`                                                        | Offset advances from response headers                                                                             | `#checkFastLoop` (non-live, or catching up)                                                                                                                                                                                                                                                                   |
| L2  | `#requestShape` restart-abort catch | Abort marked for restart by `forceDisconnectAndRefresh`, system wake, or live request watchdog | `isRefreshing` flag changes `canLongPoll` for explicit refresh/wake; watchdog retries keep the live URL valid     | Restart intent is tracked on the controller, not solely by `AbortSignal.reason`, because some runtimes (e.g. React Native) do not preserve abort reasons. Refresh/wake paths hold `isRefreshing` until the next request-loop tick completes so async URL construction cannot re-enable `live=true` too early. |
| L3  | `#requestShape` stale-cache catch   | `StaleCacheError` thrown by `#onInitialResponse`                                               | `StaleRetryState` adds `cache_buster` param; after max retries, self-healing clears expired entry + resets stream | `maxStaleCacheRetries` counter + `#expiredShapeRecoveryKey` (once per shape)                                                                                                                                                                                                                                  |
| L4  | `#requestShape` 409 catch           | HTTP 409 (shape rotation)                                                                      | `#reset()` sets offset=-1 + new handle; unconditional cache buster on every 409                                   | New handle + unique retry URL via cache buster                                                                                                                                                                                                                                                                |
| L5  | `#start` onError retry              | Exception + `onError` returns retry opts                                                       | Params/headers merged from `retryOpts`; retry is paced by full-jitter exponential backoff using `backoffOptions`  | `#maxConsecutiveErrorRetries` (50) + abort-aware backoff                                                                                                                                                                                                                                                      |
| L6  | `fetchSnapshot` 409 retry           | HTTP 409 on snapshot fetch, or a 200 for a handle the stream left meanwhile                    | A replacing handle rotates as in L4 (pause lock kept), else `withHandle()`; cache buster on every retry           | `#maxSnapshotRetries` (5) + unconditional cache buster                                                                                                                                                                                                                                                        |

### Guard mechanisms

| Guard                         | Scope                                        | How it works                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| ----------------------------- | -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `#checkFastLoop`              | Non-live or catching-up `#requestShape`      | Detects N responses to requests at the same offset within a time window; a request aborted before its response (a snapshot pause, a restart) is not counted. First: clears caches + resets, and publishes a must-refetch if rows were delivered. Persistent: exponential backoff → throws FetchError(502).                                                                                                                                                                                              |
| `maxStaleCacheRetries`        | Stale response path (L3)                     | State machine counts stale retries. After 3 consecutive stale responses, clears expired entry and attempts one self-healing retry. Throws FetchError(502) if self-healing also fails.                                                                                                                                                                                                                                                                                                                   |
| `#expiredShapeRecoveryKey`    | Self-healing (L3 extension)                  | Records shape key after first self-healing attempt. Second exhaustion on same key skips self-healing → FetchError(502). Cleared on up-to-date.                                                                                                                                                                                                                                                                                                                                                          |
| `#maxSnapshotRetries`         | Snapshot 409 path (L6)                       | Counts consecutive snapshot 409s. Unconditional cache buster on every retry. Throws FetchError(502) after 5. Runtime-enforced by `Shape #fetchSnapshotWithRetry 409 loop PBT` in `test/pbt-micro.test.ts`.                                                                                                                                                                                                                                                                                              |
| `#maxConsecutiveErrorRetries` | `#start` onError retry (L5)                  | Counts consecutive error retries (C12 has what does not end the count). Before each retry, waits with abort-aware full-jitter exponential backoff using `backoffOptions` (`initialDelay`, `multiplier`, `maxDelay`). Sends error to subscribers and tears down after 50. Reset on successful message batch or accepted 204.                                                                                                                                                                             |
| Request watchdog              | Long-poll, SSE and refresh catch-up requests | Aborts with `live-request-timeout` and marks the request for restart after `liveRequestTimeoutMs` (default 45s; positive finite number or `false` to disable), then rejects independently of platform fetch abort behavior so runtimes with stuck fetch promises cannot block the request loop forever. Applies to every request of a live stream (C11, C12), and to non-live refresh catch-up requests because mobile runtimes can also wedge after the wake abort has already sent catch-up requests. |
| Pause lock                    | `#requestShape` entry                        | Returns immediately if paused. Prevents fetches during snapshots and hidden/background runtime states. Browser `document.visibilitychange` is used when available; React Native AppState is wired through the React Native package export when Metro/Expo resolves the `react-native` condition; other runtimes can pass `runtimeVisibility` to pause while hidden/backgrounded and resume with a non-live catch-up request after foregrounding.                                                        |
| Loop generation               | `#start`, `#requestShape`                    | Every `#start` takes the next generation, and a loop returns before its next request, or its error retry, once a newer `#start` took over. A pause that ends while the loop waits on headers, a subscriber or a backoff has no request to abort, so this is what keeps one loop. While `onError` is pending, a resume leaves the restart to the `#start` that asked it.                                                                                                                                 |
| Up-to-date exit               | `#requestShape` entry                        | Returns if `!subscribe` and `isUpToDate`. Breaks loop for one-shot syncs.                                                                                                                                                                                                                                                                                                                                                                                                                               |

The request watchdog times an SSE request from its start and re-arms when the headers arrive and on every body chunk, including the server's keep-alive comments, so only a request that receives nothing for the whole timeout (a half-open connection) restarts. The watchdog of any request stands still while that request waits to retry (a fetch backoff, or a retried body read), and starts a whole window again after the wait, so a `Retry-After` longer than `liveRequestTimeoutMs` is honoured rather than aborted by the watchdog. That holds for a prefetched request too, from the moment the stream asks for its response, even if it was already waiting by then. When an SSE request is aborted, by the watchdog or otherwise, the body it was reading is cancelled too and fails with the reason of the abort, so a runtime whose fetch ignores the abort does not leave bodies open with a read pending.

### Coverage gaps

| Gap                   | Risk | Notes                                                                              |
| --------------------- | ---- | ---------------------------------------------------------------------------------- |
| Live polling same URL | None | Intentionally allowed — server long-polls, cursor may not change between responses |
