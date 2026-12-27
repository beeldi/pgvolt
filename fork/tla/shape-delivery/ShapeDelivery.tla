--------------------------- MODULE ShapeDelivery ---------------------------
(***************************************************************************)
(* One commit after another delivered to two shapes, while their consumers *)
(* suspend, exit and are started again, the cleaner removes shapes, the    *)
(* flush tracker holds the slot back and readers are told how far a log is *)
(* complete.                                                               *)
(*                                                                         *)
(* Both shapes have a change in every commit. A consumer is one process,   *)
(* numbered by the order in which the shape's consumers were started.      *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Commits, Starts, Faults, Suspends, Variants

Shapes == 1..2
C == 1..Commits
G == 1..Starts
On(v) == v \in Variants
Max(S) == IF S = {} THEN 0 ELSE CHOOSE n \in S : \A m \in S : m <= n
Min(S) == CHOOSE n \in S : \A m \in S : n <= m
UpTo(n) == {k \in C : k <= n}

VARIABLES consumer, registry, started, durable, live, subscribed, removal,
          pub, entry, monitor, flushed, processed, slot, faults, suspends

vars == <<consumer, registry, started, durable, live, subscribed, removal,
          pub, entry, monitor, flushed, processed, slot, faults, suspends>>
removals == <<live, subscribed, removal>>
budgets == <<faults, suspends>>

(* consumer: the process and the commits it applied. registry: the consumer *)
(* registered for the shape, 0 for none. durable: the commits in storage.  *)
(* live: ShapeStatus knows the shape, so it is served and restored.        *)
(* pub: the broadcast in progress. entry: the flush tracker's pin, sent 0  *)
(* for none. flushed: the last flush cast still in the collector's mailbox. *)
NoConsumer == [state |-> "none", reason |-> "none", held |-> {}, msg |-> 0]
NoEntry == [sent |-> 0, flushed |-> 0]

Init ==
    /\ consumer = [s \in Shapes |-> [g \in G |->
         IF g = 1 THEN [NoConsumer EXCEPT !.state = "running"] ELSE NoConsumer]]
    /\ registry = [s \in Shapes |-> 1]
    /\ started = [s \in Shapes |-> 1]
    /\ durable = [s \in Shapes |-> {}]
    /\ live = [s \in Shapes |-> TRUE]
    /\ subscribed = [s \in Shapes |-> TRUE]
    /\ removal = [s \in Shapes |-> "none"]
    /\ pub = [commit |-> 0, phase |-> "idle", try |-> 1,
              target |-> [s \in Shapes |-> 0], result |-> [s \in Shapes |-> "none"]]
    /\ entry = [s \in Shapes |-> NoEntry]
    /\ monitor = [s \in Shapes |-> 0]
    /\ flushed = [s \in Shapes |-> 0]
    /\ processed = 0
    /\ slot = 0
    /\ faults = 0
    /\ suspends = 0

Alive(s, g) == consumer[s][g].state \in {"running", "leaving"}
Exited(s) == registry[s] # 0 /\ ~Alive(s, registry[s])
Idle == pub.phase = "idle"
Results(r) == {s \in Shapes : pub.result[s] = r}
Answered ==
    /\ pub.phase = "publish"
    /\ \A s \in Shapes : pub.result[s] \notin {"todo", "found", "sent"}

\* shape_cache.ex start_shape/3: the consumer registers under its shape's name before it
\* restores from storage. An entry left by a dead consumer refuses the name.
StartConsumer(s) ==
    LET g == started[s] + 1 IN
    /\ live[s] /\ registry[s] = 0 /\ started[s] < Starts
    /\ consumer' = [consumer EXCEPT ![s][g] =
         [NoConsumer EXCEPT !.state = "running", !.held = durable[s]]]
    /\ registry' = [registry EXCEPT ![s] = g]
    /\ started' = [started EXCEPT ![s] = g]

\* shape_cache.ex ensure_inner_consumer_running/2 and restore_shape_and_dependencies/3: a
\* request, or another router worker, starts the consumer of a shape a subquery reads.
OutsideStart(s) ==
    /\ StartConsumer(s)
    /\ UNCHANGED <<durable, removals, pub, entry, monitor, flushed, processed, slot, budgets>>

\* replication/shape_log_collector.ex handle_call({:handle_event, ...}).
Begin ==
    /\ Idle /\ pub.commit < Commits
    /\ pub' = [commit |-> pub.commit + 1, phase |-> "publish", try |-> 1,
               target |-> [s \in Shapes |-> 0],
               result |-> [s \in Shapes |-> IF subscribed[s] THEN "todo" ELSE "none"]]
    /\ UNCHANGED <<consumer, registry, started, durable, removals, entry, monitor, flushed,
                   processed, slot, budgets>>

\* shapes/consumer_registry.ex resolve_and_broadcast/2 reads or starts every consumer first.
Lookup(s) ==
    /\ pub.phase = "publish" /\ pub.result[s] = "todo"
    /\ \/ /\ registry[s] # 0
          /\ pub' = [pub EXCEPT !.target[s] = registry[s], !.result[s] = "found"]
          /\ UNCHANGED <<consumer, registry, started>>
       \/ /\ StartConsumer(s)
          /\ pub' = [pub EXCEPT !.target[s] = started[s] + 1, !.result[s] = "found"]
       \/ /\ registry[s] = 0 /\ ~live[s]
          /\ pub' = [pub EXCEPT !.result[s] = "no_shape"]
          /\ UNCHANGED <<consumer, registry, started>>
    /\ UNCHANGED <<durable, removals, entry, monitor, flushed, processed, slot, budgets>>

\* shapes/consumer_registry.ex broadcast/1: monitor, then send. The monitor of a process
\* already gone answers :noproc, whatever it exited with. Fix "redeliver": a consumer that
\* is gone and no longer registered had suspended, so its event goes to the next one.
Send(s) ==
    LET g == pub.target[s] IN
    /\ pub.phase = "publish" /\ Results("todo") = {} /\ pub.result[s] = "found"
    /\ IF Alive(s, g)
       THEN /\ consumer' = [consumer EXCEPT ![s][g].msg = pub.commit]
            /\ pub' = [pub EXCEPT !.result[s] = "sent"]
       ELSE /\ pub' = [pub EXCEPT !.result[s] =
                 IF On("redeliver") /\ ~Exited(s) THEN "suspended" ELSE "ambiguous"]
            /\ UNCHANGED consumer
    /\ UNCHANGED <<registry, started, durable, removals, entry, monitor, flushed, processed,
                   slot, budgets>>

\* shapes/consumer.ex handle_call({:handle_event, ...}).
Apply(s, g) ==
    /\ consumer[s][g].state = "running" /\ consumer[s][g].msg # 0
    /\ consumer' = [consumer EXCEPT ![s][g].held = @ \cup {consumer[s][g].msg},
                                    ![s][g].msg = 0]
    /\ pub' = [pub EXCEPT !.result[s] = "delivered"]
    /\ UNCHANGED <<registry, started, durable, removals, entry, monitor, flushed, processed,
                   slot, budgets>>

\* shape_cache/pure_file_storage.ex perform_scheduled_flush/2, then a cast to the collector.
Flush(s, g) ==
    /\ consumer[s][g].state = "running" /\ ~(consumer[s][g].held \subseteq durable[s])
    /\ durable' = [durable EXCEPT ![s] = @ \cup consumer[s][g].held]
    /\ flushed' = [flushed EXCEPT ![s] = Max({@} \cup consumer[s][g].held)]
    /\ UNCHANGED <<consumer, registry, started, removals, pub, entry, monitor, processed, slot,
                   budgets>>

\* shapes/consumer.ex terminate/2 on a suspend: only with nothing left to flush. The suspend
\* timer may fire with the next event already in the mailbox. The consumer unregisters
\* (shape_cleaner.ex handle_writer_termination/3), then exits.
Suspend(s, g) ==
    /\ suspends < Suspends /\ consumer[s][g].state = "running"
    /\ consumer[s][g].held \subseteq durable[s]
    /\ suspends' = suspends + 1
    /\ consumer' = [consumer EXCEPT ![s][g].state = "leaving"]
    /\ registry' = [registry EXCEPT ![s] = 0]
    /\ UNCHANGED <<started, durable, removals, pub, entry, monitor, flushed, processed, slot,
                   faults>>

Gone(s, g, reason) ==
    /\ consumer' = [consumer EXCEPT ![s][g] =
         [state |-> "dead", reason |-> reason, held |-> {}, msg |-> 0]]
    /\ pub' = IF consumer[s][g].msg # 0 THEN [pub EXCEPT !.result[s] = reason] ELSE pub

SuspendExit(s, g) ==
    /\ consumer[s][g].state = "leaving" /\ Gone(s, g, "suspended")
    /\ UNCHANGED <<registry, started, durable, removals, entry, monitor, flushed, processed,
                   slot, budgets>>

\* A consumer exits, idle or on an event. "ambiguous" is :shutdown or :killed, which a
\* teardown also gives: nothing is removed, and what it had not flushed may be lost.
\* "cleanup" is {:shutdown, :cleanup}, as on :materializer_shape_invalidated: terminate/2
\* asks for the removal and does not wait for it, and so does a crash.
ConsumerExit(s, g, reason) ==
    /\ faults < Faults /\ consumer[s][g].state = "running" /\ Gone(s, g, reason)
    /\ faults' = faults + 1
    /\ durable' \in {durable, [durable EXCEPT ![s] = @ \cup consumer[s][g].held]}
    /\ removal' = IF reason # "ambiguous" /\ removal[s] = "none"
                  THEN [removal EXCEPT ![s] = "asked"] ELSE removal
    /\ UNCHANGED <<registry, started, live, subscribed, entry, monitor, flushed, processed,
                   slot, suspends>>

\* shapes/consumer_registry.ex publish/2: the suspended are looked up once more. Fix
\* "keepNext": without deleting their registry entries, which may be the next consumers'.
Retry ==
    /\ Answered /\ pub.try = 1 /\ Results("suspended") # {}
    /\ registry' = [s \in Shapes |->
         IF pub.result[s] = "suspended" /\ ~On("keepNext") THEN 0 ELSE registry[s]]
    /\ pub' = [pub EXCEPT !.try = 2, !.result =
         [s \in Shapes |-> IF @[s] = "suspended" THEN "todo" ELSE @[s]]]
    /\ UNCHANGED <<consumer, started, durable, removals, entry, monitor, flushed, processed,
                   slot, budgets>>

\* The shapes that finalize_publish/6 and publish/2 remove before they go on: crashed on the
\* event, or suspended twice. The collector hears of the removal in its mailbox.
RemovedNow == Results("crashed") \cup Results("suspended")

RemoveNow ==
    /\ Answered
    /\ pub.try = 2 \/ Results("suspended") = {}
    /\ pub' = [pub EXCEPT !.phase = "finalize"]
    /\ live' = [s \in Shapes |-> live[s] /\ s \notin RemovedNow]
    /\ removal' = [s \in Shapes |-> IF s \in RemovedNow THEN "told" ELSE removal[s]]
    /\ consumer' = [s \in Shapes |-> [g \in G |->
         IF s \in RemovedNow /\ registry[s] = g THEN [NoConsumer EXCEPT !.state = "dead"]
         ELSE consumer[s][g]]]
    /\ UNCHANGED <<registry, started, durable, subscribed, entry, monitor, flushed, processed,
                   slot, budgets>>

\* replication/shape_log_collector.ex finalize_publish/6: LsnTracker, then the flush tracker.
\* Fix "pinUntilRemoved": every shape that did not get the commit holds the boundary, not
\* only those whose consumer may have exited in a teardown.
Undelivered == {s \in Shapes : pub.result[s] \notin {"none", "delivered"}}
Pinned == Results("delivered") \cup
          (IF On("pinUntilRemoved") THEN Undelivered ELSE Results("ambiguous"))

Finalize ==
    /\ pub.phase = "finalize"
    /\ processed' = pub.commit
    /\ entry' = [s \in Shapes |->
         IF s \in Pinned
         THEN [sent |-> pub.commit,
               flushed |-> IF entry[s].sent = 0 THEN pub.commit - 1 ELSE entry[s].flushed]
         ELSE IF s \in Undelivered THEN NoEntry ELSE entry[s]]
    /\ monitor' = [s \in Shapes |->
         IF pub.result[s] = "delivered" THEN pub.target[s]
         ELSE IF s \in Undelivered THEN 0 ELSE monitor[s]]
    /\ pub' = [pub EXCEPT !.phase = "idle"]
    /\ UNCHANGED <<consumer, registry, started, durable, removals, flushed, slot, budgets>>

\* replication/shape_log_collector/flush_tracker.ex handle_flush_notification/3.
ApplyFlush(s) ==
    /\ Idle /\ flushed[s] # 0
    /\ flushed' = [flushed EXCEPT ![s] = 0]
    /\ entry' = [entry EXCEPT ![s] =
         IF @.sent = 0 THEN @
         ELSE IF flushed[s] >= @.sent THEN NoEntry ELSE [@ EXCEPT !.flushed = Max({@, flushed[s]})]]
    /\ monitor' = [monitor EXCEPT ![s] = IF entry[s].sent <= flushed[s] THEN 0 ELSE @]
    /\ UNCHANGED <<consumer, registry, started, durable, removals, pub, processed, slot, budgets>>

\* replication/shape_log_collector.ex handle_writer_down/3.
WriterDown(s) ==
    /\ Idle /\ monitor[s] # 0 /\ consumer[s][monitor[s]].state = "dead"
    /\ LET reason == consumer[s][monitor[s]].reason IN
       /\ entry' = IF reason = "ambiguous" \/ On("pinUntilRemoved") THEN entry
                   ELSE [entry EXCEPT ![s] = NoEntry]
       /\ removal' = IF reason \in {"crashed", "suspended"} /\ removal[s] = "none"
                     THEN [removal EXCEPT ![s] = "asked"] ELSE removal
    /\ monitor' = [monitor EXCEPT ![s] = 0]
    /\ UNCHANGED <<consumer, registry, started, durable, live, subscribed, pub, flushed,
                   processed, slot, budgets>>

\* replication/shape_log_collector.ex handle_info(:check_stalled_flushes): a pin with no
\* writer left to challenge, one grace period later.
StallCheck(s) ==
    /\ ~On("noStallCheck")
    /\ Idle /\ entry[s].sent # 0 /\ monitor[s] = 0 /\ removal[s] = "none"
    /\ removal' = [removal EXCEPT ![s] = "asked"]
    /\ UNCHANGED <<consumer, registry, started, durable, live, subscribed, pub, entry, monitor,
                   flushed, processed, slot, budgets>>

\* shape_cache/shape_cleaner.ex remove_shape_immediate/5: ShapeStatus first, then the
\* registered consumer, then the storage and the message to the collector.
Detach(s) ==
    /\ removal[s] = "asked"
    /\ removal' = [removal EXCEPT ![s] = "detached"]
    /\ live' = [live EXCEPT ![s] = FALSE]
    /\ UNCHANGED <<consumer, registry, started, durable, subscribed, pub, entry, monitor,
                   flushed, processed, slot, budgets>>

StopConsumer(s) ==
    /\ removal[s] = "detached"
    /\ removal' = [removal EXCEPT ![s] = "told"]
    /\ IF registry[s] # 0 /\ consumer[s][registry[s]].state = "running"
       THEN Gone(s, registry[s], "cleanup") ELSE UNCHANGED <<consumer, pub>>
    /\ UNCHANGED <<registry, started, durable, live, subscribed, entry, monitor, flushed,
                   processed, slot, budgets>>

\* replication/shape_log_collector.ex remove_subscription/2, after the gathers in flight.
Unregister(s) ==
    /\ Idle /\ removal[s] = "told"
    /\ removal' = [removal EXCEPT ![s] = "done"]
    /\ subscribed' = [subscribed EXCEPT ![s] = FALSE]
    /\ registry' = [registry EXCEPT ![s] = 0]
    /\ entry' = [entry EXCEPT ![s] = IF On("keepRemovedPin") THEN @ ELSE NoEntry]
    /\ monitor' = [monitor EXCEPT ![s] = 0]
    /\ UNCHANGED <<consumer, started, durable, live, pub, flushed, processed, slot, budgets>>

\* replication/shape_log_collector/flush_tracker.ex update_global_offset/1, then the status
\* the replication client sends. Postgres never resends a commit at or below the slot.
Boundary == Min({pub.commit} \cup {entry[s].flushed : s \in {t \in Shapes : entry[t].sent # 0}})

SlotAdvance ==
    /\ Idle /\ Boundary > slot
    /\ slot' = Boundary
    /\ UNCHANGED <<consumer, registry, started, durable, removals, pub, entry, monitor, flushed,
                   processed, budgets>>

System ==
    \/ Begin \/ Retry \/ RemoveNow \/ Finalize \/ SlotAdvance
    \/ \E s \in Shapes :
         \/ Lookup(s) \/ Send(s) \/ ApplyFlush(s) \/ WriterDown(s) \/ StallCheck(s)
         \/ Detach(s) \/ StopConsumer(s) \/ Unregister(s)
         \/ \E g \in G : Apply(s, g) \/ Flush(s, g) \/ SuspendExit(s, g)

Outside ==
    \E s \in Shapes :
      \/ OutsideStart(s)
      \/ \E g \in G : \/ Suspend(s, g)
                      \/ \E r \in {"ambiguous", "cleanup", "crashed"} : ConsumerExit(s, g, r)

Next == System \/ Outside
Spec == Init /\ [][Next]_vars /\ WF_vars(System)

(* What a reader of the shape's log can see. *)
Readable(s) == durable[s] \cup UNION {consumer[s][g].held : g \in {h \in G : Alive(s, h)}}

\* shapes/api.ex global_last_seen_lsn/4. Fix "deadFrontier": a shape whose
\* registered consumer is dead is vouched for only up to the end of its own log.
Frontier(s) ==
    IF On("deadFrontier") /\ Exited(s)
    THEN Max(Readable(s)) ELSE processed

NoPassedGap == \A s \in Shapes : live[s] => UpTo(slot) \subseteq durable[s]
NoHole == \A s \in Shapes : live[s] => Readable(s) = UpTo(Max(Readable(s)))
ServedFrontier == \A s \in Shapes : live[s] => UpTo(Frontier(s)) \subseteq Readable(s)
OneWriter == \A s \in Shapes :
    live[s] => Cardinality({g \in G : consumer[s][g].state = "running"}) <= 1
RemovedUnpinned == \A s \in Shapes : ~subscribed[s] => entry[s].sent = 0
CaughtUp == <>[](slot = Commits)
=============================================================================
