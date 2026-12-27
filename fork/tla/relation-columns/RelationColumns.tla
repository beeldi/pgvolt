------------------------- MODULE RelationColumns -------------------------
(* How the shape log collector ends the shapes whose table changed in a way no relation message
   shows (a key, a collation, a generated column), across failed catalog reads and restarts.

   A version stands for the columns of a table. The stream describes "leaf" only, a partition of
   "root". One action is one message, one ETS or storage call, or one outside event. *)
EXTENDS Integers, Sequences

CONSTANTS Variant, MaxAlters, MaxWrites, MaxFaults

Tables == {"leaf", "root"}
None == -1
Versions == 0..(2 * MaxAlters)

VARIABLES
    schema,   \* the columns in Postgres
    shape,    \* the columns the shape on the table was built with
    ets,      \* the inspector's cache
    disk,     \* what it restores after a restart
    mem,      \* the collector's uncompared columns
    store,    \* the ones it wrote to storage
    changed,  \* the tables found changed, not yet published
    wal,      \* the writes Postgres resends until they are acknowledged
    pc, alters, writes, faults

vars == <<schema, shape, ets, disk, mem, store, changed, wal, pc, alters, writes, faults>>

Nothing == [t \in Tables |-> None]
Fault == faults < MaxFaults /\ faults' = faults + 1

Init ==
    /\ schema = [t \in Tables |-> 0]
    /\ shape = [t \in Tables |-> 0]
    /\ ets = [t \in Tables |-> 0]
    /\ disk = [t \in Tables |-> 0]
    /\ mem = Nothing
    /\ store = Nothing
    /\ changed = {}
    /\ wal = <<>>
    /\ pc = "idle"
    /\ alters = 0
    /\ writes = 0
    /\ faults = 0

(* EtsInspector.fill_cache/2: a miss reads Postgres and persists the whole cache, also without the
   tables cleaned from it. *)
Loaded(t) == IF ets[t] = None THEN schema[t] ELSE ets[t]
Load(ts) ==
    LET filled == [t \in Tables |-> IF t \in ts THEN Loaded(t) ELSE ets[t]]
    IN  /\ ets' = filled
        /\ disk' = IF \E t \in ts : ets[t] = None THEN filled ELSE disk

----------------------------------------------------------------------------
(* Outside the collector *)

Alter(t) ==
    /\ alters < MaxAlters
    /\ alters' = alters + 1
    /\ schema' = [schema EXCEPT ![t] = @ + 1]
    /\ UNCHANGED <<shape, ets, disk, mem, store, changed, wal, pc, writes, faults>>

Write ==
    /\ writes < MaxWrites
    /\ writes' = writes + 1
    /\ wal' = Append(wal, schema)
    /\ UNCHANGED <<schema, shape, ets, disk, mem, store, changed, pc, alters, faults>>

CreateShape(t) ==
    /\ shape[t] = None
    /\ shape' = [shape EXCEPT ![t] = Loaded(t)]
    /\ Load({t})
    /\ UNCHANGED <<schema, mem, store, changed, wal, pc, alters, writes, faults>>

(* Connection.Manager's purge, with the shape subsystem stopped *)
Purge ==
    /\ Fault
    /\ shape' = Nothing
    /\ ets' = Nothing
    /\ disk' = Nothing
    /\ mem' = Nothing
    /\ store' = IF Variant = "purgeKeepsStore" THEN store ELSE Nothing
    /\ changed' = {}
    /\ wal' = <<>>
    /\ pc' = "idle"
    /\ UNCHANGED <<schema, alters, writes>>

----------------------------------------------------------------------------
(* ShapeLogCollector.handle_relation/2. Postgres sends the relation before the first write that
   follows a change of the table, and before the first one of a connection. *)

Note(t) == [mem EXCEPT ![t] = IF @ = None THEN Loaded(t) ELSE @]
SavesFirst == Variant \notin {"head", "saveOnFailure", "saveAfterClean"}

Receive ==
    /\ pc = "idle" /\ wal # <<>>
    /\ pc' = "saveLeaf"
    /\ UNCHANGED <<schema, shape, ets, disk, mem, store, changed, wal, alters, writes, faults>>

Save(t, at, next) ==
    /\ pc = at
    /\ mem' = Note(t)
    /\ Load({t})
    /\ store' = IF SavesFirst THEN Note(t) ELSE store
    /\ pc' = next
    /\ UNCHANGED <<schema, shape, changed, wal, alters, writes, faults>>

Clean(t, at, next) ==
    /\ pc = at
    /\ ets' = [ets EXCEPT ![t] = None]
    /\ pc' = next
    /\ UNCHANGED <<schema, shape, disk, mem, store, changed, wal, alters, writes, faults>>

(* The partitions of the leaf, then those of the root *)
Read(t, at, next) ==
    /\ pc = at
    /\ Load({t})
    /\ store' = IF Variant = "saveAfterClean" THEN mem ELSE store
    /\ pc' = next
    /\ UNCHANGED <<schema, shape, mem, changed, wal, alters, writes, faults>>

(* Replication pauses and Postgres resends the event *)
ReadFails ==
    /\ pc \in {"readLeaf", "readRoot", "compare"}
    /\ Fault
    /\ store' = IF Variant = "saveOnFailure" THEN mem ELSE store
    /\ pc' = "idle"
    /\ UNCHANGED <<schema, shape, ets, disk, mem, changed, wal, alters, writes>>

Compare ==
    /\ pc = "compare"
    /\ Load(Tables)
    /\ changed' = {t \in Tables : mem[t] # None /\ mem[t] # Loaded(t)}
    /\ store' = IF Variant = "clearBeforePublish" THEN Nothing ELSE store
    /\ pc' = "publishLeaf"
    /\ UNCHANGED <<schema, shape, mem, wal, alters, writes, faults>>

(* A consumer that gets the relation ends its shape and cleans the table: Consumer.handle_event/2 *)
Publish(t, at, next) ==
    /\ pc = at
    /\ shape' = IF t \in changed THEN [shape EXCEPT ![t] = None] ELSE shape
    /\ ets' = IF t \in changed /\ shape[t] # None THEN [ets EXCEPT ![t] = None] ELSE ets
    /\ pc' = next
    /\ UNCHANGED <<schema, disk, mem, store, changed, wal, alters, writes, faults>>

(* set_tracked_relations/2, then the write that follows the relation reaches the shapes *)
Finish ==
    /\ pc = "finish"
    /\ mem' = Nothing
    /\ store' = IF Variant = "neverCleared" THEN store ELSE Nothing
    /\ changed' = {}
    /\ wal' = Tail(wal)
    /\ pc' = "idle"
    /\ UNCHANGED <<schema, shape, ets, disk, alters, writes, faults>>

(* The collector exits, alone or with the inspector *)
Restart(withInspector) ==
    /\ Fault
    /\ mem' = store
    /\ ets' = IF withInspector THEN disk ELSE ets
    /\ changed' = {}
    /\ pc' = "idle"
    /\ UNCHANGED <<schema, shape, disk, store, wal, alters, writes>>

Next ==
    \/ \E t \in Tables : Alter(t) \/ CreateShape(t)
    \/ Write
    \/ Purge
    \/ Receive
    \/ Save("leaf", "saveLeaf", "cleanLeaf")
    \/ Clean("leaf", "cleanLeaf", "readLeaf")
    \/ Read("leaf", "readLeaf", "saveRoot")
    \/ Save("root", "saveRoot", "cleanRoot")
    \/ Clean("root", "cleanRoot", "readRoot")
    \/ Read("root", "readRoot", "compare")
    \/ ReadFails
    \/ Compare
    \/ Publish("leaf", "publishLeaf", "publishRoot")
    \/ Publish("root", "publishRoot", "finish")
    \/ Finish
    \/ \E withInspector \in BOOLEAN : Restart(withInspector)

----------------------------------------------------------------------------
TypeOK ==
    /\ \A f \in {shape, ets, disk, mem, store} : \A t \in Tables : f[t] \in Versions \cup {None}
    /\ changed \subseteq Tables

(* No shape gets a write made under columns newer than the ones it was built with. *)
NoStaleShape ==
    pc = "finish" => \A t \in Tables : shape[t] = None \/ shape[t] >= Head(wal)[t]

(* Columns left in storage would end a shape at some later relation for a change it never missed. *)
NothingLeft ==
    pc = "idle" /\ wal = <<>> => store = Nothing
=============================================================================
