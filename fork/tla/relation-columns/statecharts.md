# Relation columns statecharts

Written by hand from `RelationColumns.tla`. The red states are where `NoStaleShape` broke before the old columns were
written to storage.

## The collector on a relation message

```mermaid
stateDiagram-v2
    direction TB
    classDef mayBreak fill:#fde2e2,stroke:#c0392b,stroke-width:2px
    state "Idle" as Idle
    state "Old columns written to storage" as Saved
    state "Table cleaned from the inspector's cache" as Cleaned
    state "New columns read" as Read
    state "Compared" as Compared
    state "Change published, the shapes it touches end" as Published
    [*] --> Idle
    Idle --> Saved: a relation message
    Saved --> Cleaned
    Cleaned --> Read: a catalog read
    Read --> Saved: a table above this one, not refreshed yet
    Read --> Compared: no table left
    Compared --> Published
    Published --> Idle: relation recorded as handled, old columns dropped
    Cleaned --> Idle: the read fails, Postgres resends the relation
    Cleaned --> Idle: restart, Postgres resends the relation
    Read --> Idle: restart, Postgres resends the relation
    Compared --> Idle: restart, Postgres resends the relation
    class Cleaned mayBreak
    class Read mayBreak
    class Compared mayBreak
```

## Where the old columns of a table are

```mermaid
stateDiagram-v2
    direction LR
    state "In the inspector's cache" as Cached
    state "In the cache and in storage" as Both
    state "In storage only" as Stored
    state "Not needed: compared and published" as Done
    [*] --> Cached
    Cached --> Both: write
    Both --> Stored: clean
    Stored --> Stored: failed read, or restart
    Stored --> Done: relation recorded as handled
    Done --> Cached: the next read of the table
```
