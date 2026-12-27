# Shape delivery statecharts

Written by hand from `ShapeDelivery.tla`. The red states are where a rule broke on the code before the fix.

## A shape in one broadcast

```mermaid
stateDiagram-v2
    direction TB
    classDef mayBreak fill:#fde2e2,stroke:#c0392b,stroke-width:2px
    state "Looked up, or started when none is registered" as Found
    state "Monitored, event sent" as Sent
    state "Applied" as Delivered
    state "Consumer suspended: it unregistered before it exited" as Suspended
    state "Consumer gone, still registered: it exited in another way" as Undelivered
    state "Removal scheduled, or left for the stall check to ask" as Waiting
    [*] --> Found
    Found --> Sent: alive
    Found --> Suspended: gone and no longer registered
    Found --> Undelivered: gone and still registered
    Sent --> Delivered
    Sent --> Suspended: exits with a suspend
    Sent --> Undelivered: exits with anything else
    Suspended --> Found: once more, on the consumer registered by then or a new one
    Undelivered --> Waiting
    Delivered --> [*]
    Waiting --> [*]
    class Suspended mayBreak
    class Waiting mayBreak
```

## A shape's flush pin

```mermaid
stateDiagram-v2
    direction TB
    classDef mayBreak fill:#fde2e2,stroke:#c0392b,stroke-width:2px
    state "No pin" as Free
    state "Pinned, writer monitored" as Pinned
    state "Pinned, no writer: the shape lacks what is past the pin" as Orphan
    state "Removal asked for" as Asked
    [*] --> Free
    Free --> Pinned: a commit is delivered
    Free --> Orphan: a commit is not delivered
    Pinned --> Free: a flush reaches the last commit sent
    Pinned --> Orphan: the writer exits, or a commit is not delivered
    Orphan --> Asked: the exit was a crash or asked for it, else the stall check does
    Asked --> Free: remove_subscription drops the shape and its pin
    class Asked mayBreak
```

Before the fix, `Asked` had already dropped the pin.
