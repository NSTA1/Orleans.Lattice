---- MODULE WalCarriedPrepares ----
EXTENDS Integers, FiniteSets, Sequences

\* Batches whose prepares bring their stamp from elsewhere, and range deletes over their keys, on one
\* leaf that opens again from its log (#7006).
\*
\* An opening applies a range delete before the commits of batches. So it has to know which prepares
\* belong to batches that the leaf had settled when the delete came: the delete removed what those
\* had brought. For a prepare the leaf stamped itself, the stamps say so. A prepare that comes from
\* another leaf, shard or cluster keeps its stamp, which can lie below the delete's although it came
\* later. For those the delete records how far the leaf had taken them in: per log partition the
\* offset of the last one. It also names the keys of the batches that were still open.
\*
\* A batch comes in one of two ways:
\*   handed   It was prepared on the leaf's neighbour, before that divided. The neighbour's record of
\*            it is in the log, and the leaf has a marker for it. After the commit the neighbour hands
\*            the value on, and the leaf logs it once more.
\*   passed   Another shard or cluster passes the prepare on, and the leaf commits it like its own.
\*
\* Two batches, one key each, a counter or a plain value, and range deletes over both keys.
CONSTANTS
    MaxDeletes,   \* range deletes
    MaxReopens,   \* how often the leaf stops and opens again
    Plain         \* TRUE: both keys are plain values, FALSE: each key can also be a counter

Batches == {1, 2}
Partitions == {1, 2}
Dels == 1..MaxDeletes
Max(x, y) == IF x > y THEN x ELSE y

\* Stamps. The leaf's clock gives multiples of 10. A sum lies one above the clock, and what comes
\* from elsewhere lies between two of the clock's stamps.
Tick(t) == ((t \div 10) + 1) * 10
Elsewhere == {5, 15}

VARIABLES
    shape,    \* per batch: how it comes, its stamp, whether its key is a counter, its log partition,
              \* and whether it is from another cluster, so that its first record has a foreign stamp
    batch,    \* per batch: "away", "sent", "stored", "held" or "done"
    decided,  \* the committed batches
    marker,   \* the batches of which the leaf has only a marker
    names,    \* the batches of which it has only the name, from a snapshot
    divided,  \* the leaf has divided again since
    held,     \* per batch: which record of its prepare the leaf holds, "none", "old" or "new"
    row,      \* per key: stamp, whether it is live, and what it shows: "base", "batch"
    clock,    \* the leaf's clock
    upTo,     \* per partition: the offset of the last prepare from elsewhere the leaf has taken in
    del,      \* per range delete: its phase, stamp and partition, the keys it removes and leaves
              \* alone, the counters of open batches, the keys it found deleted, and what upTo was
    wal,      \* per partition: the records in their order
    removed,  \* ghost, per key: what a delete has removed for good
    owed,     \* ghost: the batches that were committed after the last delete, and are not below a newer row
    missed,   \* ghost: the batches that were open when a delete came, and of which the leaf knew nothing
    reopens

vars == <<shape, batch, decided, marker, names, divided, held, row, clock, upTo, del, wal, removed, owed, missed, reopens>>

NoRow == [ts |-> 0, live |-> FALSE, shows |-> {}]
Tomb(t) == [ts |-> t, live |-> FALSE, shows |-> {}]
Merge(r, v) == IF v.ts > r.ts THEN v ELSE r
NoDelete == [phase |-> "none", ts |-> 0, part |-> 1, hits |-> {}, spared |-> {}, open |-> {}, buried |-> {},
             upTo |-> <<0, 0>>, gone |-> [b \in Batches |-> {}]]

TypeOK ==
    /\ batch \in [Batches -> {"away", "sent", "stored", "held", "done"}]
    /\ decided \subseteq Batches
    /\ marker \subseteq Batches /\ names \subseteq Batches /\ divided \in BOOLEAN
    /\ held \in [Batches -> {"none", "old", "new"}]
    /\ \A b \in Batches : row[b].ts \in Nat /\ row[b].shows \subseteq {"base", "batch"}
    /\ \A b \in Batches : ~row[b].live => row[b].shows = {}
    /\ clock \in Nat
    /\ upTo \in [Partitions -> 0..6]
    /\ \A d \in Dels : del[d].phase \in {"none", "sent", "stored", "done"}
    /\ \A p \in Partitions : Len(wal[p]) <= 6
    /\ \A b \in Batches : removed[b] \subseteq {"base", "batch"}
    /\ owed \subseteq decided /\ missed \subseteq Batches
    /\ reopens \in 0..MaxReopens

InFlight(d) == del[d].phase \in {"sent", "stored"}
Deleting == \E d \in Dels : InFlight(d)
Quiet == ~Deleting /\ \A b \in Batches : batch[b] \notin {"sent", "stored"}

---------------------------------------------------------------------------
\* What an opening makes of the log.

\* A commit adds a counter's change just above the row. A plain value keeps the prepare's stamp.
Committed(r, b, above) ==
    IF shape[b].counter
    THEN [ts |-> Max(r.ts, above) + 1, live |-> TRUE, shows |-> r.shows \cup {"batch"}]
    ELSE Merge(r, [ts |-> shape[b].ts, live |-> TRUE, shows |-> {"batch"}])

\* The record of batch b's prepare that a reader holds: which of the two, and where it lies.
NotHeld == [kind |-> "none", at |-> 0]
FromElsewhere(b, kind) == kind = "new" \/ shape[b].foreign

\* Whether the leaf had settled the batch when delete d came.
Settled(b, h, d) ==
    /\ h.kind # "none"
    /\ shape[b].ts < d.ts
    /\ b \notin d.spared
    /\ ~(shape[b].counter /\ b \in d.open)
    /\ FromElsewhere(b, h.kind) => h.at <= d.upTo[shape[b].part]

\* A reader's state: the rows, and the prepares it holds.
ApplyDelete(s, d) ==
    [row |-> [b \in Batches |->
                IF b \notin d.spared /\ (s.row[b].ts # 0 \/ Settled(b, s.held[b], d))
                THEN Merge(s.row[b], Tomb(d.ts)) ELSE s.row[b]],
     held |-> [b \in Batches |-> IF Settled(b, s.held[b], d) THEN NotHeld ELSE s.held[b]]]

RECURSIVE ReadPrepares(_, _, _), ReadInPlace(_, _, _), Deletes(_, _, _)
Prepared(s, p, i) == [s EXCEPT !.held[wal[p][i].b] = [kind |-> wal[p][i].kind, at |-> i]]
ReadPrepares(s, p, i) ==
    IF i > Len(wal[p]) THEN s
    ELSE ReadPrepares(IF wal[p][i].kind = "delete" THEN s ELSE Prepared(s, p, i), p, i + 1)
ReadInPlace(s, p, i) ==
    IF i > Len(wal[p]) THEN s
    ELSE ReadInPlace(IF wal[p][i].kind = "delete" THEN ApplyDelete(s, del[wal[p][i].b]) ELSE Prepared(s, p, i),
                     p, i + 1)
Deletes(s, p, i) ==
    IF i > Len(wal[p]) THEN s
    ELSE Deletes(IF wal[p][i].kind = "delete" THEN ApplyDelete(s, del[wal[p][i].b]) ELSE s, p, i + 1)

Born == [b \in Batches |-> IF shape[b].base THEN [ts |-> 1, live |-> TRUE, shows |-> {"base"}] ELSE NoRow]
Start == [row |-> Born, held |-> [b \in Batches |-> NotHeld]]

\* The partition that is read last applies its range deletes where they stand. Those of the other one
\* wait until everything has been read.
Read(last) ==
    LET first == 3 - last
    IN  Deletes(ReadInPlace(ReadPrepares(Start, first, 1), last, 1), first, 1)
Opened(last) ==
    LET s == Read(last)
    IN  [row |-> [b \in Batches |->
                    IF b \in decided /\ s.held[b].kind # "none" THEN Committed(s.row[b], b, shape[b].ts)
                    ELSE s.row[b]],
         held |-> [b \in Batches |-> IF b \in decided THEN "none" ELSE s.held[b].kind]]

---------------------------------------------------------------------------
\* The properties.

\* A delete that finds a tombstone at a key leaves that as it is. An opening puts the newer one there,
\* and a plain value that comes later with a stamp between the two is then deleted: a known limit
\* (#7057).
UnderATombstone(b) ==
    \E d \in Dels : /\ del[d].phase # "none" /\ b \in del[d].buried
                   /\ ~shape[b].counter /\ shape[b].ts < del[d].ts

\* A delete never comes while a batch is open of which the leaf knows nothing (#7043).
NoneMissed == missed = {}

\* While nothing is under way, an opening shows what the leaf shows.
OpeningAgrees ==
    Quiet => \A last \in Partitions, b \in Batches :
        ~UnderATombstone(b) /\ (b \in decided => batch[b] = "done") => Opened(last).row[b].shows = row[b].shows

\* What a range delete has removed does not come back.
DeletedStaysDeleted == \A b \in Batches : row[b].shows \cap removed[b] = {}

\* A value that is acknowledged after a range delete has ended stays.
CommittedStays ==
    \A b \in owed : batch[b] = "done" /\ ~UnderATombstone(b) => "batch" \in row[b].shows

Init ==
    /\ shape \in [Batches -> [way : {"handed", "passed"}, ts : Elsewhere, counter : BOOLEAN, part : Partitions,
                              foreign : BOOLEAN, base : BOOLEAN]]
    /\ \A b \in Batches : shape[b].way = "passed" => shape[b].foreign
    /\ shape[1].part = 1
    /\ Plain => \A b \in Batches : ~shape[b].counter
    /\ \A b \in Batches : shape[b].counter => ~shape[b].foreign \/ shape[b].way = "passed"
    /\ batch = [b \in Batches |-> "away"]
    /\ decided = {}
    /\ marker = {b \in Batches : shape[b].way = "handed"}
    /\ names = {}
    /\ divided = FALSE
    /\ held = [b \in Batches |-> "none"]
    /\ row = Born
    /\ clock = 1
    /\ upTo = [p \in Partitions |-> 0]
    /\ del = [d \in Dels |-> NoDelete]
    /\ LET old(p, b) == IF shape[b].way = "handed" /\ shape[b].part = p THEN <<[kind |-> "old", b |-> b]>> ELSE <<>>
       IN  wal = [p \in Partitions |-> old(p, 1) \o old(p, 2)]
    /\ removed = [b \in Batches |-> {}]
    /\ owed = {}
    /\ missed = {}
    /\ reopens = 0

---------------------------------------------------------------------------
\* The batches.

\* The batches that count for CommittedStays once b is decided.
Owes(b) == IF ~Deleting /\ (shape[b].counter \/ row[b].ts < shape[b].ts) THEN owed \cup {b} ELSE owed

\* A batch that the leaf's neighbour holds is decided there.
Decide(b) ==
    /\ shape[b].way = "handed" /\ batch[b] = "away"
    /\ b \notin decided
    /\ decided' = decided \cup {b}
    /\ owed' = Owes(b)
    /\ UNCHANGED <<shape, batch, marker, names, divided, held, row, clock>>
    /\ UNCHANGED <<upTo, del, wal, removed, missed, reopens>>

\* The prepare arrives. A value that is handed on arrives after its batch was decided.
Send(b) ==
    /\ batch[b] = "away"
    /\ shape[b].way = "handed" => b \in decided
    /\ batch' = [batch EXCEPT ![b] = "sent"]
    /\ UNCHANGED <<shape, decided, marker, names, divided, held, row, clock>>
    /\ UNCHANGED <<upTo, del, wal, removed, owed, missed, reopens>>

Store(b) ==
    /\ batch[b] = "sent"
    /\ batch' = [batch EXCEPT ![b] = "stored"]
    /\ wal' = [wal EXCEPT ![shape[b].part] = Append(@, [kind |-> "new", b |-> b])]
    /\ UNCHANGED <<shape, decided, marker, names, divided, held, row, clock>>
    /\ UNCHANGED <<upTo, del, removed, owed, missed, reopens>>

\* The leaf learns the offset and takes the prepare in.
OffsetOf(b) == CHOOSE i \in 1..Len(wal[shape[b].part]) : wal[shape[b].part][i] = [kind |-> "new", b |-> b]
Take(b) ==
    /\ batch[b] = "stored"
    /\ upTo' = [upTo EXCEPT ![shape[b].part] = Max(@, OffsetOf(b))]
    /\ clock' = Max(clock, shape[b].ts)
    /\ batch' = [batch EXCEPT ![b] = "held"]
    /\ held' = [held EXCEPT ![b] = "new"]
    /\ UNCHANGED <<shape, decided, marker, names, divided, row, del, wal, removed, owed, missed, reopens>>

\* The leaf commits what it holds. A counter's change waits for a delete that is being logged, up to
\* the moment it is added. A name from a snapshot may be left behind.
Commit(b, forgets) ==
    /\ batch[b] = "held"
    /\ shape[b].counter => ~Deleting
    /\ LET now == IF held[b] = "none" THEN row[b] ELSE Committed(row[b], b, clock)
       IN  row' = [row EXCEPT ![b] = now] /\ clock' = Max(clock, now.ts)
    /\ decided' = decided \cup {b}
    /\ owed' = IF b \in decided THEN owed ELSE Owes(b)
    /\ batch' = [batch EXCEPT ![b] = "done"]
    /\ held' = [held EXCEPT ![b] = "none"]
    /\ marker' = marker \ {b}
    /\ names' = IF forgets THEN names \ {b} ELSE names
    /\ UNCHANGED <<shape, divided, upTo, del, wal, removed, missed, reopens>>

---------------------------------------------------------------------------
\* The range deletes.

\* The batches the leaf knows to be open: those it holds, those whose prepare it is logging, and those
\* of which it has a marker.
Known == {b \in Batches : \/ batch[b] = "held"
                          \/ shape[b].way = "passed" /\ batch[b] \in {"sent", "stored"}
                          \/ shape[b].way = "handed" /\ batch[b] \in {"sent", "stored"}
                          \/ b \in marker}

\* Of a batch the leaf only has the name of, a delete spares the key if it has no value, and does not
\* count the batch as open: the name can be out of date.
Spared == {b \in Known \cup names : ~row[b].live}

BeginDelete(d) ==
    /\ del[d].phase = "none"
    /\ \A e \in 1..(d - 1) : del[e].phase = "done"
    /\ \E b \in Batches : row[b].live
    /\ \E p \in Partitions :
          del' = [del EXCEPT ![d] =
              [phase |-> "sent", ts |-> Tick(clock), part |-> p, hits |-> {b \in Batches : row[b].live},
               spared |-> Spared, open |-> {b \in Known : shape[b].counter},
               buried |-> {b \in Batches : row[b].ts # 0 /\ ~row[b].live /\ b \notin Known \cup names},
               upTo |-> upTo, gone |-> [b \in Batches |-> row[b].shows]]]
    /\ clock' = Tick(clock)
    /\ owed' = {}
    /\ missed' = missed \cup {b \in Batches : shape[b].way = "handed" /\ batch[b] = "away" /\ b \notin marker \cup names}
    /\ UNCHANGED <<shape, batch, decided, marker, names, divided, held, row, upTo, wal, removed, reopens>>

StoreDelete(d) ==
    /\ del[d].phase = "sent"
    /\ del' = [del EXCEPT ![d].phase = "stored"]
    /\ wal' = [wal EXCEPT ![del[d].part] = Append(@, [kind |-> "delete", b |-> d])]
    /\ UNCHANGED <<shape, batch, decided, marker, names, divided, held, row, clock>>
    /\ UNCHANGED <<upTo, removed, owed, missed, reopens>>

LandDelete(d) ==
    /\ del[d].phase = "stored"
    /\ del' = [del EXCEPT ![d].phase = "done"]
    /\ row' = [b \in Batches |-> IF b \in del[d].hits THEN Merge(row[b], Tomb(del[d].ts)) ELSE row[b]]
    /\ removed' = [b \in Batches |-> removed[b] \cup del[d].gone[b]]
    /\ UNCHANGED <<shape, batch, decided, marker, names, divided, held, clock, upTo, wal, owed, missed, reopens>>

---------------------------------------------------------------------------
\* The leaf stops and opens again.

\* From the log: what is stored takes effect, what is not is sent again. The marker is gone, but the
\* leaf reads the neighbour's record of an open batch and holds that.
Offsets(p) == {i \in 1..Len(wal[p]) : wal[p][i].kind # "delete" /\ FromElsewhere(wal[p][i].b, wal[p][i].kind)}
\* Reading a record moves the clock past its stamp.
ReadStamp(b, s) ==
    IF \E i \in 1..Len(wal[shape[b].part]) : wal[shape[b].part][i].kind # "delete" /\ wal[shape[b].part][i].b = b
    THEN Max(s.row[b].ts, shape[b].ts) ELSE s.row[b].ts
Reopen(last) ==
    /\ reopens < MaxReopens
    /\ reopens' = reopens + 1
    /\ \A d \in Dels : del[d].phase # "sent"
    /\ LET s == Opened(last)
       IN  /\ row' = s.row
           /\ held' = s.held
           /\ clock' = Max(clock, Max(ReadStamp(1, s), ReadStamp(2, s)))
           /\ batch' = [b \in Batches |->
                  IF b \in decided THEN "done"
                  ELSE IF batch[b] = "stored" \/ shape[b].way = "handed" THEN "held"
                  ELSE IF batch[b] = "sent" THEN "away" ELSE batch[b]]
    /\ upTo' = [p \in Partitions |->
                   IF Offsets(p) = {} THEN 0 ELSE CHOOSE i \in Offsets(p) : \A j \in Offsets(p) : j <= i]
    /\ removed' = [b \in Batches |->
          removed[b] \cup UNION {IF del[d].phase = "stored" THEN del[d].gone[b] ELSE {} : d \in Dels}]
    /\ del' = [d \in Dels |-> IF del[d].phase = "stored" THEN [del[d] EXCEPT !.phase = "done"] ELSE del[d]]
    /\ marker' = {}
    /\ names' = {}
    /\ UNCHANGED <<shape, divided, decided, wal, owed, missed>>

\* From a snapshot of its present state, which is not there later. It holds the offsets, and of the
\* markers the names of the batches.
ReopenFromSnapshot ==
    /\ reopens < MaxReopens
    /\ reopens' = reopens + 1
    /\ Quiet
    /\ upTo' = upTo
    /\ marker' = {}
    /\ names' = names \cup marker
    /\ UNCHANGED <<shape, divided, batch, decided, held, row, clock, del, wal, removed, owed, missed>>

\* The leaf divides again, and the leaf with the two keys is a new one. It gets markers and names.
DivideAgain ==
    /\ ~divided
    /\ Quiet
    /\ names # {}
    /\ divided' = TRUE
    /\ names' = names
    /\ UNCHANGED <<shape, batch, decided, marker, held, row, clock, upTo, del, wal, removed, owed, missed, reopens>>

Stutter == UNCHANGED vars

Next ==
    \/ \E b \in Batches : Decide(b)
    \/ \E b \in Batches, forgets \in BOOLEAN : Commit(b, forgets)
    \/ \E b \in Batches : Send(b)
    \/ \E b \in Batches : Store(b)
    \/ \E b \in Batches : Take(b)
    \/ \E d \in Dels : BeginDelete(d)
    \/ \E d \in Dels : StoreDelete(d)
    \/ \E d \in Dels : LandDelete(d)
    \/ \E last \in Partitions : Reopen(last)
    \/ ReopenFromSnapshot
    \/ DivideAgain
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
