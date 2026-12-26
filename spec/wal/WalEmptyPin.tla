---- MODULE WalEmptyPin ----
EXTENDS Naturals, Sequences

\* What the trim may take from a partition in which a leaf holds nothing durable (#7051).
\*
\* A leaf reports per partition of the log how far it is. For a partition in which it holds no row
\* it says "nothing here up to clock F", and the trim may take every record up to F. A leaf that
\* writes there later is protected by four rules:
\*   Open.    The trim of an open leaf's partition stops at F as well. The clock an open leaf
\*            reports says what it has applied, not what a snapshot holds.
\*   Flight.  F lies below every write of the leaf that has a stamp and is not stored yet. Such
\*            a write is in no row, so the partition looks empty.
\*   Hold.    Before a record is logged whose stamp the leaf did not just take from its clock, the
\*            partition is held until a snapshot covers it (#4641).
\*   Row.     F is no higher than the clock in the stored row (#7059). After a stop the leaf's clock is
\*            what its row, its snapshot and the log tell, and its next stamp only lies above that.
\*
\* The clock after a stop also decides whether a new write counts: a row with a newer stamp beats it (#7060).
\*
\* One leaf and one partition. Writes elsewhere only move the clock. They may fail, so nothing keeps their stamps.
CONSTANTS MaxWrites, MaxClock, MaxStops

Writes == 1..MaxWrites
None == 0
Max(x, y) == IF x > y THEN x ELSE y
Min(x, y) == IF x < y THEN x ELSE y

VARIABLES
    clock,    \* the leaf's clock
    rowClock, \* the clock in its stored row
    write,    \* per write: its step, its stamp, and whether that is an old one
    log,      \* the records of the partition, in order
    trimmed,  \* how many of them have been trimmed
    rows,     \* the writes the open leaf holds in a row
    pin,      \* the stored pin: the clock F, how many records a snapshot covers, and the hold
    open,     \* the leaf is open and in the registry
    said,     \* the clock it has last reported there
    saving,   \* a snapshot is being saved: the writes in it, and the records it covers
    kept,     \* the snapshot in storage
    stops     \* hard stops so far

vars == <<clock, rowClock, write, log, trimmed, rows, pin, open, said, saving, kept, stops>>

New == [step |-> "new", ts |-> 0, old |-> FALSE]
Empty == [rows |-> {}, upTo |-> 0]
NoSave == [rows |-> {}, upTo |-> 0, on |-> FALSE]

Init ==
    /\ clock = 1
    /\ rowClock = 1
    /\ write = [w \in Writes |-> New]
    /\ log = <<>>
    /\ trimmed = 0
    /\ rows = {}
    /\ pin = [f |-> 0, upTo |-> 0, held |-> FALSE]
    /\ open = TRUE
    /\ said = 0
    /\ saving = NoSave
    /\ kept = Empty
    /\ stops = 0

TypeOK ==
    /\ clock \in 1..MaxClock
    /\ rowClock \in 1..MaxClock
    /\ \A w \in Writes : /\ write[w].step \in {"new", "stamped", "logged", "done", "lost"}
                         /\ write[w].ts \in 0..MaxClock /\ write[w].old \in BOOLEAN
    /\ Len(log) <= MaxWrites
    /\ trimmed \in 0..Len(log)
    /\ rows \subseteq Writes
    /\ pin.f \in 0..MaxClock /\ pin.upTo \in 0..MaxWrites /\ pin.held \in BOOLEAN
    /\ open \in BOOLEAN
    /\ said \in 0..MaxClock
    /\ stops \in 0..MaxStops

\* An acknowledged write is in the log or in a snapshot, so no stop can lose it.
InLog(w) == \E i \in (trimmed + 1)..Len(log) : log[i] = w
AcknowledgedIsKept == \A w \in Writes : write[w].step = "done" => InLog(w) \/ w \in kept.rows

\* An open leaf shows every acknowledged write.
OpenLeafShowsIt == open => \A w \in Writes : write[w].step = "done" => w \in rows

\* A new write is newer than every row the leaf holds, so it counts.
ClockCoversRows == \A w \in rows : write[w].ts <= clock

---------------------------------------------------------------------------
\* A write takes the next stamp, or brings an older one, as a copy or a replicated write does.
Stamp(w, old) ==
    /\ open /\ write[w].step = "new"
    /\ \A x \in Writes : x < w => write[x].step # "new"
    /\ IF old
       THEN \E t \in 1..clock : write' = [write EXCEPT ![w] = [step |-> "stamped", ts |-> t, old |-> TRUE]]
                               /\ UNCHANGED clock
       ELSE /\ clock < MaxClock
            /\ clock' = clock + 1
            /\ write' = [write EXCEPT ![w] = [step |-> "stamped", ts |-> clock + 1, old |-> FALSE]]
    /\ UNCHANGED <<rowClock, log, trimmed, rows, pin, open, said, saving, kept, stops>>

\* The hold is stored before the record.
AppendRecord(w) ==
    /\ open /\ write[w].step = "stamped"
    /\ pin' = IF write[w].old /\ pin.upTo = 0 THEN [pin EXCEPT !.held = TRUE] ELSE pin
    /\ log' = Append(log, w)
    /\ write' = [write EXCEPT ![w].step = "logged"]
    /\ UNCHANGED <<clock, rowClock, trimmed, rows, open, said, saving, kept, stops>>

Land(w) ==
    /\ open /\ write[w].step = "logged"
    /\ rows' = rows \cup {w}
    /\ write' = [write EXCEPT ![w].step = "done"]
    /\ UNCHANGED <<clock, rowClock, log, trimmed, pin, open, said, saving, kept, stops>>

\* A write to another partition moves the clock, also if its append fails.
WriteElsewhere ==
    /\ open /\ clock < MaxClock
    /\ clock' = clock + 1
    /\ UNCHANGED <<rowClock, write, log, trimmed, rows, pin, open, said, saving, kept, stops>>

InFlight == {w \in Writes : write[w].step \in {"stamped", "logged"}}
BelowWritesInFlight == CHOOSE t \in 0..clock : /\ \A w \in InFlight : t < write[w].ts
                                               /\ \A u \in (t + 1)..clock : \E w \in InFlight : u >= write[w].ts

\* The leaf reports, mostly right after it has stored its row. The store keeps the larger clock.
Report(storesRow) ==
    /\ open
    /\ said' = clock
    /\ rowClock' = IF storesRow THEN clock ELSE rowClock
    /\ pin' = IF rows = {} THEN [pin EXCEPT !.f = Max(@, Min(BelowWritesInFlight, rowClock'))] ELSE pin
    /\ UNCHANGED <<clock, write, log, trimmed, rows, open, saving, kept, stops>>

\* A snapshot covers the records before the first one that is not in a row.
Covered == CHOOSE n \in 0..Len(log) : /\ \A i \in 1..n : write[log[i]].step # "logged"
                                      /\ n = Len(log) \/ write[log[n + 1]].step = "logged"
SaveBegins ==
    /\ open /\ ~saving.on /\ rows # {}
    /\ saving' = [rows |-> rows, upTo |-> Covered, on |-> TRUE]
    /\ UNCHANGED <<clock, rowClock, write, log, trimmed, rows, pin, open, said, kept, stops>>

SaveEnds(stored) ==
    /\ open /\ saving.on
    /\ saving' = NoSave
    /\ kept' = IF stored THEN [rows |-> saving.rows, upTo |-> saving.upTo] ELSE kept
    /\ pin' = IF stored /\ saving.upTo > pin.upTo THEN [pin EXCEPT !.upTo = saving.upTo, !.held = FALSE] ELSE pin
    /\ UNCHANGED <<clock, rowClock, write, log, trimmed, rows, open, said, stops>>

\* The trim takes records from the front. With a snapshot it stops at what that covers. Without one
\* it stops at the pin's clock, and at a hold it takes nothing.
Limit == pin.f
Trim ==
    /\ trimmed < Len(log)
    /\ IF pin.upTo > 0 THEN trimmed < pin.upTo ELSE ~pin.held /\ write[log[trimmed + 1]].ts <= Limit
    /\ trimmed' = trimmed + 1
    /\ UNCHANGED <<clock, rowClock, write, log, rows, pin, open, said, saving, kept, stops>>

\* The process stops hard, and the leaf opens again: from its snapshot, then the log. Its clock is what its row
\* has, lifted by both. A snapshot names a clock at least as high as its rows' stamps; here it names no more.
Stop ==
    /\ open /\ stops < MaxStops
    /\ stops' = stops + 1
    /\ open' = FALSE
    /\ clock' = rowClock
    /\ rows' = {}
    /\ said' = 0
    /\ saving' = NoSave
    /\ write' = [w \in Writes |-> IF write[w].step \in {"stamped", "logged"} THEN [write[w] EXCEPT !.step = "lost"]
                                  ELSE write[w]]
    /\ UNCHANGED <<rowClock, log, trimmed, pin, kept>>

ReadsOn == {log[i] : i \in (Max(trimmed, kept.upTo) + 1)..Len(log)}
Newest(writes) == IF writes = {} THEN 0 ELSE CHOOSE t \in 1..MaxClock : /\ \E w \in writes : write[w].ts = t
                                                                        /\ \A w \in writes : write[w].ts <= t
Open ==
    /\ ~open
    /\ open' = TRUE
    /\ rows' = kept.rows \cup ReadsOn
    /\ clock' = Max(clock, Max(Newest(kept.rows), Newest(ReadsOn)))
    /\ UNCHANGED <<rowClock, write, log, trimmed, pin, said, saving, kept, stops>>

Stutter == UNCHANGED vars

Next ==
    \/ \E w \in Writes, old \in BOOLEAN : Stamp(w, old)
    \/ \E w \in Writes : AppendRecord(w)
    \/ \E w \in Writes : Land(w)
    \/ WriteElsewhere
    \/ \E storesRow \in BOOLEAN : Report(storesRow)
    \/ SaveBegins
    \/ \E stored \in BOOLEAN : SaveEnds(stored)
    \/ Trim
    \/ Stop
    \/ Open
    \/ Stutter

Spec == Init /\ [][Next]_vars
====