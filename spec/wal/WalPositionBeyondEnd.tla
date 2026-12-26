---- MODULE WalPositionBeyondEnd ----
EXTENDS Integers, FiniteSets

\* A leaf whose stored position lies beyond the end of its log (#7037).
\*
\* A position says "read up to here". A leaf of a tree that was resized online took positions in the
\* longer log of the old tree for its own (#7034). Its row, its snapshot and its pin can name such a
\* position. Whatever is then written below it is skipped by the next opening, and may be trimmed.
\*
\* The rule. A leaf that opens compares its stored positions with the end of the log. If one lies at or
\* beyond the end, it is false, and the leaf lowers all three before it reads. First the pin, so that the
\* log is trimmed no further. Then the snapshot: its claim goes down to just below the oldest record that
\* is left, and its rows stay, because some of them may be in no log. Last the row. Only then does it read,
\* from that claim. If it stops in between, the next opening finds what is left, as long as the log is
\* still shorter than the false position.
\*
\* Once the log is longer, nothing tells a false position from a true one. Whatever is lost by that,
\* and by a trim before the correction, stays lost.
\*
\* One leaf and one partition. See PositionBeyondEndRefinement.md.
CONSTANT MaxOff

Offs == 0..(MaxOff - 1)
Pos == -1..(MaxOff - 1)
Elsewhere == MaxOff      \* a value whose record went to the other tree's log
Places == {"row", "snap", "pin"}

VARIABLES
    head,     \* the offset the log assigns next
    tail,     \* the oldest offset the log still has
    pin,      \* the leaf's pin: the log may be trimmed up to it
    mine,     \* what the leaf has acknowledged
    row,      \* the position in the leaf's row
    snap,     \* the stored snapshot: whether there is one, its claim and its rows
    up,       \* the leaf: "down", one of the three steps of a correction, "reading" or "open"
    rp,       \* its read position
    cache,    \* what its rows hold
    came,     \* a position of the other log has been stored, which happens once
    false,    \* ghost: the places that name it
    lost,     \* ghost: records trimmed for a false pin, which no snapshot has
    blind     \* ghost: the leaf has opened when nothing could tell its false position any more

log == <<head, tail, pin, mine>>
stored == <<row, snap>>
leaf == <<up, rp, cache>>
ghosts == <<came, false, lost, blind>>
vars == <<log, stored, leaf, ghosts>>

Max(x, y) == IF x > y THEN x ELSE y
Min(x, y) == IF x < y THEN x ELSE y
NoSnapshot == [exists |-> FALSE, claim |-> -1, rows |-> {}]
Owed == mine \ lost
Live == up \in {"reading", "open"}

TypeOK ==
    /\ head \in 0..MaxOff
    /\ tail \in 0..MaxOff
    /\ pin \in Pos
    /\ mine \subseteq 0..MaxOff
    /\ row \in Pos
    /\ snap \in [exists : BOOLEAN, claim : Pos, rows : SUBSET (0..MaxOff)]
    /\ up \in {"down", "pin", "snapshot", "row", "reading", "open"}
    /\ rp \in Pos
    /\ cache \subseteq 0..MaxOff
    /\ came \in BOOLEAN
    /\ false \subseteq Places
    /\ lost \subseteq mine
    /\ blind \in BOOLEAN

\* An open leaf shows everything it has acknowledged.
OpenLeafIsWhole == (up = "open" /\ ~blind) => Owed \subseteq cache

\* A record that is trimmed is in the stored snapshot.
TrimmedIsStored == ~blind => \A o \in Owed : o >= tail \/ o \in snap.rows

\* A snapshot has everything it claims.
ClaimIsWhole == (~blind /\ "snap" \notin false) => {o \in Owed : o <= snap.claim} \subseteq snap.rows

\* No stored position of an open leaf lies at or beyond the end of the log.
PositionsAreTrue == (up = "open" /\ ~blind) => Max(row, Max(snap.claim, pin)) < head

Init ==
    /\ head = 0
    /\ tail = 0
    /\ pin = -1
    /\ mine = {}
    /\ row = -1
    /\ snap = NoSnapshot
    /\ up = "open"
    /\ rp = -1
    /\ cache = {}
    /\ came = FALSE
    /\ false = {}
    /\ lost = {}
    /\ blind = FALSE

---------------------------------------------------------------------------
\* The leaf writes, reads on and stores.

Write ==
    /\ up = "open"
    /\ head < MaxOff
    /\ head' = head + 1
    /\ mine' = mine \cup {head}
    /\ cache' = cache \cup {head}
    /\ rp' = IF rp = head - 1 THEN head ELSE rp
    /\ UNCHANGED <<tail, pin, stored, up, ghosts>>

OtherLeafWrites ==
    /\ head < MaxOff
    /\ head' = head + 1
    /\ rp' = IF up = "open" /\ rp = head - 1 THEN head ELSE rp
    /\ UNCHANGED <<tail, pin, mine, stored, up, cache, ghosts>>

ReadOn ==
    /\ up = "open"
    /\ rp + 1 < head
    /\ rp' = rp + 1
    /\ UNCHANGED <<log, stored, up, cache, ghosts>>

\* The store keeps the higher claim, so a lower one is not saved.
Save ==
    /\ Live
    /\ rp >= Max(snap.claim, 0)
    /\ snap' = [exists |-> TRUE, claim |-> rp, rows |-> cache]
    /\ UNCHANGED <<log, row, leaf, ghosts>>

StoreRow ==
    /\ Live
    /\ row' = Max(row, rp)
    /\ UNCHANGED <<log, snap, leaf, ghosts>>

PublishPin ==
    /\ Live
    /\ snap.exists
    /\ pin' = Max(pin, Min(row, snap.claim))
    /\ UNCHANGED <<head, tail, mine, stored, leaf, ghosts>>

Trim ==
    /\ tail <= pin
    /\ tail < head
    /\ tail' = Min(pin + 1, head)
    /\ lost' = IF "pin" \in false THEN lost \cup {o \in mine : o < tail' /\ o \notin snap.rows} ELSE lost
    /\ UNCHANGED <<head, pin, mine, stored, leaf, came, false, blind>>

Stop ==
    /\ up # "down"
    /\ up' = "down"
    /\ rp' = -1
    /\ cache' = {}
    /\ UNCHANGED <<log, stored, ghosts>>

\* An older build has stored a position of the other log: in the row, then in a snapshot, then in the pin.
\* The change it belongs to is in no record of this log, so only the snapshot can have it.
TakesAForeignPosition ==
    /\ up = "down"
    /\ ~came
    /\ came' = TRUE
    /\ \E p \in head..(MaxOff - 1) : \E places \in {{"row"}, {"row", "snap"}, Places} :
        /\ snap.exists \/ places = {"row"}
        /\ row' = p
        /\ snap' = IF "snap" \in places
                   THEN [snap EXCEPT !.claim = p, !.rows = @ \cup {Elsewhere}]
                   ELSE snap
        /\ mine' = IF "snap" \in places THEN mine \cup {Elsewhere} ELSE mine
        /\ pin' = IF "pin" \in places THEN p ELSE pin
        /\ false' = places
    /\ UNCHANGED <<head, tail, leaf, lost, blind>>

---------------------------------------------------------------------------
\* The leaf opens.

Highest == Max(row, snap.claim)
BeyondTheEnd == Highest > head - 1

\* It starts from its snapshot, whatever that claims, or else from nothing.
Loads == snap.exists
StartsReading ==
    /\ up' = "reading"
    /\ rp' = IF Loads THEN snap.claim ELSE -1
    /\ cache' = IF Loads THEN snap.rows ELSE {}

Open ==
    /\ up = "down"
    /\ IF BeyondTheEnd
       THEN up' = "pin" /\ UNCHANGED <<rp, cache, blind>>
       ELSE /\ StartsReading
            /\ blind' = (blind \/ (head > Highest /\ "snap" \in false))
    /\ UNCHANGED <<log, stored, came, false, lost>>

LowerPin ==
    /\ up = "pin"
    /\ pin' = -1
    /\ false' = false \ {"pin"}
    /\ up' = "snapshot"
    /\ UNCHANGED <<head, tail, mine, stored, rp, cache, came, lost, blind>>

\* The oldest record is asked for only now, when the log is trimmed no further.
LowerSnapshot ==
    /\ up = "snapshot"
    /\ snap' = [snap EXCEPT !.claim = Min(@, tail - 1)]
    /\ false' = false \ {"snap"}
    /\ up' = "row"
    /\ UNCHANGED <<log, row, rp, cache, came, lost, blind>>

LowerRow ==
    /\ up = "row"
    /\ row' = Min(row, tail - 1)
    /\ false' = false \ {"row"}
    /\ StartsReading
    /\ UNCHANGED <<log, snap, came, lost, blind>>

Read ==
    /\ up = "reading"
    /\ rp + 1 < head
    /\ rp' = rp + 1
    /\ cache' = cache \cup ({rp + 1} \cap mine)
    /\ UNCHANGED <<log, stored, up, ghosts>>

OpeningEnds ==
    /\ up = "reading"
    /\ rp + 1 >= head
    /\ up' = "open"
    /\ UNCHANGED <<log, stored, rp, cache, ghosts>>

Stutter == UNCHANGED vars

Next ==
    \/ Write
    \/ OtherLeafWrites
    \/ ReadOn
    \/ Save
    \/ StoreRow
    \/ PublishPin
    \/ Trim
    \/ Stop
    \/ TakesAForeignPosition
    \/ Open
    \/ LowerPin
    \/ LowerSnapshot
    \/ LowerRow
    \/ Read
    \/ OpeningEnds
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
