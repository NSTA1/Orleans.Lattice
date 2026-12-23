---- MODULE WalBirthPosition ----
EXTENDS Integers, FiniteSets

\* Where a leaf that a division has created starts to read the log (#7003).
\*
\* A new leaf holds nothing below its birth position: its rows are written to the log again
\* above it. Its pin starts there, so the log may be trimmed up to it. The leaf did not know
\* that position when it opened again. Without a stored snapshot it read from the start of
\* the log, saved a snapshot half way, below its own pin, the log was trimmed to the pin, and
\* the next opening refused every call for good, although nothing was missing.
\*
\* The rule. The division stores the position b in the leaf's row. An opening that would
\* start below b starts at b. If the log is trimmed past b, b is ignored: a trim that began
\* before the division may do that, and the leaf misses nothing (#7008). An operator rebuild
\* that finds no snapshot raises b to just below the oldest record, and marks it: it vouches
\* that nothing below b is asked for any more. Past a marked b a trim has taken something, so
\* the leaf refuses, and while it reads it looks after each slice whether the slice was still
\* there. If not, it refuses too: a new attempt could do nothing else.
\*
\* One log partition, one leaf. The old rule opens beside the new one from the same stored
\* state, as a ghost: the new rule must never be worse. See BirthPositionRefinement.md.
CONSTANTS MaxOff, MaxFaults

HeadAtBirth == 2
Births == {-1, 0, 1}
Offs == 0..(MaxOff - 1)
Pos == -1..(MaxOff - 1)

VARIABLES
    head,     \* the offset the log assigns next
    tail,     \* the oldest offset the log still serves
    pin,      \* the leaf's pin: the log may be trimmed up to it
    late,     \* a trim that read its pins before the division is still under way
    mine,     \* the leaf's own acknowledged records
    waived,   \* those an operator has given up by a rebuild
    row,      \* the leaf's row: checkpoint, whether a stored snapshot ever covered the
              \* partition, b, and the rebuild's mark on b
    snap,     \* the stored snapshot: whether there is one, its claim and its rows
    up,       \* the leaf: "down", "reading", "open" or "refused"
    cache,    \* the records its rows hold
    rp,       \* its read position
    slice,    \* a record it has read but not yet looked after, or -1
    cov,      \* the highest claim it believes to be stored
    from,     \* the position this opening started from
    atB,      \* whether that is b, above where the old rule starts
    old,      \* ghost: the old rule's opening from the same stored state
    spoiled,  \* ghost: a rebuild found no snapshot, or a pin was raised from an unsaved one
    odd,      \* ghost: a trim has passed the pin, or an older silo has dropped b
    rebuiltAt,\* ghost: the oldest offset at the last such rebuild
    known,    \* ghost: a division's b is still in the row
    faults    \* environment faults spent

log == <<head, tail, pin, late, mine, waived>>
stored == <<row, snap>>
memory == <<up, cache, rp, slice, cov, from, atB>>
ghosts == <<spoiled, odd, rebuiltAt, known>>
vars == <<log, stored, memory, old, ghosts, faults>>

Max(x, y) == IF x > y THEN x ELSE y
Min(x, y) == IF x < y THEN x ELSE y
Owed == mine \ waived
NoSnapshot == [exists |-> FALSE, claim |-> -1, rows |-> {}]
NoOld == [up |-> "none", rp |-> -1, cache |-> {}]

TypeOK ==
    /\ head \in 0..MaxOff
    /\ tail \in 0..MaxOff
    /\ pin \in Pos
    /\ late \in BOOLEAN
    /\ mine \subseteq Offs
    /\ waived \subseteq mine
    /\ row \in [cp : Pos, covered : BOOLEAN, b : Pos, marked : BOOLEAN]
    /\ snap \in [exists : BOOLEAN, claim : Pos, rows : SUBSET Offs]
    /\ up \in {"down", "reading", "open", "refused"}
    /\ cache \subseteq Offs
    /\ rp \in Pos
    /\ slice \in Pos
    /\ cov \in Pos
    /\ from \in Pos
    /\ atB \in BOOLEAN
    /\ old \in [up : {"none", "reading", "refused"}, rp : Pos, cache : SUBSET Offs]
    /\ spoiled \in BOOLEAN
    /\ odd \in BOOLEAN
    /\ rebuiltAt \in 0..MaxOff
    /\ known \in BOOLEAN
    /\ faults \in 0..MaxFaults

---------------------------------------------------------------------------
\* The properties.

Short(rows) == ~(Owed \subseteq rows)
SnapshotGone == row.covered /\ ~snap.exists

\* What the old rule serves in the end, if the log stays as it is.
OldServesAll == old.up = "reading" /\ Owed \subseteq old.cache \cup (Max(old.rp + 1, tail)..(MaxOff - 1))

\* Whatever snapshot saves fail or stop half way, a leaf born by a division opens again. It
\* refuses only when a stored snapshot is gone.
BirthLeafOpens == (up = "refused" /\ ~spoiled /\ ~odd) => SnapshotGone

\* And it then holds every record it has acknowledged.
OpenLeafIsWhole == (up = "open" /\ ~spoiled) => ~Short(cache)

\* From the same stored state, the leaf never opens with rows missing where the old rule
\* refuses or serves everything.
NeverQuieterThanBefore == (up = "open" /\ Short(cache)) => ~(old.up = "refused" \/ OldServesAll)

\* Nor does it refuse where the old rule serves everything, but for a
\* division's b that a rebuild has marked.
RefusesNoMoreThanBefore == (up = "refused" /\ OldServesAll) => (row.marked /\ known)

\* A rebuild repairs a leaf: it does not refuse again until the log is trimmed further.
RebuildRepairs == (up = "refused" /\ row.marked /\ ~SnapshotGone) => tail > rebuiltAt

\* Rows go missing behind a marked b only when a stored claim at b or above took its place.
MarkedPositionHolds == (up = "open" /\ row.marked /\ Short(cache)) => (from >= row.b /\ ~atB)

Init ==
    /\ row \in {[cp |-> -1, covered |-> FALSE, b |-> x, marked |-> FALSE] : x \in Births}
    /\ head = HeadAtBirth
    /\ tail = 0
    /\ pin = row.b
    /\ late = TRUE
    /\ mine = {}
    /\ waived = {}
    /\ snap = NoSnapshot
    /\ up = "open"
    /\ cache = {}
    /\ rp = row.b
    /\ slice = -1
    /\ cov = -1
    /\ from = row.b
    /\ atB = FALSE
    /\ old = NoOld
    /\ spoiled = FALSE
    /\ odd = FALSE
    /\ rebuiltAt = 0
    /\ known = (row.b >= 0)
    /\ faults = 0

---------------------------------------------------------------------------
\* The log.

\* An open leaf writes. Its read position follows only when nothing lies between.
Write ==
    /\ up = "open"
    /\ head < MaxOff
    /\ head' = head + 1
    /\ mine' = mine \cup {head}
    /\ cache' = cache \cup {head}
    /\ rp' = IF rp = head - 1 THEN head ELSE rp
    /\ old' = NoOld
    /\ UNCHANGED <<tail, pin, late, waived, stored, up, slice, cov, from, atB, ghosts, faults>>

OtherLeafWrites ==
    /\ head < MaxOff
    /\ head' = head + 1
    /\ rp' = IF up = "open" /\ rp = head - 1 THEN head ELSE rp
    /\ UNCHANGED <<tail, pin, late, mine, waived, stored, up, cache, slice, cov, from, atB, old, ghosts, faults>>

Trim ==
    /\ tail <= pin
    /\ tail' = pin + 1
    /\ UNCHANGED <<head, pin, late, mine, waived, stored, memory, old, ghosts, faults>>

\* A trim that read the pins before the division (#7008). It stops at the head it read then.
LateTrim(t) ==
    /\ late
    /\ late' = FALSE
    /\ tail' = Max(tail, t)
    /\ odd' = (odd \/ t > pin + 1)
    /\ UNCHANGED <<head, pin, mine, waived, stored, memory, old, spoiled, rebuiltAt, known, faults>>

---------------------------------------------------------------------------
\* The leaf reads and saves.

Live == up \in {"reading", "open"}

\* A cold opening keeps the higher checkpoint its row holds until it has read that far.
Reached == IF up = "reading" /\ ~snap.exists THEN Max(row.cp, rp) ELSE rp

PersistCheckpoint ==
    /\ Live
    /\ row' = [row EXCEPT !.cp = Reached]
    /\ UNCHANGED <<log, snap, memory, old, ghosts, faults>>

\* A save that succeeds, at any position: half way through an opening too. The store keeps
\* the higher claim. A save that fails changes nothing and has no step.
ClaimNow == rp
Save ==
    /\ Live
    /\ IF ~snap.exists \/ ClaimNow >= snap.claim
       THEN snap' = [exists |-> TRUE, claim |-> ClaimNow, rows |-> cache]
       ELSE /\ snap.rows \subseteq cache
            /\ snap' = [snap EXCEPT !.rows = cache]
    /\ cov' = Max(cov, snap'.claim)
    /\ UNCHANGED <<log, row, up, cache, rp, slice, from, atB, old, ghosts, faults>>

\* A silo of v10.6.0 takes a save that failed for one that is stored (#6999).
FalseSave ==
    /\ Live
    /\ rp > cov
    /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ cov' = rp
    /\ spoiled' = TRUE
    /\ UNCHANGED <<log, stored, up, cache, rp, slice, from, atB, old, odd, rebuiltAt, known>>

\* The covered flag is stored no later than the pin that relies on it.
PublishPin ==
    /\ Live
    /\ cov >= 0
    /\ row' = [row EXCEPT !.cp = Reached, !.covered = TRUE]
    /\ pin' = Max(pin, Min(cov, Reached))
    /\ UNCHANGED <<head, tail, late, mine, waived, snap, memory, old, ghosts, faults>>

\* An open leaf reads on to the head.
ReadOn ==
    /\ up = "open"
    /\ rp + 1 < head
    /\ tail <= rp + 1
    /\ rp' = rp + 1
    /\ cache' = cache \cup ({rp + 1} \cap mine)
    /\ UNCHANGED <<log, stored, up, slice, cov, from, atB, old, ghosts, faults>>

---------------------------------------------------------------------------
\* The leaf stops and opens.

Down ==
    /\ up' = "down"
    /\ cache' = {}
    /\ rp' = -1
    /\ slice' = -1
    /\ cov' = -1
    /\ from' = -1
    /\ atB' = FALSE

Stop ==
    /\ up # "down"
    /\ Down
    /\ old' = NoOld
    /\ UNCHANGED <<log, stored, ghosts, faults>>

Trimmed(p) == tail > p + 1

\* Where the old rule starts, and when it refuses: a stored position that is not -1 and whose
\* next record is gone. A cold opening starts below its checkpoint, but checks that one.
OldStart == IF snap.exists THEN snap.claim ELSE -1
OldChecked == IF snap.exists THEN snap.claim ELSE row.cp
OldRefuses == OldChecked >= 0 /\ Trimmed(OldChecked)

UsesB == row.b > OldStart /\ ~Trimmed(row.b)
Refuses ==
    \/ SnapshotGone
    \/ row.b > OldStart /\ Trimmed(row.b) /\ row.marked
    \/ ~UsesB /\ OldRefuses
StartAt == IF UsesB THEN row.b ELSE OldStart

Open ==
    /\ up = "down"
    /\ old' = IF old # NoOld THEN old
              ELSE IF SnapshotGone \/ OldRefuses THEN [NoOld EXCEPT !.up = "refused"]
              ELSE [up |-> "reading", rp |-> OldStart, cache |-> IF snap.exists THEN snap.rows ELSE {}]
    /\ IF Refuses
       THEN /\ up' = "refused"
            /\ UNCHANGED <<cache, rp, cov, from, atB>>
       ELSE /\ up' = "reading"
            /\ rp' = StartAt
            /\ from' = StartAt
            /\ atB' = UsesB
            /\ cache' = IF snap.exists THEN snap.rows ELSE {}
            /\ cov' = OldStart
    /\ UNCHANGED <<log, stored, slice, ghosts, faults>>

\* The old rule reads whatever the new one has passed, at the same moment.
OldReads(p) ==
    old' = IF old.up # "reading" \/ old.rp >= p THEN old
           ELSE [old EXCEPT !.rp = p, !.cache = @ \cup ((Max(old.rp + 1, tail)..p) \cap mine)]

Next1 == Min(Max(rp + 1, tail), head - 1)
Looks == atB /\ row.marked

\* A trimmed stretch is passed over in silence.
Read ==
    /\ up = "reading"
    /\ rp + 1 < head
    /\ ~Looks
    /\ rp' = Next1
    /\ cache' = cache \cup ({Next1} \cap mine \cap (tail..(MaxOff - 1)))
    /\ OldReads(Next1)
    /\ UNCHANGED <<log, stored, up, slice, cov, from, atB, ghosts, faults>>

ReadSlice ==
    /\ up = "reading"
    /\ rp + 1 < head
    /\ Looks
    /\ slice = -1
    /\ slice' = Next1
    /\ OldReads(Next1)
    /\ UNCHANGED <<log, stored, up, cache, rp, cov, from, atB, ghosts, faults>>

\* The slice counts only if it was still there. Nothing is claimed before this look.
Look ==
    /\ slice # -1
    /\ IF Trimmed(rp)
       THEN /\ up' = "refused"
            /\ UNCHANGED <<cache, rp>>
       ELSE /\ rp' = slice
            /\ cache' = cache \cup ({slice} \cap mine)
            /\ UNCHANGED up
    /\ slice' = -1
    /\ UNCHANGED <<log, stored, cov, from, atB, old, ghosts, faults>>

OpeningEnds ==
    /\ up = "reading"
    /\ slice = -1
    /\ rp + 1 >= head
    /\ up' = "open"
    /\ OldReads(rp)
    /\ UNCHANGED <<log, stored, cache, rp, slice, cov, from, atB, ghosts, faults>>

---------------------------------------------------------------------------
\* The environment.

LoseSnapshot ==
    /\ up = "down"
    /\ old = NoOld
    /\ snap.exists
    /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ snap' = NoSnapshot
    /\ UNCHANGED <<log, row, memory, old, ghosts>>

\* An operator rebuilds the leaf from its snapshot and the log. If the snapshot is gone, what
\* only it held is given up, and the covered flag goes. The pin cannot come down.
RaisedB == IF row.b >= 0 THEN Max(row.b, tail - 1) ELSE row.b

Rebuild ==
    /\ up \in {"open", "refused"}
    /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ IF snap.exists
       THEN /\ row' = [row EXCEPT !.cp = -1]
            /\ UNCHANGED <<waived, spoiled, rebuiltAt>>
       ELSE /\ row' = [cp |-> -1, covered |-> FALSE, b |-> RaisedB, marked |-> row.b >= 0]
            /\ waived' = waived \cup {o \in mine : o < tail}
            /\ spoiled' = TRUE
            /\ rebuiltAt' = tail
    /\ Down
    /\ old' = NoOld
    /\ UNCHANGED <<head, tail, pin, late, mine, snap, odd, known>>

\* A silo of an older build rewrites the row and drops b and its mark.
OlderSiloDropsB ==
    /\ row.b # -1
    /\ row' = [row EXCEPT !.b = -1, !.marked = FALSE]
    /\ odd' = TRUE
    /\ known' = FALSE
    /\ old = NoOld
    /\ up \in {"down", "open"}
    /\ UNCHANGED <<log, snap, memory, old, spoiled, rebuiltAt, faults>>

Stutter == UNCHANGED vars

Next ==
    \/ Write
    \/ OtherLeafWrites
    \/ Trim
    \/ \E t \in 1..HeadAtBirth : LateTrim(t)
    \/ PersistCheckpoint
    \/ Save
    \/ FalseSave
    \/ PublishPin
    \/ ReadOn
    \/ Stop
    \/ Open
    \/ Read
    \/ ReadSlice
    \/ Look
    \/ OpeningEnds
    \/ LoseSnapshot
    \/ Rebuild
    \/ OlderSiloDropsB
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
