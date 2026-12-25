---- MODULE WalDivisionPosition ----
EXTENDS Integers, FiniteSets

\* From where in the log the two halves of a divided leaf read on (#7042, #5752).
\*
\* A leaf that divides hands its new half the upper rows and tells it where to start in each part of the
\* log. It raises its own position to the same value. Below that value neither needs anything: the rows
\* have it all. So it must not lie above what the dividing leaf has read. Two leaves have not read all:
\*
\* 1. A leaf that opens. It reads one part of the log after the other, and stores snapshots in between.
\*    A snapshot divides a leaf over its byte limit.
\* 2. A new half. It is told its positions at its birth and sets them after the rows have moved, one part
\*    after the other. After the first it can store a snapshot, and divide.
\*
\* v10.6.0 took a part without a position for one in which nothing is known, and named the end of the log.
\* Records that nobody had read were then skipped by both halves.
\*
\* The rules. A leaf does not divide before its opening has read every part. A new half that has read
\* nothing counts the position that it was told at its birth. A leaf that knows no position in a part
\* although it is open still names the end: from the start would hold the whole log back (#3094).
\*
\* Two parts of the log and three leaves, each the new half of the one before. "low" is a key that the
\* first leaf keeps, "high" one that moves each time. See DivisionPositionRefinement.md.
CONSTANT MaxOff

Leaves == 1..3
Parts == {"a", "b"}
Offs == 0..(MaxOff - 1)
Pos == -1..(MaxOff - 1)      \* -1: nothing
Groups == {"low", "high"}

VARIABLES
    head,     \* the offset each part of the log assigns next
    recs,     \* the acknowledged records: part, offset and key
    owner,    \* the leaf that owns the high key now
    unread,   \* the parts that the first leaf has still to read before it is open
    reads,    \* how far each leaf has read each part, or -1
    told,     \* the position each leaf was told at its birth
    rows      \* the records that each leaf's rows hold

log == <<head, recs>>
vars == <<log, owner, unread, reads, told, rows>>

Max(x, y) == IF x > y THEN x ELSE y
Min(x, y) == IF x < y THEN x ELSE y
Record == [part : Parts, off : Offs, key : Groups]
OwnerOf(g) == IF g = "low" THEN 1 ELSE owner

\* What a leaf knows to be in its rows, and what it tells its new half and takes for itself.
Known(l, p) == IF reads[l][p] >= 0 THEN reads[l][p] ELSE told[l][p]
Tells(l, p) == IF Known(l, p) < 0 THEN head[p] - 1 ELSE Min(head[p] - 1, Known(l, p))
Position(l, p) == Max(reads[l][p], told[l][p])

TypeOK ==
    /\ head \in [Parts -> 0..MaxOff]
    /\ recs \subseteq Record
    /\ owner \in Leaves
    /\ unread \subseteq Parts
    /\ reads \in [Leaves -> [Parts -> Pos]]
    /\ told \in [Leaves -> [Parts -> Pos]]
    /\ rows \in [Leaves -> SUBSET Record]

\* The owner of a key holds each of its records, or has still to read it.
SkippedBy(l, g) == {r \in recs : r.key = g /\ r \notin rows[l] /\ r.off <= Position(l, r.part)}
NewHalfSkipsNothing == SkippedBy(owner, "high") = {}
OldHalfSkipsNothing == SkippedBy(1, "low") = {}
\* Leaves that read on hold everything in the end.
EveryRecordArrives == <>[](\A r \in recs : r \in rows[OwnerOf(r.key)])

\* The first leaf opens from a snapshot. Each part of the log has two records, one of each key, and the
\* snapshot holds the first of them or none.
FirstHead == 2
Snapshots == {-1, 0}
Init ==
    /\ head = [p \in Parts |-> FirstHead]
    /\ recs = {[part |-> p, off |-> o, key |-> IF o = 0 THEN "low" ELSE "high"] : p \in Parts, o \in 0..(FirstHead - 1)}
    /\ owner = 1
    /\ unread = Parts
    /\ \E s \in Snapshots :
           /\ reads = [l \in Leaves |-> [p \in Parts |-> IF l = 1 THEN s ELSE -1]]
           /\ rows = [l \in Leaves |-> IF l = 1 THEN {r \in recs : r.off <= s} ELSE {}]
    /\ told = [l \in Leaves |-> [p \in Parts |-> -1]]

---------------------------------------------------------------------------
\* Records are written.

\* A leaf writes and has the record in its rows. Its position follows only if nothing lies between. No
\* leaf takes a write before it is open.
Write(p, g) ==
    LET l == OwnerOf(g) r == [part |-> p, off |-> head[p], key |-> g]
    IN  /\ head[p] < MaxOff
        /\ unread = {}
        /\ head' = [head EXCEPT ![p] = @ + 1]
        /\ recs' = recs \cup {r}
        /\ rows' = [rows EXCEPT ![l] = @ \cup {r}]
        /\ reads' = [reads EXCEPT ![l][p] = IF @ = head[p] - 1 THEN head[p] ELSE @]
        /\ UNCHANGED <<owner, unread, told>>

\* Another author writes: a second activation of the leaf, while two exist, or another shard's range
\* delete. The leaf does not know.
OtherAuthorWrites(p, g) ==
    /\ head[p] < MaxOff
    /\ head' = [head EXCEPT ![p] = @ + 1]
    /\ recs' = recs \cup {[part |-> p, off |-> head[p], key |-> g]}
    /\ UNCHANGED <<owner, unread, reads, told, rows>>

---------------------------------------------------------------------------
\* The leaves read.

\* The next record of a part. A leaf keeps what is in its range.
Kept(l, p, o) == {r \in recs : r.part = p /\ r.off = o /\ OwnerOf(r.key) = l}
ReadOn(l, p) ==
    /\ l \in {1, owner}
    /\ Position(l, p) = reads[l][p]
    /\ reads[l][p] + 1 < head[p]
    /\ reads' = [reads EXCEPT ![l][p] = @ + 1]
    /\ rows' = [rows EXCEPT ![l] = @ \cup Kept(l, p, reads[l][p] + 1)]
    /\ UNCHANGED <<log, owner, unread, told>>

\* The opening has read a part to its end. After the last one the leaf is open.
PartIsRead(p) ==
    /\ p \in unread
    /\ reads[1][p] = head[p] - 1
    /\ unread' = unread \ {p}
    /\ UNCHANGED <<log, owner, reads, told, rows>>

\* A new half sets a position it was told, once its rows are there.
SetPosition(l, p) ==
    /\ l \in 2..owner
    /\ told[l][p] > reads[l][p]
    /\ reads' = [reads EXCEPT ![l][p] = told[l][p]]
    /\ UNCHANGED <<log, owner, unread, told, rows>>

---------------------------------------------------------------------------
\* The leaf that owns the high key divides. A new half can do so before it has set its own positions. The
\* leaf takes the value it names for itself as well.
MayDivide == owner > 1 \/ unread = {}
Divide ==
    /\ owner < 3
    /\ MayDivide
    /\ owner' = owner + 1
    /\ told' = [told EXCEPT ![owner + 1] = [p \in Parts |-> Tells(owner, p)]]
    /\ reads' = [reads EXCEPT ![owner] = [p \in Parts |-> Max(@[p], Tells(owner, p))]]
    /\ rows' = [rows EXCEPT ![owner + 1] = {r \in rows[owner] : r.key = "high"}]
    /\ UNCHANGED <<log, unread>>

Stutter == UNCHANGED vars

Reads == \E l \in Leaves, p \in Parts : ReadOn(l, p) \/ SetPosition(l, p)

Next ==
    \/ \E p \in Parts, g \in Groups : Write(p, g)
    \/ \E p \in Parts, g \in Groups : OtherAuthorWrites(p, g)
    \/ \E l \in Leaves, p \in Parts : ReadOn(l, p)
    \/ \E p \in Parts : PartIsRead(p)
    \/ \E l \in Leaves, p \in Parts : SetPosition(l, p)
    \/ Divide
    \/ Stutter

Spec == Init /\ [][Next]_vars /\ WF_vars(Reads)
====
