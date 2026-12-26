---- MODULE WalDivisionPosition ----
EXTENDS Integers, FiniteSets

\* From where in the log the two halves of a divided leaf read on (#7042, #7075, #5752).
\*
\* A leaf that divides hands its new half the upper rows and tells it where to start in each part of the
\* log. It raises its own position to the same value. Below that value neither needs anything: the rows
\* have it all. A record below it that the dividing leaf does not hold is skipped by both. Such records:
\*
\* 1. A leaf that opens reads one part of the log after the other, and a snapshot in between divides it.
\* 2. A new half is told its positions at its birth and sets them later. It can divide before that.
\* 3. A part of the log was empty when the leaf opened or was born, so it has no position there. Another
\*    author has written since.
\* 4. The leaf's own write is in the log, but its answer was lost. The leaf does not hold it.
\* 5. The leaf has read a range delete and has not applied it yet.
\*
\* The rule. The leaf asks the log for the last record of another author in its range. If it has read
\* that, and none of its own writes is without an answer, it holds everything, and names the end of the log.
\* Otherwise it names what it has read, or was told at its birth. If it knows neither, it reads that part
\* first and divides later. It does not divide while it holds a range delete back.
\*
\* Two parts of the log and three leaves, each the new half of the one before. "low" is a key that the
\* first leaf keeps, "high" one that moves each time. See DivisionPositionRefinement.md.
CONSTANTS MaxOff, MaxWrites

Leaves == 1..3
Another == 0                 \* another shard, or a second activation of a leaf
Parts == {"a", "b"}
Offs == 0..(MaxOff - 1)
Pos == -1..(MaxOff - 1)      \* -1: nothing
Groups == {"low", "high"}

VARIABLES
    head,     \* the offset each part of the log assigns next
    recs,     \* the records in the log: part, offset, key and author
    left,     \* how many records can still be written
    owner,    \* the leaf that owns the high key now
    unread,   \* the parts that the first leaf has still to read before it is open
    reads,    \* how far each leaf has read each part, or -1
    told,     \* the position each leaf was told at its birth
    rows,     \* the records that each leaf's rows hold
    held,     \* the range deletes each leaf has read and not applied yet
    unsure    \* the leaves with a write of their own that failed: it may be in the log, or get there later

log == <<head, recs, left>>
vars == <<log, owner, unread, reads, told, rows, held, unsure>>

Max(x, y) == IF x > y THEN x ELSE y
MaxOf(S) == CHOOSE x \in S : \A y \in S : y <= x
Record == [part : Parts, off : Offs, key : Groups, by : Leaves \cup {Another}]
OwnerOf(g) == IF g = "low" THEN 1 ELSE owner

\* How far a leaf knows its rows to be complete, and the last record of another author in its range. In an
\* empty part there is nothing to miss.
Known(l, p) == IF reads[l][p] >= 0 THEN reads[l][p] ELSE told[l][p]
LastOfOthers(l, p) == MaxOf({-1} \cup {r.off : r \in {x \in recs : x.part = p /\ OwnerOf(x.key) = l /\ x.by # l}})
HoldsAll(l, p) == head[p] = 0 \/ (l \notin unsure /\ LastOfOthers(l, p) <= Known(l, p))

\* What a leaf tells its new half and takes for itself, and whether it can name anything.
Tells(l, p) == IF HoldsAll(l, p) THEN head[p] - 1 ELSE Known(l, p)
CanTell(l, p) == HoldsAll(l, p) \/ Known(l, p) >= 0
Position(l, p) == Max(reads[l][p], told[l][p])

TypeOK ==
    /\ head \in [Parts -> 0..MaxOff]
    /\ recs \subseteq Record
    /\ left \in 0..MaxWrites
    /\ owner \in Leaves
    /\ unread \subseteq Parts
    /\ reads \in [Leaves -> [Parts -> Pos]]
    /\ told \in [Leaves -> [Parts -> Pos]]
    /\ rows \in [Leaves -> SUBSET Record]
    /\ held \in [Leaves -> SUBSET Record]
    /\ unsure \subseteq Leaves

\* The owner of a key holds each of its records, or has still to read or to apply it.
SkippedBy(l, g) == {r \in recs : r.key = g /\ r \notin rows[l] \cup held[l] /\ r.off <= Position(l, r.part)}
NewHalfSkipsNothing == SkippedBy(owner, "high") = {}
OldHalfSkipsNothing == SkippedBy(1, "low") = {}
\* Leaves that read on hold everything in the end.
EveryRecordArrives == <>[](\A r \in recs : r \in rows[OwnerOf(r.key)])
\* And nothing keeps a leaf from dividing for good.
MayDivide(l) == held[l] = {} /\ \A p \in Parts : CanTell(l, p)
ALeafCanDivideInTheEnd == <>[](owner < 3 => MayDivide(owner))

\* The first leaf opens from a snapshot. The log is empty, or each part has two records, one of each key,
\* and the snapshot holds the first of them or none.
Starts == {<<0, -1>>, <<2, -1>>, <<2, 0>>}
Init ==
    \E s \in Starts :
        /\ head = [p \in Parts |-> s[1]]
        /\ recs = {[part |-> p, off |-> o, key |-> IF o = 0 THEN "low" ELSE "high", by |-> Another] : p \in Parts, o \in 0..(s[1] - 1)}
        /\ left = MaxWrites
        /\ owner = 1
        /\ unread = Parts
        /\ reads = [l \in Leaves |-> [p \in Parts |-> IF l = 1 THEN s[2] ELSE -1]]
        /\ rows = [l \in Leaves |-> IF l = 1 THEN {r \in recs : r.off <= s[2]} ELSE {}]
        /\ told = [l \in Leaves |-> [p \in Parts |-> -1]]
        /\ held = [l \in Leaves |-> {}]
        /\ unsure = {}

---------------------------------------------------------------------------
\* Records are written.
Append(p, g, author) ==
    /\ left > 0
    /\ left' = left - 1
    /\ head' = [head EXCEPT ![p] = @ + 1]
    /\ recs' = recs \cup {[part |-> p, off |-> head[p], key |-> g, by |-> author]}

\* A leaf writes and has the record in its rows. Its position can follow if nothing lies between. No leaf
\* takes a write before it is open.
Write(p, g) ==
    LET l == OwnerOf(g) r == [part |-> p, off |-> head[p], key |-> g, by |-> l]
    IN  /\ unread = {}
        /\ Append(p, g, l)
        /\ rows' = [rows EXCEPT ![l] = @ \cup {r}]
        /\ \E follows \in {FALSE, reads[l][p] = head[p] - 1} :
               reads' = [reads EXCEPT ![l][p] = IF follows THEN head[p] ELSE @]
        /\ UNCHANGED <<owner, unread, told, held, unsure>>

\* The record is in the log, and the leaf hears only that something went wrong.
WriteLosesItsAnswer(p, g) ==
    /\ unread = {}
    /\ Append(p, g, OwnerOf(g))
    /\ unsure' = unsure \cup {OwnerOf(g)}
    /\ UNCHANGED <<owner, unread, reads, told, rows, held>>

\* The write failed, and its record is not in the log yet. If it gets there later, that is the step above.
WriteFails(g) ==
    /\ unread = {}
    /\ unsure' = unsure \cup {OwnerOf(g)}
    /\ UNCHANGED <<log, owner, unread, reads, told, rows, held>>

\* Another author writes: a second activation of the leaf, while two exist, or another shard's range
\* delete. The leaf does not know.
OtherAuthorWrites(p, g) ==
    /\ Append(p, g, Another)
    /\ UNCHANGED <<owner, unread, reads, told, rows, held, unsure>>

---------------------------------------------------------------------------
\* The leaves read.

\* The next record of a part. A leaf keeps what is in its range. It can hold a range delete back.
Kept(l, p, o) == {r \in recs : r.part = p /\ r.off = o /\ OwnerOf(r.key) = l}
ReadOn(l, p) ==
    /\ l \in {1, owner}
    /\ Position(l, p) = reads[l][p]
    /\ reads[l][p] + 1 < head[p]
    /\ reads' = [reads EXCEPT ![l][p] = @ + 1]
    /\ LET kept == Kept(l, p, reads[l][p] + 1)
       IN  \/ rows' = [rows EXCEPT ![l] = @ \cup kept] /\ UNCHANGED held
           \/ /\ \E r \in kept : r.by = Another
              /\ held' = [held EXCEPT ![l] = @ \cup kept]
              /\ UNCHANGED rows
    /\ UNCHANGED <<log, owner, unread, told, unsure>>

\* A leaf applies the range deletes it has held back.
ApplyHeld(l) ==
    /\ held[l] # {}
    /\ rows' = [rows EXCEPT ![l] = @ \cup held[l]]
    /\ held' = [held EXCEPT ![l] = {}]
    /\ UNCHANGED <<log, owner, unread, reads, told, unsure>>

\* The opening has read a part to its end. After the last one the leaf is open.
PartIsRead(p) ==
    /\ p \in unread
    /\ reads[1][p] = head[p] - 1
    /\ unread' = unread \ {p}
    /\ UNCHANGED <<log, owner, reads, told, rows, held, unsure>>

\* A new half sets a position it was told, once its rows are there.
SetPosition(l, p) ==
    /\ l \in 2..owner
    /\ told[l][p] > reads[l][p]
    /\ reads' = [reads EXCEPT ![l][p] = told[l][p]]
    /\ UNCHANGED <<log, owner, unread, told, rows, held, unsure>>

---------------------------------------------------------------------------
\* The leaf that owns the high key divides. It can do so while its opening still reads, and a new half before
\* it has set its own positions. The leaf takes the value it names for itself as well.
Divide ==
    /\ owner < 3
    /\ MayDivide(owner)
    /\ owner' = owner + 1
    /\ told' = [told EXCEPT ![owner + 1] = [p \in Parts |-> Tells(owner, p)]]
    /\ reads' = [reads EXCEPT ![owner] = [p \in Parts |-> Max(@[p], Tells(owner, p))]]
    /\ rows' = [rows EXCEPT ![owner + 1] = {r \in rows[owner] : r.key = "high"}]
    /\ UNCHANGED <<log, unread, held, unsure>>

Stutter == UNCHANGED vars

Reads == (\E l \in Leaves, p \in Parts : ReadOn(l, p) \/ SetPosition(l, p)) \/ (\E l \in Leaves : ApplyHeld(l))

Next ==
    \/ \E p \in Parts, g \in Groups : Write(p, g)
    \/ \E p \in Parts, g \in Groups : WriteLosesItsAnswer(p, g)
    \/ \E g \in Groups : WriteFails(g)
    \/ \E p \in Parts, g \in Groups : OtherAuthorWrites(p, g)
    \/ \E l \in Leaves, p \in Parts : ReadOn(l, p)
    \/ \E l \in Leaves : ApplyHeld(l)
    \/ \E p \in Parts : PartIsRead(p)
    \/ \E l \in Leaves, p \in Parts : SetPosition(l, p)
    \/ Divide
    \/ Stutter

Spec == Init /\ [][Next]_vars /\ WF_vars(Reads)
====
