---- MODULE WalDivisionPosition ----
EXTENDS Integers, FiniteSets

\* From where in the log a new leaf reads, when leaves divide faster than they read (#7042, #5752).
\*
\* A leaf that divides hands its new half the rows it holds and tells it where to start in the log. Below
\* that, the half needs nothing: the rows have it all. So the position must not lie above what the
\* dividing leaf has read. The half is told at its birth, and sets the position after the rows have
\* moved, one part of the log at a time. After the first part it can store a snapshot, and a leaf over its
\* byte limit divides then. For the other parts it has no position yet.
\*
\* v10.6.0 took that for "nothing is known" and told the next leaf to start at the end of the log. The
\* records that the first leaf had not read were then read by nobody.
\*
\* The rule. A leaf that has read nothing counts the position that it was told at its birth.
\*
\* One part of the log, and three leaves, each the new half of the one before. Only the keys that move each
\* time are looked at. See DivisionPositionRefinement.md.
CONSTANT MaxOff

Leaves == 1..3
Offs == 0..(MaxOff - 1)
Pos == -1..(MaxOff - 1)      \* -1: nothing

VARIABLES
    head,     \* the offset the log assigns next
    recs,     \* the acknowledged records of the keys that move
    owner,    \* the leaf that owns these keys now
    reads,    \* how far each leaf has read, or -1
    told,     \* the position each leaf was told at its birth
    rows      \* the records that each leaf's rows hold

vars == <<head, recs, owner, reads, told, rows>>

Max(x, y) == IF x > y THEN x ELSE y
Min(x, y) == IF x < y THEN x ELSE y

\* What a leaf knows to be in its rows, and what it tells its new half. A leaf that knows nothing at all
\* names the end of the log: from the start would hold the whole log back (#3094).
Known(l) == IF reads[l] >= 0 THEN reads[l] ELSE told[l]
Tells(l) == IF Known(l) < 0 THEN head - 1 ELSE Min(head - 1, Known(l))
Position(l) == Max(reads[l], told[l])

TypeOK ==
    /\ head \in 0..MaxOff
    /\ recs \subseteq Offs
    /\ owner \in Leaves
    /\ reads \in [Leaves -> Pos]
    /\ told \in [Leaves -> Pos]
    /\ rows \in [Leaves -> SUBSET Offs]

\* The owner holds every record, or has still to read it.
NoRecordIsSkipped == \A o \in recs : o \in rows[owner] \/ o > Position(owner)
\* No leaf is told more than the leaf before it knew.
ToldNoMoreThanWasRead == \A l \in 2..owner : told[l] <= Position(l - 1)
\* A leaf that reads on holds everything in the end.
EveryRecordArrives == <>[](recs \subseteq rows[owner])

\* The log has two records, and the first leaf has read one or both.
FirstHead == 2
FirstLeafHasRead == {0, 1}
Init ==
    /\ head = FirstHead
    /\ recs = 0..(FirstHead - 1)
    /\ owner = 1
    /\ \E r \in FirstLeafHasRead :
           /\ reads = [l \in Leaves |-> IF l = 1 THEN r ELSE -1]
           /\ rows = [l \in Leaves |-> IF l = 1 THEN 0..r ELSE {}]
    /\ told = [l \in Leaves |-> -1]

---------------------------------------------------------------------------
\* The owner writes and has the record in its rows. Its position follows only if nothing lies between.
Write ==
    /\ head < MaxOff
    /\ head' = head + 1
    /\ recs' = recs \cup {head}
    /\ rows' = [rows EXCEPT ![owner] = @ \cup {head}]
    /\ reads' = [reads EXCEPT ![owner] = IF @ = head - 1 THEN head ELSE @]
    /\ UNCHANGED <<owner, told>>

\* Another activation of the leaf writes, while two exist. The owner does not know.
OtherActivationWrites ==
    /\ head < MaxOff
    /\ head' = head + 1
    /\ recs' = recs \cup {head}
    /\ UNCHANGED <<owner, reads, told, rows>>

\* A record of other keys.
OtherKeyIsWritten ==
    /\ head < MaxOff
    /\ head' = head + 1
    /\ reads' = [reads EXCEPT ![owner] = IF @ = head - 1 THEN head ELSE @]
    /\ UNCHANGED <<recs, owner, told, rows>>

ReadOn ==
    /\ reads[owner] + 1 < head
    /\ reads' = [reads EXCEPT ![owner] = @ + 1]
    /\ rows' = [rows EXCEPT ![owner] = @ \cup ({reads[owner] + 1} \cap recs)]
    /\ UNCHANGED <<head, recs, owner, told>>

\* The new leaf sets the position it was told, once its rows are there.
SetPosition ==
    /\ told[owner] > reads[owner]
    /\ reads' = [reads EXCEPT ![owner] = told[owner]]
    /\ UNCHANGED <<head, recs, owner, told, rows>>

\* The owner divides, also before it has set its own position.
Divide ==
    /\ owner < 3
    /\ owner' = owner + 1
    /\ told' = [told EXCEPT ![owner + 1] = Tells(owner)]
    /\ rows' = [rows EXCEPT ![owner + 1] = rows[owner]]
    /\ UNCHANGED <<head, recs, reads>>

Stutter == UNCHANGED vars

Next ==
    \/ Write
    \/ OtherActivationWrites
    \/ OtherKeyIsWritten
    \/ ReadOn
    \/ SetPosition
    \/ Divide
    \/ Stutter

Spec == Init /\ [][Next]_vars /\ WF_vars(ReadOn)
====
