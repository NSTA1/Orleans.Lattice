---- MODULE ResumedDivision ----
EXTENDS Naturals, FiniteSets

\* A leaf division that stops before its end and goes on later (#7084).
\*
\* A leaf stores that it divides. Its new half is born empty and goes behind it in the chain. The upper
\* rows move there one after the other, and then the leaf ends at the split key. Its silo can stop
\* anywhere in between, and the next activation goes on. Until the end the leaf covers its whole old
\* range: it takes writes for it, and asks the new half for a row that has moved.
\*
\* So a row that has not moved yet is missing on the new half. That does no harm while every call for it
\* comes through the old leaf. But if the new half divides by itself, its own half is linked, and the
\* parent sends calls there. A delete finds nothing there and logs nothing, and the row comes later: a
\* deleted key is back. A create-only write replaces a value that was acknowledged.
\*
\* The rule. A new half does not divide until the division that made it has ended.
\*
\* Compaction removes a delete that is old enough. A leaf that divides must not: the new half can hold an
\* older row of the key already, and the delete still has to go there (#7109).
\*
\* v10.6.0 has no such rule, and can leave a new half that has divided already (OldBuild = 1). Two more
\* rules keep every leaf and every row then: a new half gets its neighbours only at its birth, and a row
\* goes along the chain to the leaf that covers it. v10.6.0 can also have cut a leaf out of the chain
\* (OldBuild = 2). A row does not go past such a gap.
\*
\* See ResumedDivisionRefinement.md.
CONSTANTS
    MaxDivisions,
    MaxVersion,
    OldBuild        \* what v10.6.0 has left: 0 nothing, 1 a half that divides early, 2 also a gap

Keys == 1..4
End == 5                          \* above every key
Used == {2, 3}                    \* the keys that clients use
Halves == {"half1", "half2"}      \* the new leaves, in the order in which divisions begin
HalfOf(n) == IF n = 1 THEN "half1" ELSE "half2"
Leaves == {"leaf", "last"} \cup Halves
None == "none"

VARIABLES
    start,    \* the first key of each leaf's range, or 0 while there is no such leaf
    end,      \* where it ends
    next,     \* the leaf behind it
    rows,     \* the version each leaf holds of each key, or 0
    parent,   \* the parent's entries: by the first key of a leaf, the leaf
    owing,    \* new halves that the parent does not know
    open,     \* each leaf's division that has begun and not ended: split key, new half, the leaf behind it then
    made,     \* divisions begun
    ver,      \* the newest version written
    tombs,    \* the versions that are deletes
    truth,    \* what the clients were told last of each key: its version, or 0 if it is not there
    replaced, \* ghost: a create-only write has replaced an acknowledged value
    cuts      \* gaps that v10.6.0 has made

chain == <<start, end, next>>
clients == <<ver, tombs, truth, replaced>>
vars == <<chain, rows, parent, owing, open, made, clients, cuts>>

Max(x, y) == IF x > y THEN x ELSE y
NoDivision == [key |-> 1, half |-> None, behind |-> None]
InUse == {l \in Leaves : start[l] # 0}
Covers(l, k) == start[l] # 0 /\ start[l] <= k /\ k < end[l]

\* The leaf a call for key k ends at that begins at leaf l. A leaf passes on what lies above its range.
RECURSIVE Follow(_, _, _)
Follow(l, k, n) == IF n > 0 /\ k >= end[l] /\ next[l] # None THEN Follow(next[l], k, n - 1) ELSE l
Dest(l, k) == Follow(l, k, Cardinality(Leaves))
\* The parent sends a call to the last entry that is not above the key.
Entries == {k \in Keys : parent[k] # None}
Route(k) == parent[CHOOSE e \in Entries : e <= k /\ \A f \in Entries : f <= k => f <= e]

RECURSIVE Behind(_, _)
Behind(l, n) == IF l = None \/ n = 0 THEN {} ELSE {l} \cup Behind(next[l], n - 1)
InChain == Behind("leaf", Cardinality(Leaves))

\* The row that a call at leaf l finds: its own, or while it divides the one that has moved.
Born(l) == open[l] # NoDivision /\ start[open[l].half] # 0
RECURSIVE Look(_, _, _)
Look(l, k, n) ==
    IF n = 0 \/ ~Covers(l, k) THEN 0
    ELSE IF rows[l][k] # 0 THEN rows[l][k]
    ELSE IF Born(l) /\ k >= open[l].key THEN Look(Dest(open[l].half, k), k, n - 1)
    ELSE 0
Live(v) == IF v \in tombs THEN 0 ELSE v
At(l, k) == Live(Look(l, k, Cardinality(Leaves)))
Shown(k) == At(Dest(Route(k), k), k)

\* A row that has not moved yet, while the new half has divided. The parent can name the half of that
\* half, and does not lead to the row then. It takes a half that v10.6.0 has left.
Unmoved(l) == {k \in Keys : rows[l][k] # 0 /\ k >= open[l].key /\ k < end[l]}
HalfHasDivided(l) == \E h \in Halves : start[h] > open[l].key /\ start[h] < end[l]
OutOfSight(k) == \E l \in InUse : Born(l) /\ k \in Unmoved(l) /\ HalfHasDivided(l)

TypeOK ==
    /\ start \in [Leaves -> 0..4]
    /\ end \in [Leaves -> 1..End]
    /\ next \in [Leaves -> Leaves \cup {None}]
    /\ rows \in [Leaves -> [Keys -> 0..MaxVersion]]
    /\ parent \in [Keys -> Leaves \cup {None}]
    /\ owing \subseteq Halves
    /\ open \in [Leaves -> [key : Keys, half : Halves \cup {None}, behind : Leaves \cup {None}]]
    /\ made \in 0..MaxDivisions
    /\ ver \in 1..MaxVersion
    /\ tombs \subseteq 1..MaxVersion
    /\ truth \in [Keys -> 0..MaxVersion]
    /\ replaced \in BOOLEAN
    /\ cuts \in 0..1

\* A read by key finds every acknowledged value, in its newest version.
AcknowledgedIsFound == \A k \in Keys : truth[k] = 0 \/ OutOfSight(k) \/ Shown(k) = truth[k]
\* A key that was deleted, or was said not to be there, stays away.
NothingComesBack == \A k \in Keys : truth[k] = 0 => Shown(k) = 0
\* A create-only write replaces no acknowledged value.
NothingIsReplaced == ~replaced
\* A scan along the chain finds every acknowledged value.
ScanFindsEveryKey == \A k \in Keys : truth[k] = 0 \/ \E l \in InChain : Covers(l, k) /\ rows[l][k] = truth[k]

\* Each leaf ends where the next one begins, so no key belongs to two leaves and none to no leaf. A leaf
\* whose new half is born keeps its old end until the division has ended.
Ends(l) == IF Born(l) THEN open[l].key ELSE end[l]
ChainIsInOrder == \A l \in InChain :
    /\ start[l] < end[l]
    /\ IF next[l] = None THEN Ends(l) = End ELSE Ends(l) = start[next[l]]
\* No leaf the parent names, and no new half, is missing in the chain.
NoLeafDropsOut == {parent[k] : k \in Entries} \cup owing \subseteq InChain
\* No leaf holds a key below its range. No read and no later division would find such a row.
NoKeyBelowTheRange == \A l \in InUse, k \in Keys : rows[l][k] # 0 => k >= start[l]

EveryDivisionEnds == <>[](\A l \in Leaves : open[l] = NoDivision)

Init ==
    /\ start = [l \in Leaves |-> IF l = "leaf" THEN 1 ELSE IF l = "last" THEN 4 ELSE 0]
    /\ end = [l \in Leaves |-> IF l = "leaf" THEN 4 ELSE End]
    /\ next = [l \in Leaves |-> IF l = "leaf" THEN "last" ELSE None]
    /\ rows = [l \in Leaves |-> [k \in Keys |-> IF (l = "leaf" /\ k < 4) \/ (l = "last" /\ k = 4) THEN 1 ELSE 0]]
    /\ parent = [k \in Keys |-> IF k = 1 THEN "leaf" ELSE IF k = 4 THEN "last" ELSE None]
    /\ owing = {}
    /\ open = [l \in Leaves |-> NoDivision]
    /\ made = 0
    /\ ver = 1
    /\ tombs = {}
    /\ truth = [k \in Keys |-> 1]
    /\ replaced = FALSE
    /\ cuts = 0

---------------------------------------------------------------------------
\* The clients. A call that ends at a leaf which does not cover its key fails, and nothing is stored.

Write(k) ==
    LET l == Dest(Route(k), k)
    IN  /\ ver < MaxVersion
        /\ Covers(l, k)
        /\ ver' = ver + 1
        /\ rows' = [rows EXCEPT ![l][k] = ver + 1]
        /\ truth' = [truth EXCEPT ![k] = ver + 1]
        /\ UNCHANGED <<chain, parent, owing, open, made, tombs, replaced, cuts>>

\* A delete of a key that the leaf does not find stores nothing. Its caller is told that nothing is there.
Delete(k) ==
    LET l == Dest(Route(k), k)
    IN  /\ truth[k] # 0
        /\ Covers(l, k)
        /\ IF At(l, k) = 0
           THEN UNCHANGED <<ver, tombs, rows>>
           ELSE /\ ver < MaxVersion
                /\ ver' = ver + 1
                /\ tombs' = tombs \cup {ver + 1}
                /\ rows' = [rows EXCEPT ![l][k] = ver + 1]
        /\ truth' = [truth EXCEPT ![k] = 0]
        /\ UNCHANGED <<chain, parent, owing, open, made, replaced, cuts>>

\* A write that is made only if the key is not there.
Create(k) ==
    LET l == Dest(Route(k), k)
    IN  /\ ver < MaxVersion
        /\ Covers(l, k)
        /\ At(l, k) = 0
        /\ ver' = ver + 1
        /\ rows' = [rows EXCEPT ![l][k] = ver + 1]
        /\ replaced' = (replaced \/ truth[k] # 0)
        /\ truth' = [truth EXCEPT ![k] = ver + 1]
        /\ UNCHANGED <<chain, parent, owing, open, made, tombs, cuts>>

---------------------------------------------------------------------------
\* Compaction removes a delete, or a value that has expired. What a division still has to hand over stays.
Keeps(l, k) == open[l] # NoDivision /\ k >= open[l].key
Compact(l, k) ==
    /\ l \in InUse
    /\ rows[l][k] \in tombs
    /\ ~Keeps(l, k)
    /\ rows' = [rows EXCEPT ![l][k] = 0]
    /\ UNCHANGED <<chain, parent, owing, open, made, clients, cuts>>

---------------------------------------------------------------------------
\* The division.

\* A leaf stores that it divides, at a key inside its range. A new half waits until the division that
\* made it has ended.
MayDivide(l) == OldBuild > 0 \/ \A m \in Leaves : open[m].half # l
BeginDivision(l, s) ==
    /\ open[l] = NoDivision
    /\ made < MaxDivisions
    /\ l \in InUse
    /\ MayDivide(l)
    /\ rows[l][s] # 0 /\ start[l] < s /\ s < end[l]
    /\ made' = made + 1
    /\ open' = [open EXCEPT ![l] = [key |-> s, half |-> HalfOf(made + 1), behind |-> next[l]]]
    /\ UNCHANGED <<chain, rows, parent, owing, clients, cuts>>

\* The new half is born without rows, and goes behind the leaf.
BearHalf(l) ==
    /\ open[l] # NoDivision /\ ~Born(l)
    /\ LET d == open[l]
       IN  /\ start' = [start EXCEPT ![d.half] = d.key]
           /\ end' = [end EXCEPT ![d.half] = end[l]]
           /\ next' = [next EXCEPT ![d.half] = d.behind, ![l] = d.half]
    /\ UNCHANGED <<rows, parent, owing, open, made, clients, cuts>>

\* One row moves. The new half passes on what lies above its range, but only to a leaf that begins where it
\* ends itself. The leaf that takes the row keeps its own if that is newer.
RECURSIVE PassOn(_, _, _)
PassOn(l, k, n) ==
    IF n > 0 /\ k >= end[l] /\ next[l] # None /\ start[next[l]] = end[l] THEN PassOn(next[l], k, n - 1) ELSE l
Takes(h, k) == PassOn(h, k, Cardinality(Leaves))
MoveRow(l, k) ==
    /\ Born(l)
    /\ k \in Unmoved(l)
    /\ LET t == Takes(open[l].half, k)
       IN  rows' = [rows EXCEPT ![t][k] = Max(@, rows[l][k]), ![l][k] = 0]
    /\ UNCHANGED <<chain, parent, owing, open, made, clients, cuts>>

\* With no row left the leaf ends at the split key, in the same step. What is behind the new half stays
\* as it is. The report to the parent can come much later.
BehindTheHalf(d) == next[d.half]
EndDivision(l) ==
    /\ Born(l)
    /\ Unmoved(l) = {}
    /\ LET d == open[l]
       IN  /\ end' = [end EXCEPT ![l] = d.key]
           /\ next' = [next EXCEPT ![d.half] = BehindTheHalf(d)]
           /\ owing' = owing \cup {d.half}
    /\ open' = [open EXCEPT ![l] = NoDivision]
    /\ UNCHANGED <<start, rows, parent, made, clients, cuts>>

\* The parent takes a new half.
Link(h) ==
    /\ h \in owing
    /\ parent' = [parent EXCEPT ![start[h]] = h]
    /\ owing' = owing \ {h}
    /\ UNCHANGED <<chain, rows, open, made, clients, cuts>>

\* A silo of v10.6.0 went on with the division for a moment: it gave the new half once more the next leaf
\* that it was born with.
OldBuildCuts(l) ==
    /\ OldBuild = 2
    /\ cuts = 0
    /\ Born(l)
    /\ next' = [next EXCEPT ![open[l].half] = open[l].behind]
    /\ cuts' = cuts + 1
    /\ UNCHANGED <<start, end, rows, parent, owing, open, made, clients>>

Stutter == UNCHANGED vars

GoOn == \E l \in Leaves : BearHalf(l) \/ EndDivision(l) \/ \E k \in Keys : MoveRow(l, k)

Next ==
    \/ \E k \in Used : Write(k)
    \/ \E k \in Used : Delete(k)
    \/ \E k \in Used : Create(k)
    \/ \E l \in Leaves, k \in Used : Compact(l, k)
    \/ \E l \in Leaves, s \in Keys : BeginDivision(l, s)
    \/ \E l \in Leaves : BearHalf(l)
    \/ \E l \in Leaves, k \in Keys : MoveRow(l, k)
    \/ \E l \in Leaves : EndDivision(l)
    \/ \E h \in Halves : Link(h)
    \/ \E l \in Leaves : OldBuildCuts(l)
    \/ Stutter

Spec == Init /\ [][Next]_vars /\ WF_vars(GoOn)
====
