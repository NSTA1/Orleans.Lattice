---- MODULE SecondDivision ----
EXTENDS Naturals, FiniteSets

\* A leaf that divides twice and opens from a snapshot older than both (#7040).
\*
\* A division moves the rows above its split key to a new leaf. No snapshot follows it. If the
\* leaf then loses its activation during its next division, it opens from a snapshot that still
\* holds what the first one moved away. Those rows are old by now: their new owner may have
\* changed or deleted them. The resumed division sent them on to its new leaf, which stored them
\* without a check. A scan and a copy of the tree returned them, and deleted keys were back.
\*
\* The rules. A division moves only rows of the range the leaf had when it began. A leaf drops the
\* rows above its range soon after it has opened, and before it takes over an empty neighbour. An
\* unfinished bulk append leaves such rows on purpose until it hands them over: then they stay.
\*
\* One leaf, three keys, up to two divisions. A key is written once more, or deleted, by its
\* owner. See SecondDivisionRefinement.md.
CONSTANTS MaxCrashes

Keys == 1..3
Leaf == "leaf"
News == {"first", "second"}   \* the new leaves of its divisions
Bulk == "bulk"                \* the new leaf of a bulk append
Leaves == {Leaf, Bulk} \cup News

VARIABLES
    own,      \* the leaf whose range holds a key
    rows,     \* each leaf's rows: 0 none, 1 the first version of the key, 2 the second
    ver,      \* the newest version of a key
    gone,     \* the keys whose second version is a delete
    snap,     \* the rows in the leaf's stored snapshot
    made,     \* the divisions begun so far
    split,    \* the split key of the division under way, or 0
    moved,    \* that division has moved its rows, in this activation
    owed,     \* a bulk append has not handed over its row yet
    crashes

vars == <<own, rows, ver, gone, snap, made, split, moved, owed, crashes>>

NoRows == [k \in Keys |-> 0]
Mine == {k \in Keys : own[k] = Leaf}
New == IF made = 1 THEN "first" ELSE "second"
Live(k, v) == v # 0 /\ ~(v = 2 /\ k \in gone)
Max(x, y) == IF x > y THEN x ELSE y

TypeOK ==
    /\ own \in [Keys -> Leaves]
    /\ rows \in [Leaves -> [Keys -> 0..2]]
    /\ ver \in [Keys -> 1..2]
    /\ gone \subseteq {k \in Keys : ver[k] = 2}
    /\ snap \in [Keys -> 0..2]
    /\ made \in 0..2
    /\ split \in {0, 2, 3}
    /\ moved \in BOOLEAN
    /\ (moved => split # 0)
    /\ owed \in BOOLEAN
    /\ crashes \in 0..MaxCrashes

\* The row a leaf holds for a key of its own range is the newest one.
OwnRowsAreCurrent == \A l \in Leaves, k \in Keys : own[k] = l /\ rows[l][k] # 0 => rows[l][k] = ver[k]

\* No new leaf holds a row of a key that it neither owns nor is about to.
NewLeavesHoldOnlyTheirs ==
    \A l \in Leaves \ {Leaf}, k \in Keys :
        rows[l][k] # 0 => own[k] = l \/ (l = New /\ split # 0 /\ k >= split /\ own[k] = Leaf)

\* Some leaf holds the newest row of every key that is not deleted.
NoRowIsLost == \A k \in Keys : k \notin gone => \E l \in Leaves : rows[l][k] = ver[k]

\* A row above the leaf's range does not stay: until it is gone, a scan of the leaf shows it.
Above == {k \in Keys \ Mine : rows[Leaf][k] # 0}
RowsAboveTheRangeGo == Above # {} ~> Above = {}

Init ==
    /\ owed \in BOOLEAN
    /\ own = [k \in Keys |-> IF k = 3 /\ owed THEN Bulk ELSE Leaf]
    /\ rows = [l \in Leaves |-> IF l = Leaf THEN [k \in Keys |-> 1] ELSE NoRows]
    /\ ver = [k \in Keys |-> 1]
    /\ gone = {}
    /\ snap = [k \in Keys |-> 1]
    /\ made = 0
    /\ split = 0
    /\ moved = FALSE
    /\ crashes = 0

---------------------------------------------------------------------------
\* The owner stores the second version of a key, a value or a delete. A key that is being moved
\* waits, and so does one whose first row is not there yet.
Write(k, del) ==
    /\ ver[k] = 1
    /\ rows[own[k]][k] = 1
    /\ ver' = [ver EXCEPT ![k] = 2]
    /\ gone' = IF del THEN gone \cup {k} ELSE gone
    /\ rows' = [rows EXCEPT ![own[k]][k] = 2]
    /\ UNCHANGED <<own, snap, made, split, moved, owed, crashes>>

\* A snapshot is stored now and then, and never while rows are on the move.
Snapshot ==
    /\ ~moved
    /\ snap # rows[Leaf]
    /\ snap' = rows[Leaf]
    /\ UNCHANGED <<own, rows, ver, gone, made, split, moved, owed, crashes>>

---------------------------------------------------------------------------
\* The division. It is stored before anything moves.
Begin(s) ==
    /\ split = 0
    /\ made < 2
    /\ s \in Mine \ {1}
    /\ split' = s
    /\ made' = made + 1
    /\ UNCHANGED <<own, rows, ver, gone, snap, moved, owed, crashes>>

\* The rows go to the new leaf, which keeps the newer one, and are removed here. Only those of
\* the range the leaf had when it began.
Moving == {k \in Keys : k >= split /\ own[k] = Leaf}
Move ==
    /\ split # 0
    /\ ~moved
    /\ rows' = [rows EXCEPT
                  ![New] = [k \in Keys |-> IF k \in Moving THEN Max(rows[New][k], rows[Leaf][k]) ELSE rows[New][k]],
                  ![Leaf] = [k \in Keys |-> IF k \in Moving THEN 0 ELSE rows[Leaf][k]]]
    /\ moved' = TRUE
    /\ UNCHANGED <<own, ver, gone, snap, made, split, owed, crashes>>

Narrow ==
    /\ moved
    /\ own' = [k \in Keys |-> IF own[k] = Leaf /\ k >= split THEN New ELSE own[k]]
    /\ split' = 0
    /\ moved' = FALSE
    /\ UNCHANGED <<rows, ver, gone, snap, made, owed, crashes>>

---------------------------------------------------------------------------
\* The activation is lost, and the next one opens from the stored snapshot. The log gives it the
\* newest row of each key in its range. A row above the range comes from the snapshot, and is
\* removed at once only when the leaf knows of a division that has ended and none is open.
\* That also removes the row an unfinished bulk append still has to hand over, so no activation is
\* lost here at such a moment (#7048).
Opened(k) ==
    IF own[k] = Leaf THEN ver[k]
    ELSE IF split = 0 /\ made > 0 THEN 0
    ELSE snap[k]
Crash ==
    /\ crashes < MaxCrashes
    /\ ~(owed /\ split = 0 /\ made > 0)
    /\ crashes' = crashes + 1
    /\ rows' = [rows EXCEPT ![Leaf] = [k \in Keys |-> Opened(k)]]
    /\ moved' = FALSE
    /\ UNCHANGED <<own, ver, gone, snap, made, split, owed>>

\* The leaf drops the rows above its range, if no bulk append still has to hand one over.
Drop ==
    /\ Above # {}
    /\ ~owed
    /\ rows' = [rows EXCEPT ![Leaf] = [k \in Keys |-> IF k \in Above THEN 0 ELSE rows[Leaf][k]]]
    /\ UNCHANGED <<own, ver, gone, snap, made, split, moved, owed, crashes>>

\* The bulk append hands its row to its new leaf.
HandOver ==
    /\ owed
    /\ rows' = [rows EXCEPT ![Bulk][3] = rows[Leaf][3], ![Leaf][3] = 0]
    /\ owed' = FALSE
    /\ UNCHANGED <<own, ver, gone, snap, made, split, moved, crashes>>

\* The leaf takes over the range of its next leaf when that holds nothing but deleted keys. It
\* must have no old row there.
Neighbour == own[CHOOSE k \in Keys \ Mine : \A j \in Keys \ Mine : k <= j]
TakeOver ==
    /\ split = 0
    /\ ~owed
    /\ Mine # Keys
    /\ \A k \in Keys : own[k] = Neighbour => k \in gone
    /\ Above = {}
    /\ own' = [k \in Keys |-> IF own[k] = Neighbour THEN Leaf ELSE own[k]]
    /\ rows' = [rows EXCEPT ![Neighbour] = NoRows]
    /\ UNCHANGED <<ver, gone, snap, made, split, moved, owed, crashes>>

Stutter == UNCHANGED vars

Next ==
    \/ \E k \in Keys, del \in BOOLEAN : Write(k, del)
    \/ Snapshot
    \/ \E s \in {2, 3} : Begin(s)
    \/ Move
    \/ Narrow
    \/ Crash
    \/ Drop
    \/ HandOver
    \/ TakeOver
    \/ Stutter

\* A leaf that is up drops such rows, and a bulk append ends.
Spec == Init /\ [][Next]_vars /\ WF_vars(Drop) /\ WF_vars(HandOver)
====
