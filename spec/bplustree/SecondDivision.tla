---- MODULE SecondDivision ----
EXTENDS Naturals, FiniteSets, Sequences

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
\* A division chooses its split key, waits for the writes admitted before it, and only then stores what
\* it is about to do. It holds the leaf's gate all that time. In v10.6.0 a counter write divided the
\* leaf without the gate. It could choose the same key as a division under way and store it after
\* that one had ended. The second new leaf then had an empty range, and the parent sent every read of
\* the first one's keys to it. The parent and its entries are here for that.
\*
\* A leaf can also have two activations for a moment. The storage refuses a write of the leaf's state
\* by one that has not seen the last one.
\*
\* A leaf takes over the range of its next leaf when that is empty. It must not do so while it has a
\* division of its own that has not ended or that the parent does not know, nor while the next leaf owes
\* the parent a new leaf itself: with that leaf the note is gone, and nobody links the new one (#7100).
\*
\* One leaf, three keys, up to two divisions, and one of a new leaf. A key is written once more, or deleted, by its
\* owner. See SecondDivisionRefinement.md.
CONSTANTS MaxCrashes

Keys == 1..3
Leaf == "leaf"
Own == {"first", "second"}    \* the new leaves of its divisions
Third == "third"              \* the new leaf of one of those
News == Own \cup {Third}
Bulk == "bulk"                \* the new leaf of a bulk append
Leaves == {Leaf, Bulk} \cup News

VARIABLES
    own,      \* the leaf whose range holds a key
    rows,     \* each leaf's rows: 0 none, 1 the first version of the key, 2 the second
    ver,      \* the newest version of a key
    gone,     \* the keys whose second version is a delete
    snap,     \* the rows in the leaf's stored snapshot
    made,     \* the divisions begun so far
    chosen,   \* the split keys that calls have chosen and not stored yet, in the order of the calls
    old,      \* one that an activation had chosen which has been replaced and still runs, or 0
    split,    \* the split key of the division under way, or 0
    behind,   \* the leaf that was the next one when that division began, or "none"
    moved,    \* that division has moved its rows, in this activation
    owing,    \* the divisions that have ended and that the parent does not know: split key, new leaf, and
              \* the leaf that has to tell
    parent,   \* the parent's entries in their order: the first key of a leaf, and the leaf
    retired,  \* a leaf that has been taken over and still has its entry, or "none"
    owed,     \* a bulk append has not handed over its row yet
    crashes

tree == <<owing, parent, retired>>
vars == <<own, rows, ver, gone, snap, made, chosen, old, split, behind, moved, tree, owed, crashes>>

NoRows == [k \in Keys |-> 0]
Mine == {k \in Keys : own[k] = Leaf}
New == IF made = 1 THEN "first" ELSE "second"
Neighbour == own[CHOOSE k \in Keys \ Mine : \A j \in Keys \ Mine : k <= j]
NextLeaf == IF Mine = Keys THEN "none" ELSE Neighbour
Live(k, v) == v # 0 /\ ~(v = 2 /\ k \in gone)
Max(x, y) == IF x > y THEN x ELSE y

TypeOK ==
    /\ own \in [Keys -> Leaves]
    /\ rows \in [Leaves -> [Keys -> 0..2]]
    /\ ver \in [Keys -> 1..2]
    /\ gone \subseteq {k \in Keys : ver[k] = 2}
    /\ snap \in [Keys -> 0..2]
    /\ made \in 0..2
    /\ chosen \in UNION {[1..n -> {2, 3}] : n \in 0..2}
    /\ old \in {0, 2, 3}
    /\ split \in {0, 2, 3}
    /\ behind \in {"none", Bulk} \cup News
    /\ moved \in BOOLEAN
    /\ (moved => split # 0)
    /\ owing \subseteq [key : {2, 3}, leaf : News, by : {Leaf} \cup Own]
    /\ \A i \in DOMAIN parent : parent[i] \in [key : Keys, leaf : Leaves]
    /\ retired \in {"none", Bulk} \cup News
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

\* The parent sends a call for a key to the last entry that is not above it.
Route(k) == parent[CHOOSE i \in DOMAIN parent :
                /\ parent[i].key <= k
                /\ \A j \in DOMAIN parent : parent[j].key <= k => j <= i].leaf

\* A call for any key gets to the leaf that owns it. A leaf passes a call on to a new leaf the parent
\* does not know yet, and one that has been taken over sends the caller back to ask again.
OwedBy(l) == {e.leaf : e \in {f \in owing : f.by = l}}
ParentLeadsToTheOwner == \A k \in Keys :
    \/ Route(k) \in {own[k], retired}
    \/ own[k] \in OwedBy(Route(k))
    \/ \E l \in OwedBy(Route(k)) : own[k] \in OwedBy(l)

\* A division links its old next leaf back to the new one at its end. Until then that leaf stays.
OldNextLeafStays == behind # "none" => \E k \in Keys : own[k] = behind

\* No two leaves in use start at one key: one of them would have an empty range.
InUse == {i \in DOMAIN parent : parent[i].leaf # retired}
NoTwoLeavesStartAtOneKey ==
    /\ \A i, j \in InUse : parent[i].key = parent[j].key => i = j
    /\ \A e \in owing, i \in InUse : parent[i].key # e.key
    /\ \A e, f \in owing : e.key = f.key => e = f
    /\ split # 0 => (\A i \in InUse : parent[i].key # split) /\ (\A e \in owing : e.key # split)

Init ==
    /\ owed \in BOOLEAN
    /\ own = [k \in Keys |-> IF k = 3 /\ owed THEN Bulk ELSE Leaf]
    /\ rows = [l \in Leaves |-> IF l = Leaf THEN [k \in Keys |-> 1] ELSE NoRows]
    /\ ver = [k \in Keys |-> 1]
    /\ gone = {}
    /\ snap = [k \in Keys |-> 1]
    /\ made = 0
    /\ chosen = <<>>
    /\ old = 0
    /\ split = 0
    /\ behind = "none"
    /\ moved = FALSE
    /\ owing = {}
    /\ parent = <<[key |-> 1, leaf |-> Leaf]>> \o (IF owed THEN <<[key |-> 3, leaf |-> Bulk]>> ELSE <<>>)
    /\ retired = "none"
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
    /\ UNCHANGED <<own, snap, made, chosen, old, split, behind, moved, tree, owed, crashes>>

\* A snapshot is stored now and then, also while rows are on the move.
Snapshot ==
    /\ snap # rows[Leaf]
    /\ snap' = rows[Leaf]
    /\ UNCHANGED <<own, rows, ver, gone, made, chosen, old, split, behind, moved, tree, owed, crashes>>

---------------------------------------------------------------------------
\* A write of the leaf's state. An older activation cannot store anything after it, and gives up.
RefusesTheOldOne == old' = 0

\* A call finds the leaf too large, takes its gate and chooses a key of the leaf's range. It does not
\* begin while a division is under way or the parent does not know the last one: it helps with that.
GateIsFree == chosen = <<>>
Owes(l) == \E e \in owing : e.by = l
Choose(s) ==
    /\ split = 0
    /\ ~Owes(Leaf)
    /\ made + Len(chosen) < 2
    /\ GateIsFree
    /\ s \in Mine \ {1}
    /\ chosen' = Append(chosen, s)
    /\ UNCHANGED <<own, rows, ver, gone, snap, made, old, split, behind, moved, tree, owed, crashes>>

\* The writes admitted before it have ended, another call's division among them. The division is
\* stored before anything moves.
Begin ==
    /\ split = 0
    /\ chosen # <<>>
    /\ split' = Head(chosen)
    /\ behind' = NextLeaf
    /\ chosen' = Tail(chosen)
    /\ made' = made + 1
    /\ RefusesTheOldOne
    /\ UNCHANGED <<own, rows, ver, gone, snap, moved, tree, owed, crashes>>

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
    /\ UNCHANGED <<own, ver, gone, snap, made, chosen, old, split, behind, tree, owed, crashes>>

\* The leaf now ends at the split key, wherever it ended before, and has to tell the parent.
Narrow ==
    /\ moved
    /\ own' = [k \in Keys |-> IF k < split THEN Leaf ELSE IF own[k] = Leaf THEN New ELSE own[k]]
    /\ split' = 0
    /\ behind' = "none"
    /\ moved' = FALSE
    /\ owing' = owing \cup {[key |-> split, leaf |-> New, by |-> Leaf]}
    /\ RefusesTheOldOne
    /\ UNCHANGED <<rows, ver, gone, snap, made, chosen, parent, retired, owed, crashes>>

\* The parent takes the new leaf, behind every entry that is not above it, and the leaf notes that.
Link(e) ==
    /\ e \in owing
    /\ LET n == Cardinality({i \in DOMAIN parent : parent[i].key <= e.key})
       IN  parent' = SubSeq(parent, 1, n) \o <<[key |-> e.key, leaf |-> e.leaf]>> \o SubSeq(parent, n + 1, Len(parent))
    /\ owing' = owing \ {e}
    /\ IF e.by = Leaf THEN RefusesTheOldOne ELSE UNCHANGED old
    /\ UNCHANGED <<own, rows, ver, gone, snap, made, chosen, split, behind, moved, retired, owed, crashes>>

\* A new leaf that holds two keys divides as well, and has to tell the parent.
NewLeafDivides(l, s) ==
    /\ own[s] = l
    /\ \E k \in Keys : k < s /\ own[k] = l
    /\ retired # Third /\ \A k \in Keys : own[k] # Third
    /\ LET Goes == {k \in Keys : k >= s /\ own[k] = l}
       IN  /\ own' = [k \in Keys |-> IF k \in Goes THEN Third ELSE own[k]]
           /\ rows' = [rows EXCEPT ![Third] = [k \in Keys |-> IF k \in Goes THEN rows[l][k] ELSE 0],
                                  ![l] = [k \in Keys |-> IF k \in Goes THEN 0 ELSE rows[l][k]]]
    /\ owing' = owing \cup {[key |-> s, leaf |-> Third, by |-> l]}
    /\ UNCHANGED <<ver, gone, snap, made, chosen, old, split, behind, moved, parent, retired, owed, crashes>>

---------------------------------------------------------------------------
\* The activation is lost, and the next one opens from the stored snapshot. The log gives it the
\* newest row of each key in its range. A row above the range comes from the snapshot, and is
\* removed at once only when the leaf knows of a division that has ended, none is open, and the shard
\* root answers that no bulk append is unfinished. That one still has to hand such a row over (#7048).
Opened(k, open, keeps) ==
    IF own[k] = Leaf THEN ver[k]
    ELSE IF ~open /\ made > 0 /\ ~keeps THEN 0
    ELSE snap[k]
\* The one before may go on for a while with the split key it had chosen.
Crash(stays) ==
    /\ crashes < MaxCrashes
    /\ stays => chosen # <<>>
    /\ crashes' = crashes + 1
    /\ \E keeps \in {owed, TRUE} :      \* the root may not answer
           rows' = [rows EXCEPT ![Leaf] = [k \in Keys |-> Opened(k, split # 0, keeps)]]
    /\ moved' = FALSE
    /\ chosen' = <<>>
    /\ old' = IF stays THEN Head(chosen) ELSE old
    /\ UNCHANGED <<own, ver, gone, snap, made, split, behind, tree, owed>>

\* An activation that has been replaced stores its division, since nothing has been stored after the
\* state it has. The next write of the one that replaced it is refused, and the leaf opens again.
OldBegins ==
    /\ old # 0
    /\ split' = old
    /\ behind' = NextLeaf
    /\ made' = made + 1
    /\ old' = 0
    /\ chosen' = <<>>
    /\ moved' = FALSE
    /\ rows' = [rows EXCEPT ![Leaf] = [k \in Keys |-> Opened(k, TRUE, TRUE)]]
    /\ UNCHANGED <<own, ver, gone, snap, tree, owed, crashes>>

\* The leaf drops the rows above its range, if no bulk append still has to hand one over.
Drop ==
    /\ Above # {}
    /\ ~owed
    /\ rows' = [rows EXCEPT ![Leaf] = [k \in Keys |-> IF k \in Above THEN 0 ELSE rows[Leaf][k]]]
    /\ UNCHANGED <<own, ver, gone, snap, made, chosen, old, split, behind, moved, tree, owed, crashes>>

\* The bulk append hands its row to its new leaf.
HandOver ==
    /\ owed
    /\ rows' = [rows EXCEPT ![Bulk][3] = rows[Leaf][3], ![Leaf][3] = 0]
    /\ owed' = FALSE
    /\ UNCHANGED <<own, ver, gone, snap, made, chosen, old, split, behind, moved, tree, crashes>>

\* The leaf takes over the range of its next leaf when that holds nothing but deleted keys. It
\* must have no old row there. It waits for its gate and for its own division, and until the parent knows its own last division
\* (#7100) and has forgotten the leaf it took over before. What the other leaf had to tell is gone with it.
TakeOver ==
    /\ split = 0
    /\ GateIsFree
    /\ ~Owes(Leaf)
    /\ retired = "none"
    /\ ~owed
    /\ Mine # Keys
    /\ ~Owes(Neighbour)
    /\ \A k \in Keys : own[k] = Neighbour => k \in gone
    /\ Above = {}
    /\ own' = [k \in Keys |-> IF own[k] = Neighbour THEN Leaf ELSE own[k]]
    /\ rows' = [rows EXCEPT ![Neighbour] = NoRows]
    /\ retired' = Neighbour
    /\ owing' = {e \in owing : e.by # Neighbour}
    /\ RefusesTheOldOne
    /\ UNCHANGED <<ver, gone, snap, made, chosen, split, behind, moved, parent, owed, crashes>>

\* The parent removes the entry of the leaf that was taken over.
Forget ==
    /\ retired # "none"
    /\ parent' = SelectSeq(parent, LAMBDA e : e.leaf # retired)
    /\ retired' = "none"
    /\ UNCHANGED <<own, rows, ver, gone, snap, made, chosen, old, split, behind, moved, owing, owed, crashes>>

Stutter == UNCHANGED vars

Next ==
    \/ \E k \in Keys, del \in BOOLEAN : Write(k, del)
    \/ Snapshot
    \/ \E s \in {2, 3} : Choose(s)
    \/ Begin
    \/ OldBegins
    \/ Move
    \/ Narrow
    \/ \E e \in owing : Link(e)
    \/ \E l \in Own, s \in {2, 3} : NewLeafDivides(l, s)
    \/ \E stays \in BOOLEAN : Crash(stays)
    \/ Drop
    \/ HandOver
    \/ TakeOver
    \/ Forget
    \/ Stutter

\* A leaf that is up drops such rows, and a bulk append ends.
Spec == Init /\ [][Next]_vars /\ WF_vars(Drop) /\ WF_vars(HandOver)
====
