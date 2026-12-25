---- MODULE ResumedDivision ----
EXTENDS Naturals, FiniteSets

\* A leaf division that stops before its end and goes on later (#7084).
\*
\* A leaf divides in three steps. It stores that it does. Its new half is born with the upper rows and goes
\* behind it in the chain. Then the leaf ends at the split key. In between, the leaf still covers its whole
\* old range and takes writes for it. Its silo can stop there, and the next activation goes on.
\*
\* The new half is a leaf like any other by then, and can have divided. In v10.6.0 the end of the first
\* division gave it once more the next leaf it was born with, so that its own half dropped out of the
\* chain. Scans missed that half's keys, and a write could go back and forth at the gap for ever.
\*
\* The rules. The new half gets its neighbours only at its birth. The rows that came late go along the
\* chain to the leaf that covers them: the new half may end below them by now.
\*
\* Keys 1 to 5 and 6. The leaf holds 1 to 3, the leaf behind it holds 6, and clients write 4 and 5. See
\* ResumedDivisionRefinement.md.
CONSTANT MaxDivisions

Keys == 1..6
End == 7                                    \* above every key
Halves == {"half1", "half2", "half3"}       \* the new leaves, in the order in which divisions begin
HalfOf(n) == IF n = 1 THEN "half1" ELSE IF n = 2 THEN "half2" ELSE "half3"
Leaves == {"leaf", "last"} \cup Halves
None == "none"

VARIABLES
    start,    \* the first key of each leaf's range, or 0 while there is no such leaf
    end,      \* where it ends
    next,     \* the leaf behind it
    rows,     \* the keys each leaf holds
    parent,   \* the parent's entries: by the first key of a leaf, the leaf
    owing,    \* new halves that the parent does not know
    open,     \* each leaf's division that has begun and not ended: split key, new half, the leaf behind it then
    made,     \* divisions begun
    acked     \* the acknowledged keys

chain == <<start, end, next, rows>>
vars == <<chain, parent, owing, open, made, acked>>

NoDivision == [key |-> 1, half |-> None, behind |-> None]
InUse == {l \in Leaves : start[l] # 0}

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

Covers(l, k) == start[l] # 0 /\ start[l] <= k /\ k < end[l]
\* The new half is there, and the leaf still covers its keys as well: a read finds a moved row there.
Born(l) == open[l] # NoDivision /\ start[open[l].half] # 0
RECURSIVE Holds(_, _, _)
Holds(l, k, n) == n > 0 /\ Covers(l, k)
    /\ (k \in rows[l] \/ (Born(l) /\ k >= open[l].key /\ Holds(Dest(open[l].half, k), k, n - 1)))
Found(k) == Holds(Dest(Route(k), k), k, Cardinality(Leaves))

\* The rows of its range at or above the split key.
Upper(l) == {k \in rows[l] : k >= open[l].key /\ k < end[l]}
\* A row that came late to a leaf whose new half has divided before the leaf's own division ended. The
\* parent can name the half of that half, and does not lead to the row then.
HalfHasDivided(l) == \E h \in Halves : start[h] > open[l].key /\ start[h] < end[l]
Late(k) == \E l \in InUse : Born(l) /\ k \in Upper(l) /\ HalfHasDivided(l)

TypeOK ==
    /\ start \in [Leaves -> 0..6]
    /\ end \in [Leaves -> 1..End]
    /\ next \in [Leaves -> Leaves \cup {None}]
    /\ rows \in [Leaves -> SUBSET Keys]
    /\ parent \in [Keys -> Leaves \cup {None}]
    /\ owing \subseteq Halves
    /\ open \in [Leaves -> [key : Keys, half : Halves \cup {None}, behind : Leaves \cup {None}]]
    /\ made \in 0..MaxDivisions
    /\ acked \subseteq Keys

\* A read by key finds every acknowledged key. A late row is left out until the division has ended.
ReadFindsEveryKey == \A k \in acked : Late(k) \/ Found(k)
\* So does a scan along the chain.
ScanFindsEveryKey == \A k \in acked : \E l \in InChain : Covers(l, k) /\ k \in rows[l]

\* Each leaf ends where the next one begins, so no key belongs to two leaves and none to no leaf. A leaf
\* whose new half is born keeps its old end until the division has ended.
Ends(l) == IF Born(l) THEN open[l].key ELSE end[l]
ChainIsInOrder == \A l \in InChain :
    /\ start[l] < end[l]
    /\ IF next[l] = None THEN Ends(l) = End ELSE Ends(l) = start[next[l]]
\* No leaf the parent names, and no new half, is missing in the chain.
NoLeafDropsOut == {parent[k] : k \in Entries} \cup owing \subseteq InChain

\* A division that goes on ends, and then a read finds the late rows too.
EveryKeyIsFoundInTheEnd == <>[](\A k \in acked : Found(k))

Init ==
    /\ start = [l \in Leaves |-> IF l = "leaf" THEN 1 ELSE IF l = "last" THEN 6 ELSE 0]
    /\ end = [l \in Leaves |-> IF l = "leaf" THEN 6 ELSE End]
    /\ next = [l \in Leaves |-> IF l = "leaf" THEN "last" ELSE None]
    /\ rows = [l \in Leaves |-> IF l = "leaf" THEN {1, 2, 3} ELSE IF l = "last" THEN {6} ELSE {}]
    /\ parent = [k \in Keys |-> IF k = 1 THEN "leaf" ELSE IF k = 6 THEN "last" ELSE None]
    /\ owing = {}
    /\ open = [l \in Leaves |-> NoDivision]
    /\ made = 0
    /\ acked = {1, 2, 3, 6}

---------------------------------------------------------------------------
\* A client writes a new key. A leaf passes on what lies above its range.
Write(k) ==
    /\ k \notin acked
    /\ rows' = [rows EXCEPT ![Dest(Route(k), k)] = @ \cup {k}]
    /\ acked' = acked \cup {k}
    /\ UNCHANGED <<start, end, next, parent, owing, open, made>>

\* A leaf stores that it divides, at a key inside its range. Its silo can stop then, and at any time until
\* the division has ended.
BeginDivision(l, s) ==
    /\ open[l] = NoDivision
    /\ made < MaxDivisions
    /\ l \in InUse
    /\ s \in rows[l] /\ start[l] < s /\ s < end[l]
    /\ made' = made + 1
    /\ open' = [open EXCEPT ![l] = [key |-> s, half |-> HalfOf(made + 1), behind |-> next[l]]]
    /\ UNCHANGED <<chain, parent, owing, acked>>

\* The new half is born with the upper rows, and goes behind the leaf. The leaf keeps its end until the
\* division ends, so what is written there in between stays with it.
BearHalf(l) ==
    /\ open[l] # NoDivision /\ ~Born(l)
    /\ LET d == open[l]
       IN  /\ start' = [start EXCEPT ![d.half] = d.key]
           /\ end' = [end EXCEPT ![d.half] = end[l]]
           /\ next' = [next EXCEPT ![d.half] = d.behind, ![l] = d.half]
           /\ rows' = [rows EXCEPT ![d.half] = Upper(l), ![l] = @ \ Upper(l)]
    /\ UNCHANGED <<parent, owing, open, made, acked>>

\* It ends, perhaps in another activation than the one that began it, which gives the new half its birth
\* again. What is behind that half stays as it is. The report to the parent can come much later.
BehindTheHalf(d) == next[d.half]
Takes(d, k) == Dest(d.half, k)
EndDivision(l) ==
    /\ Born(l)
    /\ LET d == open[l]
       IN  /\ end' = [end EXCEPT ![l] = d.key]
           /\ next' = [next EXCEPT ![d.half] = BehindTheHalf(d)]
           /\ rows' = [m \in Leaves |-> IF m = l THEN rows[m] \ Upper(l) ELSE rows[m] \cup {k \in Upper(l) : Takes(d, k) = m}]
           /\ owing' = owing \cup {d.half}
    /\ open' = [open EXCEPT ![l] = NoDivision]
    /\ UNCHANGED <<start, parent, made, acked>>

\* The parent takes a new half.
Link(h) ==
    /\ h \in owing
    /\ parent' = [parent EXCEPT ![start[h]] = h]
    /\ owing' = owing \ {h}
    /\ UNCHANGED <<chain, open, made, acked>>

Stutter == UNCHANGED vars

GoOn == \E l \in Leaves : BearHalf(l) \/ EndDivision(l)

Next ==
    \/ \E k \in Keys : Write(k)
    \/ \E l \in Leaves, s \in Keys : BeginDivision(l, s)
    \/ \E l \in Leaves : BearHalf(l)
    \/ \E l \in Leaves : EndDivision(l)
    \/ \E h \in Halves : Link(h)
    \/ Stutter

Spec == Init /\ [][Next]_vars /\ WF_vars(GoOn)
====
