---- MODULE BulkAppendTail ----
EXTENDS Naturals, FiniteSets

\* A bulk append whose last leaf divides (#7076, #7090).
\*
\* A bulk append looks up the shard's last leaf, fills it, makes a new leaf for the rest and attaches
\* that one behind it. The last leaf can divide at any moment of this: a write beside the append can
\* take it over its limit, and so can the fill. In v10.6.0 the append did not notice. It stored keys in
\* the old half, where no read looks, and attached its leaf behind it, so that the new half dropped out
\* of the leaf chain.
\*
\* The rules. The append follows the chain to the real last leaf. Its fill passes on what the leaf no
\* longer covers. A leaf that has a next leaf refuses the new one and names that next leaf, also if
\* its division has begun and not ended. The shard root then stores the graft anew with the leaf that
\* was named, once its division has ended. If that leaf begins inside the append's own range, the graft
\* is given up, and the entries are written like any others.
\*
\* A division begins, bears its new half and links it, and ends (#7084). It can stop before the end and go
\* on later. Until then the new half does not divide, and an append does not go past the leaf. A division
\* that cannot end now does not hold the shard up: the graft is given up. But only while the new leaf is
\* not in the chain. If it is, an earlier attempt has attached it, the leaf may still owe it rows, and the
\* graft stays.
\*
\* A new leaf whose graft was given up is cleared once the entries are written.
\*
\* A leaf that opens again gets rows back that it has handed over (#7090). It drops them before it is
\* first counted or scanned, but not while an append is unfinished: they can be the only ones then.
\*
\* Five keys. The leaf holds 1 and 2, the append brings 3 and 4, and a client writes 5. See
\* BulkAppendTailRefinement.md.
CONSTANTS
    MaxDivisions,   \* divisions, of any leaf
    MaxCrashes      \* times the append breaks off and is made again

Keys == 1..5
End == 6                          \* above every key
Old == "old"
Added == "added"                  \* the leaf the append makes
Halves == {"first", "second"}     \* the new leaves of divisions
Leaves == {Old, Added} \cup Halves
None == "none"
Counted == "counted"
Brought == {3, 4}

VARIABLES
    start,    \* the first key of each leaf's range, or 0 while there is no such leaf
    end,      \* where it ends
    next,     \* the leaf behind it
    rows,     \* the keys each leaf holds
    parent,   \* the parent's entries: by the first key of a leaf, the leaf
    owing,    \* new halves the parent does not know: their report was lost, or is only recorded
    open,     \* each leaf's division that has begun and not ended: split key, new half, the leaf behind it then
    made,     \* divisions begun
    step,     \* the append's next step
    tail,     \* the leaf it takes for the last one
    sep,      \* the first key of its new leaf
    graft,    \* stored with the shard root: the leaf to attach behind, or none
    other,    \* another append is completing the graft
    acked,    \* the acknowledged keys
    opened,   \* the leaf that has opened again and has not been counted since; one opening in all
    crashes

chain == <<start, end, next, rows>>
append == <<step, tail, sep, graft, other>>
vars == <<chain, parent, owing, open, made, append, acked, opened, crashes>>

Steps == {"idle", "walk", "read", "fill", "make", "store", "look", "narrow", "deliver", "move", "enter", "merge", "giveup", "done"}
NoDivision == [key |-> 1, half |-> None, behind |-> None]
InUse == {l \in Leaves : start[l] # 0}

\* The leaf a call for key k ends at that begins at leaf l. A leaf passes on what lies above its range.
RECURSIVE Follow(_, _, _)
Follow(l, k, n) == IF n > 0 /\ k >= end[l] /\ next[l] # None THEN Follow(next[l], k, n - 1) ELSE l
Dest(l, k) == Follow(l, k, Cardinality(Leaves))
\* The parent sends a call to the last entry that is not above the key.
Entries == {k \in Keys : parent[k] # None}
Route(k) == parent[CHOOSE e \in Entries : e <= k /\ \A f \in Entries : f <= k => f <= e]
LastByTheParent == parent[CHOOSE e \in Entries : \A f \in Entries : f <= e]

RECURSIVE Behind(_, _)
Behind(l, n) == IF l = None \/ n = 0 THEN {} ELSE {l} \cup Behind(next[l], n - 1)
From(l) == Behind(l, Cardinality(Leaves))
InChain == From(Old)

Covers(l, k) == start[l] # 0 /\ start[l] <= k /\ k < end[l]
\* The new half is there, and the leaf still covers its keys as well: a read finds a moved row there.
Born(l) == open[l] # NoDivision /\ start[open[l].half] # 0
RECURSIVE Holds(_, _, _)
Holds(l, k, n) == n > 0 /\ Covers(l, k)
    /\ (k \in rows[l] \/ (Born(l) /\ k >= open[l].key /\ Holds(Dest(open[l].half, k), k, n - 1)))
Finds(l, k) == Holds(l, k, Cardinality(Leaves))
\* The rows a leaf holds above its range. The append hands them to its new leaf.
Above(l) == {k \in rows[l] : k >= end[l]}
OnItsWay(k) == graft # None /\ \E l \in InUse : k \in Above(l)

TypeOK ==
    /\ start \in [Leaves -> 0..5]
    /\ end \in [Leaves -> 1..End]
    /\ next \in [Leaves -> Leaves \cup {None}]
    /\ rows \in [Leaves -> SUBSET Keys]
    /\ parent \in [Keys -> Leaves \cup {None}]
    /\ owing \subseteq Halves
    /\ open \in [Leaves -> [key : Keys, half : Halves \cup {None}, behind : Leaves \cup {None}]]
    /\ made \in 0..MaxDivisions
    /\ step \in Steps
    /\ tail \in Leaves
    /\ sep \in Brought
    /\ graft \in Leaves \cup {None}
    /\ other \in BOOLEAN
    /\ acked \subseteq Keys
    /\ opened \in Leaves \cup {None, Counted}
    /\ crashes \in 0..MaxCrashes

\* The rows a division hands over: at the birth of the new half, and at the end those that came late.
Moved(l) == {k \in rows[l] : k >= open[l].key /\ k < end[l]}

\* A read of an acknowledged key finds it, and so does a scan along the chain. A row that the append
\* has still to hand to its new leaf is left out here.
ReadFindsEveryKey == \A k \in acked : OnItsWay(k) \/ Finds(Dest(Route(k), k), k)
ScanFindsEveryKey == \A k \in acked : OnItsWay(k) \/ \E l \in InChain : Covers(l, k) /\ k \in rows[l]

\* Each leaf ends where the next one begins, and the last one has no end. So no key belongs to two. A
\* leaf whose new half is born keeps its old end until the division has ended.
Ends(l) == IF Born(l) THEN open[l].key ELSE end[l]
ChainIsInOrder == \A l \in InChain :
    /\ start[l] < end[l]
    /\ IF next[l] = None THEN Ends(l) = End ELSE Ends(l) = start[next[l]]
\* No leaf the parent names, and no new half, is missing in the chain.
NoLeafDropsOut == {parent[k] : k \in Entries} \cup owing \subseteq InChain

\* A count and a scan find no key twice: a leaf holds no row above its range, unless an append is unfinished.
NoRowTwice == graft = None => \A l \in InChain \ {opened} : Above(l) = {}

AppendEnds == <>(step = "done")

Init ==
    /\ start = [l \in Leaves |-> IF l = Old THEN 1 ELSE 0]
    /\ end = [l \in Leaves |-> End]
    /\ next = [l \in Leaves |-> None]
    /\ rows = [l \in Leaves |-> IF l = Old THEN {1, 2} ELSE {}]
    /\ parent = [k \in Keys |-> IF k = 1 THEN Old ELSE None]
    /\ owing = {}
    /\ open = [l \in Leaves |-> NoDivision]
    /\ made = 0
    /\ step = "idle"
    /\ tail = Old
    /\ sep = 4
    /\ graft = None
    /\ other = FALSE
    /\ acked = {1, 2}
    /\ opened = None
    /\ crashes = 0

---------------------------------------------------------------------------
\* Beside the append.

\* A client writes a key above all others.
Write ==
    /\ 5 \notin acked
    /\ rows' = [rows EXCEPT ![Dest(Route(5), 5)] = @ \cup {5}]
    /\ acked' = acked \cup {5}
    /\ UNCHANGED <<opened, start, end, next, parent, owing, open, made, append, crashes>>

\* A leaf divides at a key inside its range. It stores that it does, and its silo can stop then. A new
\* half waits until the division that made it has ended, and the new leaf of the append until it is attached.
Attached == Added \in InChain
MakerHasEnded(l) == \A m \in Leaves : open[m].half # l
MayDivide(l) == MakerHasEnded(l) /\ (l = Added => Attached)
BeginDivision(l, s) ==
    /\ open[l] = NoDivision
    /\ made < MaxDivisions
    /\ l \in InUse
    /\ MayDivide(l)
    /\ s \in rows[l] /\ start[l] < s /\ s < end[l]
    /\ made' = made + 1
    /\ open' = [open EXCEPT ![l] = [key |-> s, half |-> IF made = 0 THEN "first" ELSE "second", behind |-> next[l]]]
    /\ UNCHANGED <<opened, chain, parent, owing, append, acked, crashes>>

\* The upper rows of its range go to the new half, which goes behind it. The leaf keeps its end until the
\* division ends, so what is written there in between stays with it.
Birth(l) ==
    LET d == open[l]
    IN  /\ start' = [start EXCEPT ![d.half] = d.key]
        /\ end' = [end EXCEPT ![d.half] = end[l]]
        /\ next' = [next EXCEPT ![d.half] = d.behind, ![l] = d.half]
        /\ rows' = [rows EXCEPT ![d.half] = Moved(l), ![l] = @ \ Moved(l)]
        /\ UNCHANGED <<owing, open>>
BearHalf(l) ==
    /\ open[l] # NoDivision /\ ~Born(l)
    /\ Birth(l)
    /\ UNCHANGED <<opened, parent, made, append, acked, crashes>>

\* It ends, perhaps in another activation than the one that began it. The rows that came late go to the
\* new half. The report can be lost.
Ended(l) ==
    LET d == open[l]
    IN  /\ end' = [end EXCEPT ![l] = d.key]
        /\ rows' = [rows EXCEPT ![d.half] = @ \cup Moved(l), ![l] = @ \ Moved(l)]
        /\ owing' = owing \cup {d.half}
        /\ open' = [open EXCEPT ![l] = NoDivision]
        /\ UNCHANGED <<start, next>>
EndDivision(l) ==
    /\ Born(l)
    /\ Ended(l)
    /\ UNCHANGED <<opened, parent, made, append, acked, crashes>>
GoOn(l) == IF Born(l) THEN Ended(l) ELSE Birth(l)

\* The parent takes a new half.
Linked(h) == [parent EXCEPT ![start[h]] = h]
Link(h) ==
    /\ h \in owing
    /\ parent' = Linked(h)
    /\ owing' = owing \ {h}
    /\ UNCHANGED <<opened, chain, open, made, append, acked, crashes>>

\* A leaf opens again, from rows stored before it handed some of them over. Any row that it does not
\* cover and another leaf holds can be among them.
Back(l) == {k \in Keys : k >= end[l] /\ \E m \in Leaves : k \in rows[m]}
OpenAgain(l) ==
    /\ opened = None
    /\ l \in InUse
    /\ Back(l) # {}
    /\ rows' = [rows EXCEPT ![l] = @ \cup Back(l)]
    /\ opened' = l
    /\ UNCHANGED <<start, end, next, parent, owing, open, made, append, acked, crashes>>

\* It is counted or scanned for the first time since, and asks the shard root first.
FirstCount(l) ==
    /\ opened = l
    /\ graft = None
    /\ rows' = [rows EXCEPT ![l] = @ \ Above(l)]
    /\ opened' = Counted
    /\ UNCHANGED <<start, end, next, parent, owing, open, made, append, acked, crashes>>

---------------------------------------------------------------------------
\* The append.

\* It begins, or is made again. A stored graft is completed first. Another append does that as well, and
\* then goes on with its own entries. The caller of this one has still to make it again.
Begin ==
    /\ step = "idle"
    /\ IF graft # None
       THEN step' = "look" /\ other' \in BOOLEAN /\ UNCHANGED tail
       ELSE step' = "walk" /\ tail' = LastByTheParent /\ UNCHANGED other
    /\ UNCHANGED <<opened, chain, parent, owing, open, made, sep, graft, acked, crashes>>

\* The leaf the parent names last may have a next one. Its division is completed, the next one is linked,
\* and is looked at then.
Waits(l) == open[l] # NoDivision
Walk ==
    /\ step = "walk"
    /\ LET n == next[tail]
       IN  IF n # None /\ Waits(tail)
           THEN GoOn(tail) /\ UNCHANGED <<parent, step, tail>>
           ELSE /\ IF n = None THEN step' = "read" /\ UNCHANGED tail ELSE tail' = n /\ UNCHANGED step
                /\ IF n \in owing THEN parent' = Linked(n) /\ owing' = owing \ {n} ELSE UNCHANGED <<parent, owing>>
                /\ UNCHANGED <<chain, open>>
    /\ UNCHANGED <<opened, made, sep, graft, other, acked, crashes>>

\* If a recorded link cannot be carried out, the append fails and has added nothing.
LinkRefused ==
    /\ step = "walk"
    /\ owing # {}
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ step' = "idle"
    /\ tail' = Old
    /\ other' = FALSE
    /\ UNCHANGED <<opened, chain, parent, owing, open, made, sep, graft, acked>>

\* It reads what the leaf holds. Entries below its last key are written like any others, and so are all
\* if the leaf begins above them. The leaf may have room for key 3 or not. A new leaf that an earlier
\* attempt has made keeps the range it has.
Layouts == IF start[Added] # 0 THEN {start[Added]} ELSE IF 3 \in rows[tail] THEN {4} ELSE Brought
ReadTail ==
    /\ step = "read"
    /\ sep' \in Layouts
    /\ step' = IF sep' <= start[tail] \/ (start[Added] = 0 /\ 5 \in rows[tail]) THEN "merge"
               ELSE IF sep' = 4 THEN "fill" ELSE "make"
    /\ UNCHANGED <<opened, chain, parent, owing, open, made, tail, graft, other, acked, crashes>>

\* The leaf takes key 3, or passes it on.
Fill ==
    /\ step = "fill"
    /\ rows' = [rows EXCEPT ![Dest(tail, 3)] = @ \cup {3}]
    /\ step' = "make"
    /\ UNCHANGED <<opened, start, end, next, parent, owing, open, made, tail, sep, graft, other, acked, crashes>>

\* The new leaf gets its range, once, and its rows, and stands outside the chain.
Make ==
    /\ step = "make"
    /\ start' = [start EXCEPT ![Added] = IF @ = 0 THEN sep ELSE @]
    /\ rows' = [rows EXCEPT ![Added] = @ \cup {k \in Brought : k >= sep}]
    /\ step' = "store"
    /\ UNCHANGED <<opened, end, next, parent, owing, open, made, tail, sep, graft, other, acked, crashes>>

\* The shard root stores what it is about to do.
Store ==
    /\ step = "store"
    /\ graft' = tail
    /\ step' = "look"
    /\ UNCHANGED <<opened, chain, parent, owing, open, made, tail, sep, other, acked, crashes>>

\* It looks at the leaf before it attaches. One that begins inside the new leaf's range means that a
\* client's write and a division have come in between: the graft is given up.
Look ==
    /\ step = "look"
    /\ IF start[graft] >= sep
       THEN IF Added \in From(next[graft])
            THEN step' = "enter" /\ UNCHANGED <<graft, other>>
            ELSE step' = (IF other THEN "idle" ELSE "giveup") /\ other' = FALSE /\ graft' = None
       ELSE /\ step' = IF next[graft] \in {None, Added} THEN "narrow" ELSE "move"
            /\ UNCHANGED <<graft, other>>
    /\ UNCHANGED <<opened, chain, parent, owing, open, made, tail, sep, acked, crashes>>

\* The leaf ends where the new one begins, and that one goes behind it, in one write. The leaf decides
\* while it holds its gate, and refuses if it has another next leaf or is about to get one.
Refuses(l) == next[l] \notin {None, Added} \/ open[l] # NoDivision
Narrow ==
    /\ step = "narrow"
    /\ IF Refuses(graft)
       THEN step' = "move" /\ UNCHANGED <<end, next>>
       ELSE /\ end' = [end EXCEPT ![graft] = IF @ > sep THEN sep ELSE @]
            /\ next' = [next EXCEPT ![graft] = Added]
            /\ step' = "deliver"
    /\ UNCHANGED <<opened, start, rows, parent, owing, open, made, tail, sep, graft, other, acked, crashes>>

\* The rows the leaf holds above the new leaf's first key go to that leaf, or to the half of it that covers
\* them.
Stranded(l) == {k \in Above(l) : k >= sep}
Given(l) == [m \in Leaves |->
    IF m = l THEN rows[m] \ Stranded(l) ELSE rows[m] \cup {k \in Stranded(l) : Dest(Added, k) = m}]
Deliver ==
    /\ step = "deliver"
    /\ rows' = Given(graft)
    /\ step' = "enter"
    /\ UNCHANGED <<opened, start, end, next, parent, owing, open, made, tail, sep, graft, other, acked, crashes>>

\* The leaf has another next leaf. Its division is completed, and the graft is stored anew with that
\* one. An attempt that attached the graft here may not have handed over the rows: they go first.
Move ==
    /\ step = "move"
    /\ IF Waits(graft)
       THEN GoOn(graft) /\ UNCHANGED <<step, graft>>
       ELSE /\ IF next[graft] \in {None, Added} THEN UNCHANGED <<rows, graft>>
               ELSE rows' = Given(graft) /\ graft' = next[graft]
            /\ step' = "look"
            /\ UNCHANGED <<start, end, next, owing, open>>
    /\ UNCHANGED <<opened, parent, made, tail, sep, other, acked, crashes>>

\* The division of the leaf cannot end now. The graft is given up, unless its leaf is in the chain already.
\* The code waits for a next leaf before it does; the model allows it earlier as well.
GiveUp ==
    /\ step = "move"
    /\ Waits(graft)
    /\ Added \notin From(next[graft])
    /\ step' = IF other THEN "idle" ELSE "giveup"
    /\ other' = FALSE
    /\ graft' = None
    /\ UNCHANGED <<opened, chain, parent, owing, open, made, tail, sep, acked, crashes>>

\* The parent takes the new leaf, and the append is acknowledged if it is the one that ran.
Enter ==
    /\ step = "enter"
    /\ parent' = [parent EXCEPT ![start[Added]] = Added]
    /\ IF other THEN step' = "idle" /\ UNCHANGED acked ELSE step' = "done" /\ acked' = acked \cup Brought
    /\ graft' = None
    /\ other' = FALSE
    /\ UNCHANGED <<opened, chain, owing, open, made, tail, sep, crashes>>

\* Every entry is written like any other. The new leaf of a graft that was given up is cleared then.
Written == [l \in Leaves |-> rows[l] \cup {k \in Brought : Dest(Route(k), k) = l}]
Merge ==
    /\ step \in {"merge", "giveup"}
    /\ IF step = "giveup"
       THEN /\ rows' = [Written EXCEPT ![Added] = {}]
            /\ start' = [start EXCEPT ![Added] = 0]
            /\ end' = [end EXCEPT ![Added] = End]
            /\ next' = [next EXCEPT ![Added] = None]
       ELSE rows' = Written /\ UNCHANGED <<start, end, next>>
    /\ acked' = acked \cup Brought
    /\ step' = "done"
    /\ UNCHANGED <<opened, parent, owing, open, made, tail, sep, graft, other, crashes>>

\* The shard root stops. Only what it has stored is left.
Crash ==
    /\ step \notin {"idle", "done"}
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ step' = "idle"
    /\ tail' = Old
    /\ other' = FALSE
    /\ UNCHANGED <<opened, chain, parent, owing, open, made, sep, graft, acked>>

Stutter == UNCHANGED vars

Append == Begin \/ Walk \/ ReadTail \/ Fill \/ Make \/ Store \/ Look \/ Narrow \/ Deliver \/ Move \/ GiveUp \/ Enter \/ Merge

Next ==
    \/ Write
    \/ \E l \in Leaves, s \in Keys : BeginDivision(l, s)
    \/ \E l \in Leaves : BearHalf(l)
    \/ \E l \in Leaves : EndDivision(l)
    \/ \E h \in Halves : Link(h)
    \/ \E l \in Leaves : OpenAgain(l)
    \/ \E l \in Leaves : FirstCount(l)
    \/ Begin
    \/ Walk
    \/ LinkRefused
    \/ ReadTail
    \/ Fill
    \/ Make
    \/ Store
    \/ Look
    \/ Narrow
    \/ Deliver
    \/ Move
    \/ GiveUp
    \/ Enter
    \/ Merge
    \/ Crash
    \/ Stutter

\* An append that goes on ends.
Spec == Init /\ [][Next]_vars /\ WF_vars(Append)
====
