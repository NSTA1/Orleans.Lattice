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
\* on later. Until then the new half does not divide, and an append does not go past the leaf.
\*
\* Writes run beside the append, and every one that finds a graft stored completes it too. So two callers
\* can do that at once, each with its own view of where the graft is. A graft is therefore given up only
\* for what cannot change: a leaf that begins inside its range. A division that has not ended is no reason.
\* The other caller can still see it end, and attach. And whoever has completed a graft removes only that
\* one from the store, not the one of a later append.
\*
\* The append clears its new leaf if its graft was given up, once the entries are written. If nobody makes
\* the append again, its new leaf stays outside the tree and holds the log back (#7121). The shard root
\* clears it later, if no graft is stored and the leaf is not in the tree.
\*
\* The new leaf may not be able to open while its graft is stored. No call to the shard ends then (#7122).
\* A rebuild opens it, and what the append had brought can be gone. So the append is not finished with its
\* graft: made again, it writes its entries once more.
\*
\* A leaf that opens again gets rows back that it has handed over (#7090). It drops them before it is
\* first counted or scanned, but not while an append is unfinished: they can be the only ones then.
\*
\* Five keys. The leaf holds 1 and 2, the append brings 3 and 4, and a client writes 5. See
\* BulkAppendTailRefinement.md.
CONSTANTS
    MaxDivisions,   \* divisions, of any leaf
    MaxCrashes      \* times the append fails, or the shard root stops

Keys == 1..5
End == 6                          \* above every key
Old == "old"
Added == "added"                  \* the leaf the append makes
Halves == {"first", "second"}     \* the new leaves of divisions
Leaves == {Old, Added} \cup Halves
None == "none"
Counted == "counted"
Brought == {3, 4}
Append == "append"
Beside == "beside"                \* a write beside the append that found its graft stored
Callers == {Append, Beside}

VARIABLES
    start,    \* the first key of each leaf's range, or 0 while there is no such leaf
    end,      \* where it ends
    next,     \* the leaf behind it
    rows,     \* the keys each leaf holds
    parent,   \* the parent's entries: by the first key of a leaf, the leaf
    owing,    \* new halves the parent does not know: their report was lost, or is only recorded
    open,     \* each leaf's division that has begun and not ended: split key, new half, the leaf behind it then
    made,     \* divisions begun
    step,     \* the next step of the append, and of the write beside it
    tail,     \* the leaf each takes for the last one, or for the one that the graft goes behind
    sep,      \* the first key of its new leaf
    graft,    \* stored with the shard root: the leaf to attach behind, or none
    acked,    \* the acknowledged keys
    opened,   \* the leaf that has opened again and has not been counted since; one opening in all
    health,   \* whether the new leaf can open: "whole", "broken", or "rebuilt" and perhaps without its entries
    crashes

chain == <<start, end, next, rows>>
graftVars == <<step, tail, sep, graft>>
vars == <<chain, parent, owing, open, made, graftVars, acked, opened, health, crashes>>

Steps == {"idle", "walk", "read", "fill", "make", "store", "look", "narrow", "deliver", "move", "enter", "merge", "giveup", "done", "gone", "earlier"}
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
\* The rows a leaf holds above its range. The append hands them to its new leaf. A caller that has narrowed
\* the leaf has a copy of them until then.
Above(l) == {k \in rows[l] : k >= end[l]}
OnItsWay(k) == (graft # None \/ \E c \in Callers : step[c] = "deliver") /\ \E l \in InUse : k \in Above(l)

TypeOK ==
    /\ start \in [Leaves -> 0..5]
    /\ end \in [Leaves -> 1..End]
    /\ next \in [Leaves -> Leaves \cup {None}]
    /\ rows \in [Leaves -> SUBSET Keys]
    /\ parent \in [Keys -> Leaves \cup {None}]
    /\ owing \subseteq Halves
    /\ open \in [Leaves -> [key : Keys, half : Halves \cup {None}, behind : Leaves \cup {None}]]
    /\ made \in 0..MaxDivisions
    /\ step \in [Callers -> Steps]
    /\ tail \in [Callers -> Leaves]
    /\ sep \in Brought
    /\ graft \in Leaves \cup {None}
    /\ acked \subseteq Keys
    /\ opened \in Leaves \cup {None, Counted}
    /\ health \in {"whole", "broken", "rebuilt"}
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
NoRowTwice == (graft = None /\ \A c \in Callers : step[c] # "deliver") => \A l \in InChain \ {opened} : Above(l) = {}

AppendEnds == <>(step[Append] \in {"done", "gone"})
\* The new leaf ends up in the tree, or nothing is left of it, unless a stored graft still names it.
NothingIsLeftOver == <>[](graft # None \/ start[Added] = 0 \/ Added \in InChain)

Init ==
    /\ start = [l \in Leaves |-> IF l = Old THEN 1 ELSE 0]
    /\ end = [l \in Leaves |-> End]
    /\ next = [l \in Leaves |-> None]
    /\ rows = [l \in Leaves |-> IF l = Old THEN {1, 2} ELSE {}]
    /\ parent = [k \in Keys |-> IF k = 1 THEN Old ELSE None]
    /\ owing = {}
    /\ open = [l \in Leaves |-> NoDivision]
    /\ made = 0
    /\ step = [c \in Callers |-> IF c = Append THEN "idle" ELSE "earlier"]
    /\ tail = [c \in Callers |-> Old]
    /\ sep = 4
    /\ graft = None
    /\ acked = {1, 2}
    /\ opened = None
    /\ health = "whole"
    /\ crashes = 0

---------------------------------------------------------------------------
\* Beside the append.

\* A client writes a key above all others.
Write ==
    /\ 5 \notin acked
    /\ rows' = [rows EXCEPT ![Dest(Route(5), 5)] = @ \cup {5}]
    /\ acked' = acked \cup {5}
    /\ UNCHANGED <<opened, health, start, end, next, parent, owing, open, made, graftVars, crashes>>

\* A leaf divides at a key inside its range. It stores that it does, and its silo can stop then. A new
\* half waits until the division that made it has ended, and the new leaf of the append until it is attached.
Attached == Added \in InChain
MakerHasEnded(l) == \A m \in Leaves : open[m].half # l
CanOpen(l) == l = Added => health # "broken"
Cleared == IF health = "broken" THEN "rebuilt" ELSE health      \* a leaf that was cleared can open
MayDivide(l) == MakerHasEnded(l) /\ (l = Added => Attached)
BeginDivision(l, s) ==
    /\ open[l] = NoDivision
    /\ made < MaxDivisions
    /\ l \in InUse
    /\ MayDivide(l) /\ CanOpen(l)
    /\ s \in rows[l] /\ start[l] < s /\ s < end[l]
    /\ made' = made + 1
    /\ open' = [open EXCEPT ![l] = [key |-> s, half |-> IF made = 0 THEN "first" ELSE "second", behind |-> next[l]]]
    /\ UNCHANGED <<opened, health, chain, parent, owing, graftVars, acked, crashes>>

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
    /\ UNCHANGED <<opened, health, parent, made, graftVars, acked, crashes>>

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
    /\ UNCHANGED <<opened, health, parent, made, graftVars, acked, crashes>>
GoOn(l) == IF Born(l) THEN Ended(l) ELSE Birth(l)

\* The parent takes a new half.
Linked(h) == [parent EXCEPT ![start[h]] = h]
Link(h) ==
    /\ h \in owing
    /\ parent' = Linked(h)
    /\ owing' = owing \ {h}
    /\ UNCHANGED <<opened, health, chain, open, made, graftVars, acked, crashes>>

\* A leaf opens again, from rows stored before it handed some of them over. Any row that it does not
\* cover and another leaf holds can be among them.
Back(l) == {k \in Keys : k >= end[l] /\ \E m \in Leaves : k \in rows[m]}
OpenAgain(l) ==
    /\ opened = None
    /\ l \in InUse
    /\ Back(l) # {}
    /\ rows' = [rows EXCEPT ![l] = @ \cup Back(l)]
    /\ opened' = l
    /\ UNCHANGED <<health, start, end, next, parent, owing, open, made, graftVars, acked, crashes>>

\* It is counted or scanned for the first time since, and asks the shard root first.
FirstCount(l) ==
    /\ opened = l
    /\ graft = None
    /\ rows' = [rows EXCEPT ![l] = @ \ Above(l)]
    /\ opened' = Counted
    /\ UNCHANGED <<health, start, end, next, parent, owing, open, made, graftVars, acked, crashes>>

---------------------------------------------------------------------------
\* The append, and the write that completes its graft too.
At(c, x) == step[c] = x
Goes(c, x) == step' = [step EXCEPT ![c] = x]
Takes(c, l) == tail' = [tail EXCEPT ![c] = l]
\* The write is done with the graft and has no view of it any more.
LetsGo(c) == IF c = Beside THEN Takes(c, Old) ELSE UNCHANGED tail

\* The append begins, or is made again. A stored graft is completed first.
Begin ==
    /\ At(Append, "idle")
    /\ IF graft # None
       THEN Goes(Append, "look") /\ Takes(Append, graft)
       ELSE Goes(Append, "walk") /\ Takes(Append, LastByTheParent)
    /\ UNCHANGED <<opened, health, chain, parent, owing, open, made, sep, graft, acked, crashes>>

\* A write finds the graft stored and completes it too, beside the append or after it has failed.
Join ==
    /\ At(Beside, "idle")
    /\ graft # None
    /\ Goes(Beside, "look")
    /\ Takes(Beside, graft)
    /\ UNCHANGED <<opened, health, chain, parent, owing, open, made, sep, graft, acked, crashes>>

\* A slow write has completed the graft of an earlier append and comes to its end only now. The graft
\* that is stored by then is another one, and stays.
EndEarlier ==
    /\ At(Beside, "earlier")
    /\ Goes(Beside, "idle")
    /\ graft' = graft
    /\ UNCHANGED <<opened, health, chain, parent, owing, open, made, tail, sep, acked, crashes>>

\* The leaf the parent names last may have a next one. Its division is completed, the next one is linked,
\* and is looked at then.
Waits(l) == open[l] # NoDivision
Walk ==
    /\ At(Append, "walk")
    /\ LET t == tail[Append]
           n == next[t]
       IN  IF n # None /\ Waits(t)
           THEN GoOn(t) /\ UNCHANGED <<parent, step, tail>>
           ELSE /\ IF n = None THEN Goes(Append, "read") /\ UNCHANGED tail ELSE Takes(Append, n) /\ UNCHANGED step
                /\ IF n \in owing THEN parent' = Linked(n) /\ owing' = owing \ {n} ELSE UNCHANGED <<parent, owing>>
                /\ UNCHANGED <<chain, open>>
    /\ UNCHANGED <<opened, health, made, sep, graft, acked, crashes>>

\* It reads what the leaf holds. Entries below its last key are written like any others, and so are all
\* if the leaf begins above them. The leaf may have room for key 3 or not. A new leaf that an earlier
\* attempt has made keeps the range it has.
Layouts == IF start[Added] # 0 THEN {start[Added]} ELSE IF 3 \in rows[tail[Append]] THEN {4} ELSE Brought
ReadTail ==
    /\ At(Append, "read")
    /\ sep' \in Layouts
    /\ Goes(Append, IF sep' <= start[tail[Append]] \/ (start[Added] = 0 /\ 5 \in rows[tail[Append]]) THEN "merge"
                     ELSE IF sep' = 4 THEN "fill" ELSE "make")
    /\ UNCHANGED <<opened, health, chain, parent, owing, open, made, tail, graft, acked, crashes>>

\* The leaf takes key 3, or passes it on.
Fill ==
    /\ At(Append, "fill")
    /\ rows' = [rows EXCEPT ![Dest(tail[Append], 3)] = @ \cup {3}]
    /\ Goes(Append, "make")
    /\ UNCHANGED <<opened, health, start, end, next, parent, owing, open, made, tail, sep, graft, acked, crashes>>

\* The new leaf gets its range, once, and its rows, and stands outside the chain.
Make ==
    /\ At(Append, "make") /\ CanOpen(Added)
    /\ start' = [start EXCEPT ![Added] = IF @ = 0 THEN sep ELSE @]
    /\ rows' = [rows EXCEPT ![Added] = @ \cup {k \in Brought : k >= sep}]
    /\ Goes(Append, "store")
    /\ UNCHANGED <<opened, health, end, next, parent, owing, open, made, tail, sep, graft, acked, crashes>>

\* The shard root stores what it is about to do.
Store ==
    /\ At(Append, "store")
    /\ graft' = tail[Append]
    /\ Goes(Append, "look")
    /\ UNCHANGED <<opened, health, chain, parent, owing, open, made, tail, sep, acked, crashes>>

\* A caller looks at the leaf before it attaches. One that begins inside the new leaf's range means that a
\* client's write and a division have come in between: the graft is given up. That stays so, and a second
\* caller comes to the same.
Look(c) ==
    /\ At(c, "look")
    /\ IF start[tail[c]] >= sep
       THEN IF Added \in From(next[tail[c]])
            THEN Goes(c, "enter") /\ UNCHANGED <<tail, graft>>
            ELSE Goes(c, IF c = Append THEN "giveup" ELSE "idle") /\ LetsGo(c) /\ graft' = None
       ELSE /\ Goes(c, IF next[tail[c]] \in {None, Added} THEN "narrow" ELSE "move")
            /\ UNCHANGED <<tail, graft>>
    /\ UNCHANGED <<opened, health, chain, parent, owing, open, made, sep, acked, crashes>>

\* The leaf ends where the new one begins, and that one goes behind it, in one write. The leaf decides
\* while it holds its gate, and refuses if it has another next leaf or is about to get one.
Refuses(l) == next[l] \notin {None, Added} \/ open[l] # NoDivision
Narrow(c) ==
    /\ At(c, "narrow")
    /\ IF Refuses(tail[c])
       THEN Goes(c, "move") /\ UNCHANGED <<end, next>>
       ELSE /\ end' = [end EXCEPT ![tail[c]] = IF @ > sep THEN sep ELSE @]
            /\ next' = [next EXCEPT ![tail[c]] = Added]
            /\ Goes(c, "deliver")
    /\ UNCHANGED <<opened, health, start, rows, parent, owing, open, made, tail, sep, graft, acked, crashes>>

\* The rows the leaf holds above the new leaf's first key go to that leaf, or to the half of it that covers
\* them.
Stranded(l) == {k \in Above(l) : k >= sep}
Given(l) == [m \in Leaves |->
    IF m = l THEN rows[m] \ Stranded(l) ELSE rows[m] \cup {k \in Stranded(l) : Dest(Added, k) = m}]
Deliver(c) ==
    /\ At(c, "deliver") /\ CanOpen(Added)
    /\ rows' = Given(tail[c])
    /\ Goes(c, "enter")
    /\ UNCHANGED <<opened, health, start, end, next, parent, owing, open, made, tail, sep, graft, acked, crashes>>

\* The leaf has another next leaf. Its division is completed, and the graft is stored anew with that
\* one, unless the other caller has completed it. An attempt that attached the graft here may not have
\* handed over the rows: they go first.
Move(c) ==
    /\ At(c, "move")
    /\ IF Waits(tail[c])
       THEN GoOn(tail[c]) /\ UNCHANGED <<step, tail, graft>>
       ELSE /\ IF next[tail[c]] \in {None, Added} THEN UNCHANGED <<rows, tail, graft>>
               ELSE /\ rows' = Given(tail[c])
                    /\ CanOpen(Added) \/ Stranded(tail[c]) = {}
                    /\ Takes(c, next[tail[c]])
                    /\ graft' = IF graft = None THEN None ELSE next[tail[c]]
            /\ Goes(c, "look")
            /\ UNCHANGED <<start, end, next, owing, open>>
    /\ UNCHANGED <<opened, health, parent, made, sep, acked, crashes>>

\* The parent takes the new leaf. The append is acknowledged if it is the one that did it, unless the leaf
\* was rebuilt: then its entries are written once more first.
Enter(c) ==
    /\ At(c, "enter") /\ CanOpen(Added)
    /\ parent' = [parent EXCEPT ![start[Added]] = Added]
    /\ graft' = None
    /\ Goes(c, IF c = Beside THEN "idle" ELSE IF health = "rebuilt" THEN "merge" ELSE "done")
    /\ LetsGo(c)
    /\ acked' = IF c = Append /\ health = "whole" THEN acked \cup Brought ELSE acked
    /\ UNCHANGED <<opened, health, chain, owing, open, made, sep, crashes>>

\* Every entry is written like any other. The new leaf of a graft that was given up is cleared then.
Written == [l \in Leaves |-> rows[l] \cup {k \in Brought : Dest(Route(k), k) = l}]
Merge ==
    /\ step[Append] \in {"merge", "giveup"}
    /\ IF At(Append, "giveup")
       THEN /\ rows' = [Written EXCEPT ![Added] = {}]
            /\ start' = [start EXCEPT ![Added] = 0]
            /\ end' = [end EXCEPT ![Added] = End]
            /\ next' = [next EXCEPT ![Added] = None]
       ELSE rows' = Written /\ UNCHANGED <<start, end, next>>
    /\ acked' = acked \cup Brought
    /\ Goes(Append, "done")
    /\ health' = IF step[Append] = "giveup" THEN Cleared ELSE health
    /\ UNCHANGED <<opened, parent, owing, open, made, tail, sep, graft, crashes>>

\* A call of the append fails: a recorded link cannot be carried out, or a division does not end in time. What
\* is stored stays, and the write beside it goes on.
Fail ==
    /\ step[Append] \notin {"idle", "done", "gone"}
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ Goes(Append, "idle")
    /\ Takes(Append, Old)
    /\ UNCHANGED <<opened, health, chain, parent, owing, open, made, sep, graft, acked>>

\* The shard root stops, and both callers with it. Only what it has stored is left.
Crash ==
    /\ step[Append] \notin {"idle", "done", "gone"} \/ ~At(Beside, "idle")
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ step' = [c \in Callers |-> IF c = Append /\ step[c] \in {"done", "gone"} THEN step[c] ELSE "idle"]
    /\ tail' = [c \in Callers |-> Old]
    /\ UNCHANGED <<opened, health, chain, parent, owing, open, made, sep, graft, acked>>

\* The caller of an append that has failed does not make it again.
Abandon ==
    /\ At(Append, "idle")
    /\ crashes > 0 \/ health # "whole"
    /\ Goes(Append, "gone")
    /\ acked' = acked
    /\ UNCHANGED <<opened, health, chain, parent, owing, open, made, tail, sep, graft, crashes>>

\* The shard root clears a new leaf that is not in the tree. It does so in a turn of its own, so no append
\* runs, and only while no graft is stored. Nor may a call still be completing one that was given up: it goes
\* by the old layout, and a caller that comes back later makes the leaf anew, perhaps with another one.
AppendIsAway == step[Append] \in {"idle", "done", "gone"}
ClearLeftOver ==
    /\ AppendIsAway
    /\ At(Beside, "idle")
    /\ graft = None
    /\ start[Added] # 0
    /\ Added \notin InChain
    /\ start' = [start EXCEPT ![Added] = 0]
    /\ end' = [end EXCEPT ![Added] = End]
    /\ next' = [next EXCEPT ![Added] = None]
    /\ rows' = [rows EXCEPT ![Added] = {}]
    /\ health' = Cleared
    /\ UNCHANGED <<opened, parent, owing, open, made, graftVars, acked, crashes>>

\* The new leaf cannot open any more, once: its storage is damaged. Its rows are not gone by that.
NewLeafBreaks ==
    /\ health = "whole"
    /\ graft # None
    /\ health' = "broken"
    /\ rows' = rows
    /\ UNCHANGED <<opened, start, end, next, parent, owing, open, made, graftVars, acked, crashes>>

\* A call that needs the leaf fails then.
FailsAtTheNewLeaf(c) ==
    /\ ~CanOpen(Added)
    /\ step[c] \in {"make", "deliver", "move", "enter"}
    /\ Goes(c, "idle") /\ Takes(c, Old)
    /\ acked' = acked
    /\ UNCHANGED <<opened, health, chain, parent, owing, open, made, sep, graft, crashes>>

\* An operator has the shard rebuilt, which opens the leaf. What the append brought may be gone. What a
\* client has written is not: the leaf had it from another one, and its log still has it.
Rebuild ==
    /\ AppendIsAway
    /\ health = "broken"
    /\ graft # None
    /\ health' = "rebuilt"
    /\ rows' = [rows EXCEPT ![Added] = @ \ (Brought \ acked)]
    /\ UNCHANGED <<opened, start, end, next, parent, owing, open, made, graftVars, acked, crashes>>

Stutter == UNCHANGED vars

AppendGoesOn ==
    \/ Begin \/ Walk \/ ReadTail \/ Fill \/ Make \/ Store \/ Merge
    \/ Look(Append) \/ Narrow(Append) \/ Deliver(Append) \/ Move(Append) \/ Enter(Append)
    \/ FailsAtTheNewLeaf(Append)
BesideGoesOn ==
    \/ EndEarlier \/ Look(Beside) \/ Narrow(Beside) \/ Deliver(Beside) \/ Move(Beside) \/ Enter(Beside)
    \/ FailsAtTheNewLeaf(Beside)

Next ==
    \/ Write
    \/ \E l \in Leaves, s \in Keys : BeginDivision(l, s)
    \/ \E l \in Leaves : BearHalf(l)
    \/ \E l \in Leaves : EndDivision(l)
    \/ \E h \in Halves : Link(h)
    \/ \E l \in Leaves : OpenAgain(l)
    \/ \E l \in Leaves : FirstCount(l)
    \/ Begin
    \/ Join
    \/ EndEarlier
    \/ Walk
    \/ ReadTail
    \/ Fill
    \/ Make
    \/ Store
    \/ \E c \in Callers : Look(c)
    \/ \E c \in Callers : Narrow(c)
    \/ \E c \in Callers : Deliver(c)
    \/ \E c \in Callers : Move(c)
    \/ \E c \in Callers : Enter(c)
    \/ Merge
    \/ Fail
    \/ Crash
    \/ Abandon
    \/ ClearLeftOver
    \/ NewLeafBreaks
    \/ \E c \in Callers : FailsAtTheNewLeaf(c)
    \/ Rebuild
    \/ Stutter

\* An append that goes on ends, and so does the write beside it. The shard root clears what is left over,
\* and the operator rebuilds.
Spec == Init /\ [][Next]_vars /\ WF_vars(AppendGoesOn) /\ WF_vars(BesideGoesOn) /\ SF_vars(ClearLeftOver) /\ SF_vars(Rebuild)
====
