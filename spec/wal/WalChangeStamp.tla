---- MODULE WalChangeStamp ----
EXTENDS Integers, FiniteSets, Sequences

\* The stamp that a batch's change gives the row, and who reads the order from it (#7131).
\*
\* Atomic batches change a key as a counter, set or map, write it as a plain value, or delete it. The order is that of their prepares, whichever is
\* confirmed first. But a change is added to the row when its batch ends, and the row then has one stamp for all that is in it. A leaf that
\* has prepared, made or read everything itself knows the place of each part. One that was given the row, by a division or by a snapshot, has only
\* that stamp: it takes the row for older than an open value or delete if the stamp is.
\*
\* So one rule gives the stamp, on the running leaf, on a new leaf and in an opening: just above the change's own prepare, the row, and the newest
\* delete or plain value known under it. Never the leaf's clock. That is above the prepares that came later, and the value would be lost.
\*
\* The rule needs room. Every end lifts the row by a step, and if the leaf's clock is ahead of the time, a stamp is the last one and a step. So a prepare
\* that stood one step above the last stamp would be reached by the ends of older changes. It takes the next tick of the time instead, and
\* all that is just above an older stamp stays below it. Room above a prepare does not help: a direct change takes its stamp just before the next one.
\*
\* When a value or delete ends, it takes the open changes that were prepared before it with it, also in an opening. The rule alone does not say that.
\*
\* THE CONDITION (StampTellsAll): when the key moves or a snapshot is stored, nothing in the row came after a value or delete that is still open.
\* The stamp cannot tell such a part from what came before. In production the open value or delete is lost then
\* (docs/lattice/atomic-writes.md, the rare exceptions).
\*
\* One key and one leaf at a time. A batch is confirmed as its end reaches the leaf. WalBatchDeletes has the time between, and WalWaitingValue what
\* a birth says of the changes that are over. See ChangeStampRefinement.md.
CONSTANTS
    MaxBatches,
    MaxDirect,  \* changes, writes and deletes without a batch
    Tick,       \* a tick of the time in steps: more than all calls together take
    MaxMoves,   \* how often the key moves to a new leaf
    MaxSaves,   \* how many snapshots are stored
    MaxOpens    \* how often the leaf stops and opens again

BatchKinds == {"change", "value", "removal"}
DirectKinds == {"add", "write", "delete"}
Adding == {"change", "add"}
MaxCalls == MaxBatches + MaxDirect

VARIABLES
    call,       \* each call in the order they began: its kind, its place (at), and when it ended (0: open, -1: aborted)
    turn,       \* how many calls have ended
    clock,      \* the last stamp given
    leaf,       \* the row, and the batches whose prepare the leaf has and which still count (held)
    stored,     \* the leaf as an opening finds it: at the last snapshot or at its birth
    log,        \* what was logged since
    moves, saves, opens

counts == <<moves, saves, opens>>
vars == <<call, turn, clock, leaf, stored, log, counts>>

\* A row: its stamp, the value or delete at the bottom (0: none), what was added to that, the newest delete or value known under it, and which of
\* these parts came with a row that was given, whose stamp was givenAt.
NoRow == [ts |-> 0, base |-> 0, adds |-> {}, under |-> 0, given |-> {}, givenAt |-> 0]
NoLeaf == [row |-> NoRow, held |-> {}]
Parts(r) == r.adds \cup ({r.base} \ {0})
Calls == 1..Len(call)
Max(x, y) == IF x > y THEN x ELSE y
NextTick(t) == ((t \div Tick) + 1) * Tick
Kind(i) == call[i].kind
At(i) == call[i].at
Open(i) == call[i].ended = 0
Over(i) == call[i].ended > 0

RowType(r) ==
    /\ r.ts \in Nat /\ r.base \in 0..Len(call) /\ r.adds \subseteq Calls /\ r.under \in Nat
    /\ r.given \subseteq Calls /\ r.givenAt \in Nat
    /\ r.base # 0 => Kind(r.base) \notin Adding
    /\ \A i \in r.adds : Kind(i) \in Adding
TypeOK ==
    /\ Len(call) <= MaxCalls
    /\ \A i \in Calls : Kind(i) \in BatchKinds \cup DirectKinds /\ At(i) \in 1..clock /\ call[i].ended \in -1..turn
    /\ turn \in 0..Len(call)
    /\ clock \in Nat
    /\ RowType(leaf.row) /\ RowType(stored.row)
    /\ \A i \in leaf.held : i \in Calls /\ Open(i)
    /\ stored.held \subseteq Calls
    /\ \A p \in 1..Len(log) : log[p].what \in {"prepare", "add", "replace"} /\ log[p].call \in Calls /\ log[p].open \subseteq Calls
    /\ moves \in 0..MaxMoves /\ saves \in 0..MaxSaves /\ opens \in 0..MaxOpens

---------------------------------------------------------------------------
\* What the key has to show.

Replacers == {i \in Calls : Over(i) /\ Kind(i) \notin Adding}
Newest == IF Replacers = {} THEN 0 ELSE CHOOSE i \in Replacers : \A j \in Replacers : At(j) <= At(i)

\* A change that was open when somebody else wrote or deleted the key comes after that.
AfterDirect(c) == \A r \in Replacers : Kind(r) \in DirectKinds => call[c].ended > call[r].ended
AfterBatches(c) == \A r \in Replacers : Kind(r) \in BatchKinds => At(c) > At(r)
Must == {c \in Calls : Over(c) /\ Kind(c) \in Adding /\ AfterDirect(c) /\ AfterBatches(c)}

\* A direct write or delete between a batch's value and the end of an older change: the documentation allows both orders.
May == {c \in Calls :
            /\ Over(c) /\ Kind(c) \in Adding /\ AfterDirect(c)
            /\ \A r \in Replacers : (Kind(r) \in BatchKinds /\ At(c) < At(r)) =>
                   \E d \in Replacers : Kind(d) \in DirectKinds /\ At(d) > At(r) /\ call[d].ended < call[c].ended}

Valued(b) == IF b # 0 /\ Kind(b) \in {"value", "write"} THEN {b} ELSE {}
Shown(r) == r.adds \cup Valued(r.base)

---------------------------------------------------------------------------
\* The rules of a leaf.

\* The one rule.
Stamp(r, b) == Max(At(b), Max(r.ts, r.under)) + 1
Added(r, b, t) == [r EXCEPT !.ts = t, !.adds = @ \cup {b}]

\* A batch's value or delete ends. What makes the row newer has to be known. Of a row that was given only the stamp is.
IsUnknown(r, b) == Parts(r) \cap r.given # {} /\ r.givenAt >= At(b)
Replaced(r, b) ==
    IF r.under >= At(b) \/ IsUnknown(r, b) THEN r
    ELSE [NoRow EXCEPT !.ts = IF r.ts < At(b) THEN At(b) ELSE r.ts + 1, !.base = b, !.under = At(b),
                       !.adds = {c \in r.adds \ r.given : At(c) > At(b)}]

\* It takes the open changes with it that were prepared before.
StillHeld(held, b) == {h \in held \ {b} : Kind(h) # "change" \/ At(h) > At(b)}

Ended(s, b, t) ==
    IF Kind(b) = "change" THEN [row |-> Added(s.row, b, t), held |-> s.held \ {b}]
    ELSE [row |-> Replaced(s.row, b), held |-> StillHeld(s.held, b)]

\* An opening reads the log from where the leaf was stored, and applies the ends when it has read all, in any order.
Record(what, i, open) == [what |-> what, call |-> i, open |-> open]
Read(s, e) ==
    CASE e.what = "prepare" -> IF call[e.call].ended = -1 THEN s ELSE [s EXCEPT !.held = @ \cup {e.call}]
      [] e.what = "add" -> [s EXCEPT !.row = Added(@, e.call, Max(At(e.call), @.ts + 1))]
      [] e.what = "replace" ->
            [row |-> [NoRow EXCEPT !.ts = At(e.call), !.base = e.call, !.under = At(e.call)],
             held |-> {h \in s.held : Kind(h) # "change" \/ h \in e.open}]

RECURSIVE ReadFrom(_, _)
ReadFrom(s, p) == IF p > Len(log) THEN s ELSE ReadFrom(Read(s, log[p]), p + 1)

RECURSIVE Settled(_)
Settled(s) ==
    LET ends == {b \in s.held : Over(b)}
    IN  IF ends = {} THEN {s} ELSE UNION {Settled(Ended(s, b, Stamp(s.row, b))) : b \in ends}
Openings == Settled(ReadFrom([stored EXCEPT !.held = {h \in @ : call[h].ended # -1}], 1))

---------------------------------------------------------------------------
\* The properties: of the leaf, and of a leaf that would open now.

Rows == {leaf.row} \cup {s.row : s \in Openings}
NothingIsLost == \A r \in Rows : Must \cup Valued(Newest) \subseteq Shown(r)
NothingOldComesBack == \A r \in Rows : Shown(r) \subseteq Must \cup May \cup Valued(Newest)

\* A reader takes a row below the delete it stands on for deleted.
RowIsAboveItsDelete == \A r \in Rows : r.adds # {} => r.ts > r.under

Init ==
    /\ call = <<>>
    /\ turn = 0
    /\ clock = 0
    /\ leaf = NoLeaf
    /\ stored = NoLeaf
    /\ log = <<>>
    /\ moves = 0
    /\ saves = 0
    /\ opens = 0

---------------------------------------------------------------------------
Next1 == Len(call) + 1
Begun(kinds) == Cardinality({i \in Calls : Kind(i) \in kinds})

\* A batch prepares, at the next tick.
Prepare(kind) ==
    /\ Begun(BatchKinds) < MaxBatches
    /\ call' = Append(call, [kind |-> kind, at |-> NextTick(clock), ended |-> 0])
    /\ clock' = NextTick(clock)
    /\ leaf' = [leaf EXCEPT !.held = @ \cup {Next1}]
    /\ log' = Append(log, Record("prepare", Next1, {}))
    /\ UNCHANGED <<turn, stored, counts>>

Abort(b) ==
    /\ Open(b)
    /\ call' = [call EXCEPT ![b].ended = -1]
    /\ leaf' = [leaf EXCEPT !.held = @ \ {b}]
    /\ UNCHANGED <<turn, clock, stored, log, counts>>

\* A batch is confirmed and its end reaches the leaf. One that no longer counts there does nothing.
End(b) ==
    /\ Open(b)
    /\ call' = [call EXCEPT ![b].ended = turn + 1]
    /\ turn' = turn + 1
    /\ leaf' = IF b \in leaf.held THEN Ended(leaf, b, Stamp(leaf.row, b)) ELSE leaf
    /\ clock' = Max(clock, leaf'.row.ts)
    /\ UNCHANGED <<stored, log, counts>>

BeginDirect(kind) ==
    /\ Begun(DirectKinds) < MaxDirect
    /\ call' = Append(call, [kind |-> kind, at |-> clock + 1, ended |-> turn + 1])
    /\ turn' = turn + 1
    /\ clock' = clock + 1

\* Somebody adds to the key without a batch.
Add ==
    /\ BeginDirect("add")
    /\ leaf' = [leaf EXCEPT !.row = Added(@, Next1, clock + 1)]
    /\ log' = Append(log, Record("add", Next1, {}))
    /\ UNCHANGED <<stored, counts>>

\* Somebody writes a plain value or deletes the key without a batch. The record names the changes that are open: they count once they end.
Overwrite(kind) ==
    /\ BeginDirect(kind)
    /\ leaf' = [leaf EXCEPT !.row = [NoRow EXCEPT !.ts = clock + 1, !.base = Next1, !.under = clock + 1]]
    /\ log' = Append(log, Record("replace", Next1, {h \in leaf.held : Kind(h) = "change"}))
    /\ UNCHANGED <<stored, counts>>

\* The row of a deleted key is cleaned up. The leaf keeps the stamp of the delete.
CleanUp ==
    /\ leaf.row.ts > 0
    /\ leaf.row.adds = {}
    /\ leaf.row.base # 0
    /\ Kind(leaf.row.base) \in {"removal", "delete"}
    /\ leaf' = [leaf EXCEPT !.row = [NoRow EXCEPT !.under = leaf.row.under]]
    /\ UNCHANGED <<call, turn, clock, stored, log, counts>>

\* The condition: nothing in the row came after an open value or delete.
StampTellsAll == \A h \in leaf.held : Kind(h) # "change" => \A c \in leaf.row.adds : At(c) < At(h)

\* The leaf with its row as another reader gets it.
Given(s) == [s EXCEPT !.row.given = Parts(s.row), !.row.givenAt = s.row.ts]

\* The key moves to a new leaf. That gets the row, and the names of the open batches.
Move ==
    /\ moves < MaxMoves
    /\ StampTellsAll
    /\ leaf' = Given(leaf)
    /\ stored' = Given(leaf)
    /\ log' = <<>>
    /\ moves' = moves + 1
    /\ UNCHANGED <<call, turn, clock, saves, opens>>

\* A snapshot is stored.
Save ==
    /\ saves < MaxSaves
    /\ StampTellsAll
    /\ stored' = Given(leaf)
    /\ log' = <<>>
    /\ saves' = saves + 1
    /\ UNCHANGED <<call, turn, clock, leaf, moves, opens>>

\* The leaf stops and opens again.
Reopen ==
    /\ opens < MaxOpens
    /\ leaf' \in Openings
    /\ clock' = Max(clock, leaf'.row.ts)
    /\ opens' = opens + 1
    /\ UNCHANGED <<call, turn, stored, log, moves, saves>>

Stutter == UNCHANGED vars

Next ==
    \/ \E kind \in BatchKinds : Prepare(kind)
    \/ \E b \in Calls : Abort(b)
    \/ \E b \in Calls : End(b)
    \/ Add
    \/ \E kind \in {"write", "delete"} : Overwrite(kind)
    \/ CleanUp
    \/ Move
    \/ Save
    \/ Reopen
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
