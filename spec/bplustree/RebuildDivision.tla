---- MODULE RebuildDivision ----
EXTENDS Integers, Sequences, FiniteSets

\* An operator rebuilds a leaf's projection while the leaf divides (#6994).
\*
\* A division saves its intent, sets the sibling up, and only then reads the rows it moves
\* from the leaf's memory. A rebuild empties that memory and has the activation end, so that
\* the next one starts from the stored snapshot and the log. A rebuild in the middle of a
\* division left it no rows to move. The division went on, and the rows were in neither leaf.
\*
\* The rule. The rebuild takes the lock that a division holds from its first step to its
\* last. And an activation that a rebuild has emptied neither starts a division nor resumes
\* one: its next activation does.
\*
\* One leaf with a key that stays and two that move. Each key has a first row, which only
\* the snapshot holds. See RebuildDivisionRefinement.md.
CONSTANTS MaxWrites, MaxFaults

Stays == {1}
Moves == {2, 3}
Keys == Stays \cup Moves

VARIABLES
    act,      \* the leaf's activation: "up", "emptied" by a rebuild, or "down"
    cache,    \* the rows in its memory; a row is a key and its log position, 0 for the first
    lock,     \* who holds the division lock: "nobody", "division" or "rebuild"
    step,     \* how far the running division is: "none", "begun", "moving", "handed"
    sent,     \* the keys whose rows it has moved
    intent,   \* stored: a division has begun and is not finished
    narrowed, \* stored: the leaf no longer declares the keys that moved
    snap,     \* the stored snapshot's rows
    log,      \* the keys written, in order
    tail,     \* the newest log position that is trimmed
    sib,      \* the sibling: its rows, and the log position it starts to read after
    rebuilds, \* rebuilds left
    faults    \* environment faults spent

memory == <<act, cache, lock, step, sent>>
row == <<intent, narrowed>>
stored == <<snap, log, tail>>
vars == <<memory, row, stored, sib, rebuilds, faults>>

NoSib == [born |-> FALSE, rows |-> {}, from |-> 0]
Written(k) == {i \in 1..Len(log) : log[i] = k}
Newest(k) == CHOOSE i \in Written(k) \cup {0} : \A j \in Written(k) \cup {0} : j <= i
Declared == IF narrowed THEN Stays ELSE Keys
OfKeys(rows, S) == {r \in rows : r[1] \in S}
\* The rows the log still holds for the keys in S after position p.
Logged(S, p) == {<<log[i], i>> : i \in {j \in 1..Len(log) : j > p /\ log[j] \in S}}
Running == act # "down"

TypeOK ==
    /\ act \in {"up", "emptied", "down"}
    /\ cache \subseteq (Keys \X (0..MaxWrites))
    /\ lock \in {"nobody", "division", "rebuild"}
    /\ step \in {"none", "begun", "moving", "handed"}
    /\ sent \subseteq Moves
    /\ intent \in BOOLEAN
    /\ narrowed \in BOOLEAN
    /\ snap \subseteq (Keys \X (0..MaxWrites))
    /\ Len(log) \in 0..MaxWrites
    /\ tail \in 0..MaxWrites
    /\ sib \in [born : BOOLEAN, rows : SUBSET (Keys \X (0..MaxWrites)), from : 0..MaxWrites]
    /\ rebuilds \in 0..1
    /\ faults \in 0..MaxFaults

\* The newest acknowledged row of every key can be read again after a restart: from the leaf
\* that declares the key, or once the leaf is narrowed from the sibling.
NoRowLost ==
    \A k \in Keys :
        LET r == <<k, Newest(k)>> IN
        IF k \in Declared THEN r \in snap \cup Logged({k}, tail)
        ELSE r \in sib.rows \cup Logged({k}, sib.from)

\* An activation that answers readers has every such row.
OpenLeafHoldsItsRows == act = "up" => \A k \in Declared : <<k, Newest(k)>> \in cache

\* A division that has begun is finished, and a leaf that a rebuild has emptied comes back.
DivisionEnds == intent ~> narrowed
LeafReturns == act # "up" ~> act = "up"

Init ==
    /\ act = "up"
    /\ cache = Keys \X {0}
    /\ lock = "nobody"
    /\ step = "none"
    /\ sent = {}
    /\ intent = FALSE
    /\ narrowed = FALSE
    /\ snap = Keys \X {0}
    /\ log = <<>>
    /\ tail = 0
    /\ sib = NoSib
    /\ rebuilds = 1
    /\ faults = 0

---------------------------------------------------------------------------
\* A write. One that was already running when a rebuild emptied the leaf still reaches the
\* log. A key that moves is not written from the moment its rows are being moved.
Write(k) ==
    /\ Running
    /\ k \in Declared
    /\ k \in Moves => step \in {"none", "begun"}
    /\ Len(log) < MaxWrites
    /\ log' = Append(log, k)
    /\ cache' = cache \cup {<<k, Len(log) + 1>>}
    /\ UNCHANGED <<act, lock, step, sent, row, snap, tail, sib, rebuilds, faults>>

\* A division stores its intent, with the lock.
BeginDivision ==
    /\ act = "up"
    /\ lock = "nobody"
    /\ ~intent
    /\ ~narrowed
    /\ lock' = "division"
    /\ step' = "begun"
    /\ intent' = TRUE
    /\ UNCHANGED <<act, cache, sent, narrowed, stored, sib, rebuilds, faults>>

\* A later activation resumes one that broke off.
ResumeDivision ==
    /\ act = "up"
    /\ lock = "nobody"
    /\ intent
    /\ lock' = "division"
    /\ step' = "begun"
    /\ UNCHANGED <<act, cache, sent, row, stored, sib, rebuilds, faults>>

\* The sibling is set up. It has no rows yet.
SetUpSibling ==
    /\ Running
    /\ step = "begun"
    /\ step' = "moving"
    /\ sib' = [sib EXCEPT !.born = TRUE]
    /\ UNCHANGED <<act, cache, lock, sent, row, stored, rebuilds, faults>>

\* The rows of one key are read from memory and stored at the sibling.
MoveRows(k) ==
    /\ Running
    /\ step = "moving"
    /\ k \in Moves \ sent
    /\ sib' = [sib EXCEPT !.rows = @ \cup OfKeys(cache, {k})]
    /\ sent' = sent \cup {k}
    /\ UNCHANGED <<act, cache, lock, step, row, stored, rebuilds, faults>>

\* The sibling is told where to start to read: after everything it was given.
GivePosition ==
    /\ Running
    /\ step = "moving"
    /\ sent = Moves
    /\ step' = "handed"
    /\ sib' = [sib EXCEPT !.from = Len(log)]
    /\ UNCHANGED <<act, cache, lock, sent, row, stored, rebuilds, faults>>

\* The leaf is narrowed, and the lock goes.
Narrow ==
    /\ Running
    /\ step = "handed"
    /\ narrowed' = TRUE
    /\ intent' = FALSE
    /\ cache' = OfKeys(cache, Stays)
    /\ lock' = "nobody"
    /\ step' = "none"
    /\ sent' = {}
    /\ UNCHANGED <<act, stored, sib, rebuilds, faults>>

---------------------------------------------------------------------------
\* The rebuild waits for the lock.
RebuildWaits ==
    /\ act = "up"
    /\ rebuilds > 0
    /\ lock = "nobody"
    /\ lock' = "rebuild"
    /\ rebuilds' = 0
    /\ UNCHANGED <<act, cache, step, sent, row, stored, sib, faults>>

\* It empties the memory, asks for the activation to end, and lets the lock go.
RebuildResets ==
    /\ act = "up"
    /\ lock = "rebuild"
    /\ act' = "emptied"
    /\ cache' = {}
    /\ lock' = "nobody"
    /\ UNCHANGED <<step, sent, row, stored, sib, rebuilds, faults>>

\* A drive that was running puts back what the log still holds.
DrivePutsBack ==
    /\ act = "emptied"
    /\ cache' = cache \cup Logged(Declared, tail)
    /\ cache' # cache
    /\ UNCHANGED <<act, lock, step, sent, row, stored, sib, rebuilds, faults>>

\* The emptied activation ends.
EmptiedEnds ==
    /\ act = "emptied"
    /\ act' = "down"
    /\ cache' = {}
    /\ lock' = "nobody"
    /\ step' = "none"
    /\ sent' = {}
    /\ UNCHANGED <<row, stored, sib, rebuilds, faults>>

\* A silo is lost.
Crash ==
    /\ act = "up"
    /\ faults < MaxFaults
    /\ act' = "down"
    /\ cache' = {}
    /\ lock' = "nobody"
    /\ step' = "none"
    /\ sent' = {}
    /\ faults' = faults + 1
    /\ UNCHANGED <<row, stored, sib, rebuilds>>

\* The next activation starts from the snapshot and the log.
Activate ==
    /\ act = "down"
    /\ act' = "up"
    /\ cache' = OfKeys(snap, Declared) \cup Logged(Declared, tail)
    /\ UNCHANGED <<lock, step, sent, row, stored, sib, rebuilds, faults>>

\* The leaf stores a snapshot, and the log is trimmed to it. An emptied activation stores
\* none (#6961). The sibling's own position holds what it has yet to read.
Capture ==
    /\ act = "up"
    /\ snap # cache \/ tail # Len(log)
    /\ snap' = cache
    /\ tail' = Len(log)
    /\ UNCHANGED <<memory, row, log, sib, rebuilds, faults>>

Stutter == UNCHANGED vars

Next ==
    \/ \E k \in Keys : Write(k)
    \/ BeginDivision
    \/ ResumeDivision
    \/ SetUpSibling
    \/ \E k \in Moves : MoveRows(k)
    \/ GivePosition
    \/ Narrow
    \/ RebuildWaits
    \/ RebuildResets
    \/ DrivePutsBack
    \/ EmptiedEnds
    \/ Crash
    \/ Activate
    \/ Capture
    \/ Stutter

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(ResumeDivision) /\ WF_vars(SetUpSibling) /\ WF_vars(\E k \in Moves : MoveRows(k))
    /\ WF_vars(GivePosition) /\ WF_vars(Narrow)
    /\ WF_vars(RebuildResets) /\ WF_vars(EmptiedEnds) /\ WF_vars(Activate)
====
