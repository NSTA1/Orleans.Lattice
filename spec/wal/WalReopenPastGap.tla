---- MODULE WalReopenPastGap ----
EXTENDS Integers, FiniteSets

\* A leaf that opens while the log below an acknowledged write has a gap (#6979).
\*
\* One log partition is shared by a leaf and other writers. Appends settle in any order.
\* A reader is shown only what lies below the first unsettled append: the readable end. So
\* one slow append, of any leaf, hides every later record, acknowledged ones included. A
\* leaf that restarts then replayed to the readable end, opened, and served without them.
\*
\* The rule. The opening leaf takes the readable end and the highest stored offset from the
\* log shard in one step (TakeCut). It replays to the readable end, then reads on to the
\* highest stored offset and leaves out every append that is unsettled at that moment
\* (ReadPastGap). Then it opens. It never waits for the gap: an append that was given up may
\* never settle. And it never counts the stretch as read: its checkpoint, its snapshot's
\* claim and a division's start all stay below the readable end, so that a later drive or
\* restart reads the stretch again and finds what has landed there since.
\*
\* A copy of the leaf that was replaced can still be alive, on a silo wrongly taken for dead.
\* Its appends then land after the new copy has opened, and their callers are told so. A read
\* can miss such a write until the next drive. A call that decides by what the leaf holds must
\* not: a delete that finds nothing would log nothing and be undone, and a conditional write
\* would replace the value (#7097). So the leaf keeps the highest offset that may be such an append (owed), and
\* until it has read that far each of these calls first reads what is stored there (ReadOwed).
\* It does not wait for the gap either: an append still open then has told nobody yet.
\*
\* An offset names its record. Clocks, keys, values and the pin of an empty partition are
\* left out; WalDurability has the pin. See ReopenPastGapRefinement.md.
CONSTANTS MaxOff, MaxFaults

Offs == 0..(MaxOff - 1)
Pos == -1..(MaxOff - 1)

VARIABLES
    next,     \* the offset the log shard assigns next
    st,       \* each offset: "none"; "open", an append in motion; "shown", one whose row can
              \* already be read in storage; "given" and "givenShown", the same after the
              \* shard gave the call up; "acked"; "late", a given-up call that landed; "hole"
    own,      \* the offsets the leaf wrote
    sent,     \* its appends whose activation still waits for the answer
    old,      \* the same for an activation that was replaced and is still alive
    promised, \* its appends a client was told are durable
    late,     \* those a replaced activation told of after the leaf took its cut
    high,     \* the highest stored offset, as the log shard knows it
    tail,     \* the oldest offset the log still serves
    phase,    \* the leaf: "down", "loaded", "cut", "past" (it still has to read past the
              \* gap) or "open"
    cache,    \* the records its rows hold
    rp,       \* its read position
    cutEnd,   \* the readable end it took when it opened
    cutHigh,  \* and the highest stored offset
    owed,     \* the highest offset at or above that end that may be its own, or -1
    call,     \* a call that decides by what the leaf holds: "none", "asked", or "read" once
              \* the leaf has read what it owes since the call came
    must,     \* the writes promised before that call that the leaf did not hold then
    blind,    \* a call has decided without one of them
    cp,       \* its stored checkpoint
    snap,     \* its stored snapshot: coverage and rows
    sib,      \* a sibling born from a division: where it starts to read, and its rows
    faults    \* environment faults spent

log == <<next, st, own, high, tail>>
clients == <<sent, old, promised, late>>
memory == <<phase, cache, rp, cutEnd, cutHigh, owed>>
calls == <<call, must, blind>>
stored == <<cp, snap>>
vars == <<log, clients, memory, calls, stored, sib, faults>>

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y

Moving == {"open", "shown"}
GivenUp == {"given", "givenShown"}
Landed == {"acked", "late"}
Unsettled == {o \in Offs : st[o] \in Moving \cup GivenUp}

\* Every offset below it is settled. A hole at the end is not shown either.
ReadableEnd == Min({next, high + 1} \cup Unsettled)

\* The leaf's records in S that have landed.
Mine(S) == {o \in S \cap own : st[o] \in Landed}

\* The leaf has not read as far as an append of a replaced activation may lie.
Owes == owed > rp

TypeOK ==
    /\ next \in 0..MaxOff
    /\ st \in [Offs -> {"none", "open", "shown", "given", "givenShown", "acked", "late", "hole"}]
    /\ own \subseteq Offs
    /\ sent \subseteq own
    /\ old \subseteq own
    /\ promised \subseteq own
    /\ late \subseteq promised
    /\ high \in Pos
    /\ tail \in 0..MaxOff
    /\ phase \in {"down", "loaded", "cut", "past", "open"}
    /\ cache \subseteq Offs
    /\ rp \in Pos
    /\ cutEnd \in 0..MaxOff
    /\ cutHigh \in Pos
    /\ owed \in Pos
    /\ call \in {"none", "asked", "read"}
    /\ must \subseteq promised
    /\ blind \in BOOLEAN
    /\ cp \in Pos
    /\ snap \in [cov : Pos, rows : SUBSET Offs]
    /\ sib \in [born : BOOLEAN, start : Pos, rows : SUBSET Offs]
    /\ faults \in 0..MaxFaults

\* An open leaf answers with every write a client was told is durable, unless a replaced
\* activation told it after the leaf took its cut.
OpenLeafServesPromised == phase = "open" => promised \ late \subseteq cache

\* A call decides only if the leaf holds every write that a client was told is durable before
\* the call came, whoever told it.
DecisionKnowsPromised == ~blind

\* Such a write can be recovered at every moment, from the snapshot or from the log.
PromisedRecoverable ==
    \A o \in promised : o \in snap.rows \/ (o > snap.cov /\ o >= tail)

\* The leaf holds every landed record of its own at or below its read position, one that
\* landed late included.
NothingSkipped == phase # "down" => Mine(0..rp) \subseteq cache

\* A leaf never serves or stores a record whose append has not settled: it may still vanish.
OnlySettledServed == \A o \in cache \cup snap.rows : st[o] \in Landed

\* A sibling that starts at a position holds what landed below it.
SiblingMissesNothing == sib.born => Mine(0..sib.start) \subseteq sib.rows

\* A leaf that is down opens again, even if a given-up append never settles.
LeafOpens == phase = "down" ~> phase = "open"

\* A record of the leaf's that has landed, with no gap below it, comes to be served.
LandedRecordServed ==
    \A o \in Offs : (o \in Mine(Offs) /\ o < ReadableEnd) ~> o \in cache

\* Such a call ends, even if a given-up append never settles.
CallEnds == call # "none" ~> call = "none"

Init ==
    /\ next = 0
    /\ st = [o \in Offs |-> "none"]
    /\ own = {}
    /\ sent = {}
    /\ old = {}
    /\ promised = {}
    /\ late = {}
    /\ high = -1
    /\ tail = 0
    /\ phase = "open"
    /\ cache = {}
    /\ rp = -1
    /\ cutEnd = 0
    /\ cutHigh = -1
    /\ owed = -1
    /\ call = "none"
    /\ must = {}
    /\ blind = FALSE
    /\ cp = -1
    /\ snap = [cov |-> -1, rows |-> {}]
    /\ sib = [born |-> FALSE, start |-> -1, rows |-> {}]
    /\ faults = 0

---------------------------------------------------------------------------
\* The log shard.

\* The leaf appends only while it is open. Any other leaf may append at any time.
Append(mine) ==
    /\ next < MaxOff
    /\ mine => phase = "open"
    /\ next' = next + 1
    /\ st' = [st EXCEPT ![next] = "open"]
    /\ own' = IF mine THEN own \cup {next} ELSE own
    /\ sent' = IF mine THEN sent \cup {next} ELSE sent
    /\ UNCHANGED <<high, tail, old, promised, late, memory, calls, stored, sib, faults>>

\* The provider has written the row of an append that has not settled. It may yet undo it.
RowShows(o) ==
    /\ st[o] \in {"open", "given"}
    /\ st' = [st EXCEPT ![o] = IF @ = "open" THEN "shown" ELSE "givenShown"]
    /\ UNCHANGED <<next, own, high, tail, clients, memory, calls, stored, sib, faults>>

\* The append settles: in one step the shard takes it out of the unsettled ones, raises the
\* highest stored offset and answers. If the activation that sent it is still there, it
\* applies the record and tells the client. One that was replaced tells its client too, but the
\* leaf that is open now knows nothing of it.
Settle(o) ==
    /\ st[o] \in Moving
    /\ st' = [st EXCEPT ![o] = "acked"]
    /\ high' = Max({high, o})
    /\ sent' = sent \ {o}
    /\ old' = old \ {o}
    /\ promised' = IF o \in sent \cup old THEN promised \cup {o} ELSE promised
    /\ late' = IF o \in old /\ phase \in {"cut", "past", "open"} THEN late \cup {o} ELSE late
    /\ cache' = IF o \in sent THEN cache \cup {o} ELSE cache
    /\ UNCHANGED <<next, own, tail, phase, rp, cutEnd, cutHigh, owed, calls, stored, sib, faults>>

\* The shard gives the call up at its deadline and answers with a fault. It is still in motion.
GiveUp(o) ==
    /\ st[o] \in Moving
    /\ faults < MaxFaults
    /\ st' = [st EXCEPT ![o] = IF @ = "open" THEN "given" ELSE "givenShown"]
    /\ sent' = sent \ {o}
    /\ old' = old \ {o}
    /\ faults' = faults + 1
    /\ UNCHANGED <<next, own, high, tail, promised, late, memory, calls, stored, sib>>

\* The given-up call lands after all.
LateLand(o) ==
    /\ st[o] \in GivenUp
    /\ st' = [st EXCEPT ![o] = "late"]
    /\ high' = Max({high, o})
    /\ UNCHANGED <<next, own, tail, clients, memory, calls, stored, sib, faults>>

\* Or it ends without a record, and a row that could be read is gone.
SettleHole(o) ==
    /\ st[o] \in GivenUp
    /\ st' = [st EXCEPT ![o] = "hole"]
    /\ UNCHANGED <<next, own, high, tail, clients, memory, calls, stored, sib, faults>>

\* The log is trimmed to what the leaf's checkpoint and its snapshot both cover.
Trim ==
    /\ Min({cp, snap.cov}) + 1 > tail
    /\ tail' = Min({cp, snap.cov}) + 1
    /\ UNCHANGED <<next, st, own, high, clients, memory, calls, stored, sib, faults>>

---------------------------------------------------------------------------
\* The leaf opens.

\* It loads its snapshot. Without one it starts empty, below the first offset.
Load ==
    /\ phase = "down"
    /\ phase' = "loaded"
    /\ cache' = snap.rows
    /\ rp' = snap.cov
    /\ late' = {}
    /\ UNCHANGED <<log, sent, old, promised, cutEnd, cutHigh, owed, calls, stored, sib, faults>>

\* The log shard answers with both ends in one step, and with the highest offset it has given
\* to an append that may be the leaf's.
TakeCut ==
    /\ phase = "loaded"
    /\ phase' = "cut"
    /\ cutEnd' = ReadableEnd
    /\ cutHigh' = high
    /\ owed' = Max({-1} \cup {o \in own : o >= ReadableEnd})
    /\ UNCHANGED <<log, clients, cache, rp, calls, stored, sib, faults>>

\* The ordinary replay. Everything below the readable end is settled and does not change.
ReplayBelowGap ==
    /\ phase = "cut"
    /\ cache' = cache \cup Mine((rp + 1)..(cutEnd - 1))
    /\ rp' = Max({rp, cutEnd - 1})
    /\ phase' = IF cutHigh >= cutEnd THEN "past" ELSE "open"
    /\ UNCHANGED <<log, clients, cutEnd, cutHigh, owed, calls, stored, sib, faults>>

\* The leaf reads what is stored beyond the gap, without the appends that are unsettled now.
\* Its read position stays where it is.
ReadPastGap ==
    /\ phase = "past"
    /\ cache' = cache \cup Mine(cutEnd..cutHigh)
    /\ phase' = "open"
    /\ UNCHANGED <<log, clients, rp, cutEnd, cutHigh, owed, calls, stored, sib, faults>>

---------------------------------------------------------------------------
\* The open leaf.

\* A drive reads on to the readable end, over a stretch the leaf may have read already.
Drive ==
    /\ phase = "open"
    /\ rp < ReadableEnd - 1
    /\ cache' = cache \cup Mine((rp + 1)..(ReadableEnd - 1))
    /\ rp' = ReadableEnd - 1
    /\ UNCHANGED <<log, clients, phase, cutEnd, cutHigh, owed, calls, stored, sib, faults>>

PersistCheckpoint ==
    /\ phase = "open"
    /\ cp < rp
    /\ cp' = rp
    /\ UNCHANGED <<log, clients, memory, calls, snap, sib, faults>>

\* The snapshot claims the read position. It may hold records above it.
Capture ==
    /\ phase = "open"
    /\ rp >= snap.cov
    /\ snap # [cov |-> rp, rows |-> cache]
    /\ snap' = [cov |-> rp, rows |-> cache]
    /\ UNCHANGED <<log, clients, memory, calls, cp, sib, faults>>

\* The leaf divides. The sibling takes rows and starts to read at the leaf's position.
Divide ==
    /\ phase = "open"
    /\ ~sib.born
    /\ sib' = [born |-> TRUE, start |-> rp, rows |-> cache]
    /\ UNCHANGED <<log, clients, memory, calls, stored, faults>>

\* A delete or a conditional write arrives.
Ask ==
    /\ phase = "open"
    /\ call = "none"
    /\ call' = "asked"
    /\ must' = promised \ cache
    /\ UNCHANGED <<log, clients, memory, blind, stored, sib, faults>>

\* The leaf reads what is stored as far as it owes, without the appends that are unsettled
\* now. Its read position stays where it is.
ReadOwed ==
    /\ phase = "open"
    /\ call = "asked"
    /\ Owes
    /\ call' = "read"
    /\ cache' = cache \cup Mine((rp + 1)..owed)
    /\ UNCHANGED <<log, clients, phase, rp, cutEnd, cutHigh, owed, must, blind, stored, sib, faults>>

\* The call decides by what the leaf holds.
Decide ==
    /\ phase = "open"
    /\ call = "read" \/ (call = "asked" /\ ~Owes)
    /\ call' = "none"
    /\ must' = {}
    /\ blind' = ~(must \subseteq cache)
    /\ UNCHANGED <<log, clients, memory, stored, sib, faults>>

\* The activation ends at any step. Its appends go on. Nobody waits for them, unless it was
\* only taken for dead and another one takes its place.
Stop(alive) ==
    /\ phase # "down"
    /\ faults < MaxFaults
    /\ phase' = "down"
    /\ cache' = {}
    /\ rp' = -1
    /\ sent' = {}
    /\ old' = IF alive THEN old \cup sent ELSE old
    /\ cutEnd' = 0
    /\ cutHigh' = -1
    /\ owed' = -1
    /\ call' = "none"
    /\ must' = {}
    /\ faults' = faults + 1
    /\ UNCHANGED <<log, promised, late, blind, stored, sib>>

Stutter == UNCHANGED vars

Next ==
    \/ \E mine \in BOOLEAN : Append(mine)
    \/ \E o \in Offs : RowShows(o)
    \/ \E o \in Offs : Settle(o)
    \/ \E o \in Offs : GiveUp(o)
    \/ \E o \in Offs : LateLand(o)
    \/ \E o \in Offs : SettleHole(o)
    \/ Trim
    \/ Load
    \/ TakeCut
    \/ ReplayBelowGap
    \/ ReadPastGap
    \/ Drive
    \/ PersistCheckpoint
    \/ Capture
    \/ Divide
    \/ Ask
    \/ ReadOwed
    \/ Decide
    \/ \E alive \in BOOLEAN : Stop(alive)
    \/ Stutter

\* The leaf's own steps are fair. Nothing makes an append settle, or a given-up call end.
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(Load)
    /\ WF_vars(TakeCut)
    /\ WF_vars(ReplayBelowGap)
    /\ WF_vars(ReadPastGap)
    /\ WF_vars(Drive)
    /\ WF_vars(ReadOwed)
    /\ WF_vars(Decide)
====
