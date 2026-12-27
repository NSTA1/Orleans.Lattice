---- MODULE WalBirthPosition ----
EXTENDS Integers, FiniteSets

\* When a leaf may open, and from where it reads the log (#7003, #7009).
\*
\* The log is trimmed up to the leaf's pin. The leaf may still find its log trimmed past what it
\* holds: its pin was raised for a snapshot that was never stored (#6999), its snapshot was lost
\* and it was rebuilt, or a trim that began before its birth went past it (#7008). It then either
\* opens with rows missing and says nothing, or it refuses for good although nothing is missing.
\* Both have happened.
\*
\* The rule. A division stores the position b at which the new leaf was born: it needs nothing
\* below, so an opening that would start below b starts there. The first leaf of a shard stores
\* the last offset the log had at its birth, the mark, and the leaves divided off it take that
\* over. A leaf refuses when its log is trimmed past what it holds, but not while the trim ends
\* at the mark: only records from before the shard are gone then. It asks before it reads, before
\* it stores anything of what it has read, and after its last read, because the log can be
\* trimmed under it. A partition of which it holds nothing counts only if a snapshot once
\* covered it, or if a rebuild said so. A leaf that has stored nothing reads from the start, and can
\* still be given records that are trimmed already. It claims no first position below the oldest
\* record: it would refuse for that one later. An operator's rebuild accepts what is gone: it stores as
\* b where the log begins now, or that the whole log is needed, and marks it.
\*
\* A leaf that holds nothing here does not hold the log back, also after it has stored a position. So the
\* log can pass that position at any time (#7029). The leaf stores with the position that it held nothing
\* up to there, and then opens from what is left.
\*
\* One log partition, one leaf. See BirthPositionRefinement.md.
CONSTANTS MaxOff, MaxFaults

HeadAtBirth == 2
Births == {-1, 0, 1}
NoMark == -2
Marks == {NoMark, 0, 1}
WholeLog == -2
Offs == 0..(MaxOff - 1)
Pos == -1..(MaxOff - 1)

VARIABLES
    head,     \* the offset the log assigns next
    tail,     \* the oldest offset the log still serves
    pin,      \* the leaf's pin: the log may be trimmed up to it
    late,     \* a trim that read its pins before the division is still under way
    mine,     \* the leaf's own acknowledged records
    waived,   \* those an operator has given up by a rebuild
    row,      \* the leaf's row: checkpoint, whether a stored snapshot ever covered the
              \* partition, b, whether a rebuild has set b, the mark, and whether the leaf
              \* held nothing up to the checkpoint
    snap,     \* the stored snapshot: whether there is one, its claim and its rows
    up,       \* the leaf: "down", "reading", "open" or "refused"
    cache,    \* the records its rows hold
    rp,       \* its read position
    cp,       \* the checkpoint in its memory
    cov,      \* the highest claim it believes to be stored
    from,     \* the position this opening started from
    cpFrom,   \* the checkpoint this opening started with
    spoiled,  \* ghost: a pin was raised from an unsaved snapshot, or a rebuild found none, or
              \* a snapshot was lost before the row said that there was one
    odd,      \* ghost: a trim passed both pin and mark, or an older silo has dropped b
    rebuiltAt,\* ghost: the oldest offset at the last rebuild that still holds, or -1
    faults    \* environment faults spent

log == <<head, tail, pin, late, mine, waived>>
stored == <<row, snap>>
memory == <<up, cache, rp, cp, cov, from, cpFrom>>
ghosts == <<spoiled, odd, rebuiltAt>>

vars == <<log, stored, memory, ghosts, faults>>

Max(x, y) == IF x > y THEN x ELSE y
Min(x, y) == IF x < y THEN x ELSE y
Owed == mine \ waived
NoSnapshot == [exists |-> FALSE, claim |-> -1, rows |-> {}]

TypeOK ==
    /\ head \in 0..MaxOff
    /\ tail \in 0..MaxOff
    /\ pin \in Pos
    /\ late \in BOOLEAN
    /\ mine \subseteq Offs
    /\ waived \subseteq mine
    /\ row \in [cp : Pos, covered : BOOLEAN, b : Pos \cup {WholeLog}, marked : BOOLEAN, ends : Marks, nothing : BOOLEAN]
    /\ snap \in [exists : BOOLEAN, claim : Pos, rows : SUBSET Offs]
    /\ up \in {"down", "reading", "open", "refused"}
    /\ cache \subseteq Offs
    /\ rp \in Pos
    /\ cp \in Pos
    /\ cov \in Pos
    /\ from \in Pos
    /\ cpFrom \in Pos
    /\ spoiled \in BOOLEAN
    /\ odd \in BOOLEAN
    /\ rebuiltAt \in Pos \cup {MaxOff}
    /\ faults \in 0..MaxFaults

---------------------------------------------------------------------------
\* The question every rule asks: are records above h, which the leaf needs, gone?

Trimmed(h) == tail > h + 1
HeldSomething(h) == row.covered \/ (~row.nothing /\ (h >= 0 \/ row.b = WholeLog))
Gone(h) == HeldSomething(h) /\ Trimmed(h)
OnlyOlderGone == row.ends # NoMark /\ tail <= row.ends + 1
Missing(h) == Gone(h) /\ ~OnlyOlderGone
SnapshotGone == row.covered /\ ~snap.exists

---------------------------------------------------------------------------
\* The properties.

\* An open leaf holds every record it has acknowledged, whatever has happened to it.
OpenLeafIsWhole == up = "open" => Owed \subseteq cache

\* A stored snapshot holds every record it claims.
ClaimIsWhole == snap.exists => {o \in Owed : o <= snap.claim} \subseteq snap.rows

\* Whatever snapshot saves fail or stop half way, a leaf born by a division opens again. It
\* refuses only when a stored snapshot is gone.
BirthLeafOpens == (up = "refused" /\ ~spoiled /\ ~odd) => SnapshotGone

\* A leaf that knows the mark never refuses while only older records are gone.
OlderRecordsAreNotMissed == (up = "refused" /\ OnlyOlderGone) => SnapshotGone

\* A leaf that has stored nothing since its birth opens, whatever was trimmed.
UntouchedLeafOpens ==
    (up = "refused" /\ rp = -1 /\ ~snap.exists /\ row.cp = -1 /\ ~row.marked) => SnapshotGone

\* After an operator's rebuild a leaf opens, unless the log is trimmed again. The promise ends
\* when the snapshot is lost after it, or a silo of an older build writes the row.
RebuildRepairs == (up = "refused" /\ rebuiltAt # -1) => tail > rebuiltAt

Init ==
    /\ row \in {[cp |-> -1, covered |-> FALSE, b |-> x, marked |-> FALSE, ends |-> y, nothing |-> FALSE] :
                   x \in Births, y \in Marks}
    /\ head = HeadAtBirth
    /\ tail = 0
    /\ pin = row.b
    /\ late = TRUE
    /\ mine = {}
    /\ waived = {}
    /\ snap = NoSnapshot
    /\ up = "open"
    /\ cache = {}
    /\ rp = row.b
    /\ cp = -1
    /\ cov = -1
    /\ from = row.b
    /\ cpFrom = -1
    /\ spoiled = FALSE
    /\ odd = FALSE
    /\ rebuiltAt = -1
    /\ faults = 0

---------------------------------------------------------------------------
\* The log.

\* An open leaf writes. Its read position follows only when nothing lies between.
Write ==
    /\ up = "open"
    /\ head < MaxOff
    /\ head' = head + 1
    /\ mine' = mine \cup {head}
    /\ cache' = cache \cup {head}
    /\ rp' = IF rp = head - 1 THEN head ELSE rp
    /\ UNCHANGED <<tail, pin, late, waived, stored, up, cp, cov, from, cpFrom, ghosts, faults>>

OtherLeafWrites ==
    /\ head < MaxOff
    /\ head' = head + 1
    /\ rp' = IF up = "open" /\ rp = head - 1 THEN head ELSE rp
    /\ UNCHANGED <<tail, pin, late, mine, waived, stored, up, cache, cp, cov, from, cpFrom, ghosts, faults>>

Trim ==
    /\ tail <= pin
    /\ tail' = pin + 1
    /\ UNCHANGED <<head, pin, late, mine, waived, stored, memory, ghosts, faults>>

\* A leaf that has no records here says so, and holds nothing back until its first snapshot is stored,
\* also after its first position. What it logs itself then is held, because its clock is above.
FirstOwn == IF mine = {} THEN head ELSE CHOOSE o \in mine : \A other \in mine : o <= other
TrimUnderAnEmptyLeaf ==
    /\ pin = -1 /\ row.b = -1
    /\ snap.claim = -1 /\ ~row.covered
    /\ tail < FirstOwn
    /\ tail' = FirstOwn
    /\ UNCHANGED <<head, pin, late, mine, waived, stored, memory, ghosts, faults>>

\* A trim that read the pins before the division (#7008). It stops at the head it read then.
LateTrim(t) ==
    /\ late
    /\ late' = FALSE
    /\ tail' = Max(tail, t)
    /\ odd' = (odd \/ t > Max(pin, row.ends) + 1)
    /\ UNCHANGED <<head, pin, mine, waived, stored, memory, spoiled, rebuiltAt, faults>>

---------------------------------------------------------------------------
\* The leaf reads and saves.

Live == up \in {"reading", "open"}
Reached == Max(cp, rp)

\* What this opening has stored, or what it started from. Only above that can its own reads
\* have missed a record.
\* p is the position about to be stored: for a snapshot its claim, which can lie below the
\* checkpoint of a leaf that has no snapshot.
\* A first position below the log is not stored. This model holds without that, but production's
\* word for a leaf that holds nothing is weaker (see the refinement note).
StoredSoFar == Max(IF cp > cpFrom THEN cp ELSE from, cov)
FirstBelowTheLog(p) == StoredSoFar = -1 /\ ~HeldSomething(-1) /\ Trimmed(p)
ReadsAreWhole(p) == up = "open" \/ p <= StoredSoFar \/ ~Missing(StoredSoFar)
MayStore(p) == ReadsAreWhole(p) /\ ~FirstBelowTheLog(p)

\* Whether the leaf holds nothing up to p. It can tell when its row says so already, or when nothing was
\* ever stored here, or it has read the log from the start. A rebuilt leaf cannot: it has accepted a loss.
\* The covered flag is stored without this, and then what the row says here counts no longer.
HoldsNothing(p) ==
    /\ row.nothing \/ ((row.cp = -1 \/ from = -1) /\ ~row.marked)
    /\ \A o \in cache : o > p

PersistCheckpoint ==
    /\ Live
    /\ MayStore(Reached)
    /\ row' = [row EXCEPT !.cp = Reached, !.nothing = HoldsNothing(Reached)]
    /\ cp' = Reached
    /\ UNCHANGED <<log, snap, up, cache, rp, cov, from, cpFrom, ghosts, faults>>

\* A save that succeeds, at any position: half way through an opening too. The store keeps
\* the higher claim. A save that fails changes nothing and has no step. A first position below
\* the oldest record is left out of the claim: the other partitions are stored all the same. So is a
\* later one while the leaf holds nothing here: the claim would outlive what the row says about that.
\* It is left out too when the log gives no answer about its oldest record, as when a leaf shuts down.
ClaimBelowTheLog(p) == ~HeldSomething(StoredSoFar) /\ Trimmed(p)
NoAnswerForbids == ~HeldSomething(StoredSoFar)
Claim(answered) == IF ClaimBelowTheLog(rp) \/ (~answered /\ NoAnswerForbids) THEN -1 ELSE rp
KeepsClaim(answered) == snap.exists /\ Claim(answered) < snap.claim
Save(answered) ==
    /\ Live
    /\ ReadsAreWhole(rp)
    /\ IF ~KeepsClaim(answered)
       THEN snap' = [exists |-> TRUE, claim |-> Claim(answered), rows |-> cache]
       ELSE /\ snap.rows \subseteq cache
            /\ snap' = [snap EXCEPT !.rows = cache]
    /\ cov' = Max(cov, snap'.claim)
    /\ UNCHANGED <<log, row, up, cache, rp, cp, from, cpFrom, ghosts, faults>>

\* The leaf's other partitions make progress while this one waits to be read, and the snapshot
\* that is stored claims nothing here yet.
SaveForAnotherPartition ==
    /\ up = "reading"
    /\ rp = from
    /\ ~snap.exists
    /\ snap' = [exists |-> TRUE, claim |-> -1, rows |-> {}]
    /\ UNCHANGED <<log, row, memory, ghosts, faults>>

\* The covered flag is stored no later than the pin that relies on it.
PublishPin ==
    /\ Live
    /\ MayStore(Reached)
    /\ cov >= 0
    /\ row' = [row EXCEPT !.cp = Reached, !.covered = TRUE]
    /\ cp' = Reached
    /\ pin' = Max(pin, Min(cov, Reached))
    /\ UNCHANGED <<head, tail, late, mine, waived, snap, up, cache, rp, cov, from, cpFrom, ghosts, faults>>

\* An open leaf reads on to the head.
ReadOn ==
    /\ up = "open"
    /\ rp + 1 < head
    /\ tail <= rp + 1
    /\ rp' = rp + 1
    /\ cache' = cache \cup ({rp + 1} \cap mine)
    /\ UNCHANGED <<log, stored, up, cp, cov, from, cpFrom, ghosts, faults>>

---------------------------------------------------------------------------
\* The leaf stops and opens.

Down ==
    /\ up' = "down"
    /\ cache' = {}
    /\ rp' = -1
    /\ cp' = -1
    /\ cov' = -1
    /\ from' = -1
    /\ cpFrom' = -1

Stop ==
    /\ up # "down"
    /\ Down
    /\ UNCHANGED <<log, stored, ghosts, faults>>

\* A silo of v10.6.0 takes a save that failed for one that is stored, raises the pin for it, and
\* stops (#6999). What it had read was whole: a gap that such a silo passes over is its own fault.
FalseSave ==
    /\ Live
    /\ MayStore(rp)
    /\ rp > cov
    /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ row' = [row EXCEPT !.cp = Reached, !.covered = TRUE]
    /\ pin' = Max(pin, rp)
    /\ Down
    /\ spoiled' = TRUE
    /\ rebuiltAt' = -1
    /\ UNCHANGED <<head, tail, late, mine, waived, snap, odd>>

\* Where an opening starts. A leaf without a snapshot starts from nothing, whatever its
\* checkpoint says, but the checkpoint tells what was once there.
Claimed == IF snap.exists THEN snap.claim ELSE -1
CpSeen == IF snap.exists THEN snap.claim ELSE row.cp
StartAbove(h) == IF Gone(h) THEN tail - 1 ELSE h

\* First b. One that no rebuild has set is only a help: trimmed past, it is ignored.
ByB == row.b > Claimed
Start1 == IF ~ByB THEN Claimed
          ELSE IF row.marked THEN StartAbove(row.b)
          ELSE IF Trimmed(row.b) THEN Claimed ELSE row.b

\* Then a leaf that starts from nothing.
Held == IF row.b = WholeLog THEN Start1 ELSE Max(Start1, CpSeen)
AsksFromNothing == Start1 < 0 \/ (~snap.exists /\ row.cp >= 0)
Start2 == IF AsksFromNothing /\ Gone(Held) THEN StartAbove(Held) ELSE Start1

Refuses ==
    \/ SnapshotGone
    \/ ByB /\ row.marked /\ Missing(row.b)
    \/ AsksFromNothing /\ Missing(Held)
    \/ Start2 >= 0 /\ Missing(Start2)
StartAt == IF Start2 >= 0 THEN StartAbove(Start2) ELSE Start2

Open ==
    /\ up = "down"
    /\ IF Refuses
       THEN /\ up' = "refused"
            /\ UNCHANGED <<cache, rp, cp, cov, from, cpFrom>>
       ELSE /\ up' = "reading"
            /\ rp' = StartAt
            /\ from' = StartAt
            /\ cache' = IF snap.exists THEN snap.rows ELSE {}
            /\ cp' = CpSeen
            /\ cpFrom' = CpSeen
            /\ cov' = Claimed
    /\ UNCHANGED <<log, stored, ghosts, faults>>

\* The next record that is left. A trimmed stretch is passed over in silence.
NextLeft == Min(Max(rp + 1, tail), head - 1)
Read ==
    /\ up = "reading"
    /\ rp + 1 < head
    /\ rp' = NextLeft
    /\ cache' = cache \cup ({NextLeft} \cap mine \cap (tail..(MaxOff - 1)))
    /\ UNCHANGED <<log, stored, up, cp, cov, from, cpFrom, ghosts, faults>>

\* The silo's memory still has a page of the log that is trimmed already.
ReadFromMemory ==
    /\ up = "reading"
    /\ rp + 1 < head
    /\ rp + 1 < tail
    /\ rp' = rp + 1
    /\ cache' = cache \cup ({rp + 1} \cap mine)
    /\ UNCHANGED <<log, stored, up, cp, cov, from, cpFrom, ghosts, faults>>

\* The leaf has read to the head, and asks once more.
OpeningEnds ==
    /\ up = "reading"
    /\ rp + 1 >= head
    /\ up' = IF Missing(StoredSoFar) THEN "refused" ELSE "open"
    /\ UNCHANGED <<log, stored, cache, rp, cp, cov, from, cpFrom, ghosts, faults>>

---------------------------------------------------------------------------
\* The environment.

LoseSnapshot ==
    /\ up = "down"
    /\ snap.exists
    /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ snap' = NoSnapshot
    /\ rebuiltAt' = -1
    /\ spoiled' = (spoiled \/ ~row.covered)
    /\ UNCHANGED <<log, row, memory, odd>>

\* An operator rebuilds the leaf from its snapshot and the log, and accepts what neither holds.
\* The pin cannot come down.
GapAbove ==
    /\ tail > Max(snap.claim, row.b) + 1
    /\ snap.claim >= 0 \/ row.covered \/ (row.marked /\ row.b # -1)
Raises == row.b # -1 \/ row.covered
RaisedB == IF row.b < 0 /\ tail = 0 THEN WholeLog ELSE Max(row.b, tail - 1)

Rebuild ==
    /\ up \in {"open", "refused"}
    /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ IF snap.exists
       THEN /\ row' = [row EXCEPT !.cp = -1,
                                  !.b = IF GapAbove THEN tail - 1 ELSE row.b,
                                  !.marked = row.marked \/ GapAbove,
                                  !.nothing = FALSE]
            /\ waived' = waived \cup {o \in mine : GapAbove /\ o > snap.claim /\ o < tail}
            /\ UNCHANGED spoiled
       ELSE /\ row' = [row EXCEPT !.cp = -1,
                                  !.covered = FALSE,
                                  !.b = IF Raises THEN RaisedB ELSE row.b,
                                  !.marked = row.marked \/ Raises,
                                  !.nothing = FALSE]
            /\ waived' = waived \cup {o \in mine : o < tail}
            /\ spoiled' = TRUE
    /\ rebuiltAt' = tail
    /\ Down
    /\ UNCHANGED <<head, tail, pin, late, mine, snap, odd>>

\* A silo of an older build rewrites the row and drops b, the mark, and that the leaf held nothing. Not a b that a rebuild has
\* set: that build forgets what the rebuild accepted, as it always did.
OlderSiloDropsB ==
    /\ ~row.marked
    /\ row.b # -1 \/ row.ends # NoMark \/ row.nothing
    /\ up = "down"
    /\ row' = [row EXCEPT !.b = -1, !.ends = NoMark, !.nothing = FALSE]
    /\ odd' = TRUE
    /\ rebuiltAt' = -1
    /\ UNCHANGED <<log, snap, memory, spoiled, faults>>

Stutter == UNCHANGED vars

Next ==
    \/ Write
    \/ OtherLeafWrites
    \/ Trim
    \/ TrimUnderAnEmptyLeaf
    \/ \E t \in 1..HeadAtBirth : LateTrim(t)
    \/ PersistCheckpoint
    \/ \E answered \in BOOLEAN : Save(answered)
    \/ SaveForAnotherPartition
    \/ PublishPin
    \/ ReadOn
    \/ Stop
    \/ FalseSave
    \/ Open
    \/ Read
    \/ ReadFromMemory
    \/ OpeningEnds
    \/ LoseSnapshot
    \/ Rebuild
    \/ OlderSiloDropsB
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
