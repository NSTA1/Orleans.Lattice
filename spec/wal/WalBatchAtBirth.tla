---- MODULE WalBatchAtBirth ----
EXTENDS Integers

\* A leaf that is born while an atomic batch on one of its keys is undecided (#7091).
\*
\* The batch's prepare is in the log below the position at which the new leaf was born, and no pin of
\* the leaf keeps it there. Everything else the leaf was given is in the log above that position.
\*
\* Such a leaf stores no position to start from. It reads the log from its start as long as it can,
\* because the prepare may be there. It used to refuse for good once the log was trimmed to its pin and it
\* had stored a position below that. The rule:
\*
\* - Its birth stores the batch's name, as before (#7010), and now also the mark: nothing up to the birth
\*   position is its own, so a log that begins no later than just above it is no reason to refuse.
\* - The end of the batch brings the value. The leaf logs it, also if it has found the prepare and has
\*   the value from there. Only then is the commit confirmed.
\* - Its row forgets the batch only when that is done. The witness, which says that the batch has settled the key
\*   here, is stored no sooner either: once the value is logged, or together with it in a snapshot. A read
\*   passes a witnessed key, and an end that is sent again brings it nothing.
\* - If the append fails, both stay as they are. The commit is not confirmed, so its end comes again.
\*
\* A silo of v10.6.0 does not know the second point. While the log still has the prepare, the next
\* opening finds it again, because the leaf reads from the start.
\*
\* One leaf, one key, one batch that commits, one partition. WalBirthPosition has the rest of what decides
\* when a leaf may open. See BatchAtBirthRefinement.md.
CONSTANT MaxOff

Prepare == 1        \* where the batch's prepare is
Birth == 2          \* the new leaf's birth position
Offs == 0..(MaxOff - 1)
Pos == -1..(MaxOff - 1)
Held == [bucket : BOOLEAN, names : BOOLEAN, value : BOOLEAN]

VARIABLES
    head,     \* the offset the log assigns next
    tail,     \* the oldest offset the log still has
    pin,      \* the leaf's pin: the log may be trimmed up to it
    commit,   \* where the batch's commit is in the log, or -1
    values,   \* where the leaf has logged the batch's value
    told,     \* the batch's commit was confirmed for this leaf
    row,      \* the leaf's row: the mark, whether it names the batch, its position, and the stored witness
    snap,     \* the stored snapshot: whether there is one, its claim and what it holds
    up,       \* the leaf: "down", "open" or "refused"
    holds,    \* what it has in memory: the prepare, the batch's name, the value
    rp,       \* its read position
    ended,    \* the end of the batch was brought to this activation, and the value is logged
    safe,     \* the value it has is in the log or a snapshot, so the witness may be stored
    older,    \* ghost: a silo of v10.6.0 has confirmed the commit and has not logged the value
    odd       \* ghost: such a silo has written the row, without the mark and the name

log == <<head, tail, pin, commit, values>>
stored == <<row, snap>>
memory == <<up, holds, rp, ended, safe>>
ghosts == <<told, older, odd>>
vars == <<log, stored, memory, ghosts>>

Max(x, y) == IF x > y THEN x ELSE y
Nothing == [bucket |-> FALSE, names |-> FALSE, value |-> FALSE]

TypeOK ==
    /\ head \in 0..MaxOff
    /\ tail \in 0..MaxOff
    /\ pin \in Pos
    /\ commit \in Pos
    /\ values \subseteq Offs
    /\ told \in BOOLEAN
    /\ row \in [mark : BOOLEAN, names : BOOLEAN, cp : Pos, settled : BOOLEAN]
    /\ snap \in [exists : BOOLEAN, claim : Pos, holds : Held]
    /\ up \in {"down", "open", "refused"}
    /\ holds \in Held
    /\ rp \in Pos
    /\ ended \in BOOLEAN
    /\ safe \in BOOLEAN
    /\ older \in BOOLEAN
    /\ odd \in BOOLEAN

\* What v10.6.0 has lost for good: it confirmed the value from the prepare alone, and that is trimmed.
LostByOlderSilo == older /\ tail > Prepare

\* The leaf opens, whatever was trimmed by its pin.
BatchLeafOpens == up = "refused" => odd

\* A value whose commit was confirmed is there.
ConfirmedValueStays == (up = "open" /\ told) => (holds.value \/ LostByOlderSilo)

\* From the commit on the leaf has the value, or knows that it is missing. A read then waits for it.
OldValueIsNotShown ==
    (up = "open" /\ commit # -1) =>
        (holds.value \/ holds.bucket \/ (holds.names /\ ~row.settled) \/ odd \/ LostByOlderSilo)

Init ==
    /\ head = Birth + 1
    /\ tail = 0
    /\ pin = Birth
    /\ commit = -1
    /\ values = {}
    /\ told = FALSE
    /\ row = [mark |-> TRUE, names |-> TRUE, cp |-> -1, settled |-> FALSE]
    /\ snap = [exists |-> FALSE, claim |-> -1, holds |-> Nothing]
    /\ up = "open"
    /\ holds = [Nothing EXCEPT !.names = TRUE]
    /\ rp = Birth
    /\ ended = FALSE
    /\ safe = FALSE
    /\ older = FALSE
    /\ odd = FALSE

---------------------------------------------------------------------------
\* What a leaf that holds was makes of the log above start, up to the offset to.
AfterReading(start, to, was) ==
    LET left == {o \in Offs : o > start /\ o <= to /\ o >= tail}
        bucket == was.bucket \/ Prepare \in left
    IN IF values \cap left # {} \/ (bucket /\ commit \in left)
       THEN [Nothing EXCEPT !.value = TRUE]
       ELSE [was EXCEPT !.bucket = bucket]

\* Whether it reads the logged value on the way.
ReadsValue(start, to) == \E o \in values : o > start /\ o <= to /\ o >= tail

Trim ==
    /\ tail <= pin
    /\ tail' = tail + 1
    /\ UNCHANGED <<head, pin, commit, values, stored, memory, ghosts>>

\* The batch is decided, and the shard logs that.
Commit ==
    /\ commit = -1
    /\ head < MaxOff
    /\ commit' = head
    /\ head' = head + 1
    /\ UNCHANGED <<tail, pin, values, stored, memory, ghosts>>

\* The end of the batch reaches the leaf with the value. It is confirmed once the leaf has logged that.
Deliver ==
    /\ up = "open"
    /\ commit # -1
    /\ ~told
    /\ head < MaxOff
    /\ values' = values \cup {head}
    /\ head' = head + 1
    /\ rp' = head
    /\ holds' = [Nothing EXCEPT !.value = TRUE]
    /\ ended' = TRUE
    /\ safe' = TRUE
    /\ told' = TRUE
    /\ UNCHANGED <<tail, pin, commit, stored, up, older, odd>>

\* The same, but the append fails. A leaf that had the prepare has the value from it from now on.
DeliverFails ==
    /\ up = "open"
    /\ commit # -1
    /\ ~told
    /\ holds.bucket
    /\ holds' = [Nothing EXCEPT !.value = TRUE]
    /\ UNCHANGED <<log, stored, up, rp, ended, safe, ghosts>>

\* The end comes to a leaf whose stored witness says that it has settled the key: it brings nothing, and is confirmed.
DeliverDropped ==
    /\ up = "open"
    /\ commit # -1
    /\ ~told
    /\ row.settled
    /\ told' = TRUE
    /\ UNCHANGED <<log, stored, memory, older, odd>>

StoreRow ==
    /\ up = "open"
    /\ row' = [row EXCEPT !.cp = Max(row.cp, rp),
                          !.settled = row.settled \/ (holds.value /\ safe),
                          !.names = row.names /\ ~ended]
    /\ UNCHANGED <<log, snap, memory, ghosts>>

Save ==
    /\ up = "open"
    /\ snap' = [exists |-> TRUE, claim |-> rp, holds |-> holds]
    /\ safe' = (safe \/ holds.value)
    /\ UNCHANGED <<log, row, up, holds, rp, ended, ghosts>>

PublishPin ==
    /\ up = "open"
    /\ snap.exists
    /\ pin' = Max(pin, snap.claim)
    /\ UNCHANGED <<head, tail, commit, values, stored, memory, ghosts>>

ReadOn ==
    /\ up = "open"
    /\ rp + 1 < head
    /\ holds' = AfterReading(rp, head - 1, holds)
    /\ rp' = head - 1
    /\ safe' = (safe \/ ReadsValue(rp, head - 1))
    /\ UNCHANGED <<log, stored, up, ended, ghosts>>

Stop ==
    /\ up # "down"
    /\ up' = "down"
    /\ holds' = Nothing
    /\ rp' = -1
    /\ safe' = FALSE
    /\ ended' = FALSE
    /\ UNCHANGED <<log, stored, ghosts>>

---------------------------------------------------------------------------
\* A leaf without a snapshot reads from the start of the log, and its row tells what was once there.
StartAt == snap.claim
OpensWith == IF snap.exists THEN snap.holds ELSE [Nothing EXCEPT !.names = row.names]
Needs == IF snap.exists THEN snap.claim ELSE row.cp
OnlyOlderGone == row.mark /\ tail <= Birth + 1
Refuses == Needs >= 0 /\ tail > Needs + 1 /\ ~OnlyOlderGone

Open ==
    /\ up = "down"
    /\ IF Refuses
       THEN up' = "refused" /\ UNCHANGED <<holds, rp, safe>>
       ELSE /\ up' = "open"
            /\ holds' = AfterReading(StartAt, head - 1, OpensWith)
            /\ rp' = head - 1
            /\ safe' = (OpensWith.value \/ ReadsValue(StartAt, head - 1))
    /\ UNCHANGED <<log, stored, ended, ghosts>>

\* The opening breaks off after it has stored a snapshot or its row on the way.
OpeningStopsHalfWay(to, saves) ==
    /\ up = "down"
    /\ ~Refuses
    /\ to > StartAt
    /\ to < head - 1
    /\ IF saves
       THEN /\ snap' = [exists |-> TRUE, claim |-> to, holds |-> AfterReading(StartAt, to, OpensWith)]
            /\ UNCHANGED row
       ELSE /\ row' = [row EXCEPT !.cp = Max(row.cp, to),
                                  !.settled = row.settled \/ OpensWith.value \/ ReadsValue(StartAt, to)]
            /\ UNCHANGED snap
    /\ UNCHANGED <<log, memory, ghosts>>

\* A silo of v10.6.0 opens the leaf, finds the prepare in the log, takes the value from there when the
\* commit comes, and stops before it has stored anything.
OlderSiloDelivers ==
    /\ up = "down"
    /\ commit # -1
    /\ ~told
    /\ AfterReading(snap.claim, Birth, OpensWith).bucket
    /\ told' = TRUE
    /\ older' = TRUE
    /\ UNCHANGED <<log, stored, memory, odd>>

OlderSiloWritesRow ==
    /\ up = "down"
    /\ row.mark \/ row.names
    /\ row' = [row EXCEPT !.mark = FALSE, !.names = FALSE]
    /\ odd' = TRUE
    /\ UNCHANGED <<log, snap, memory, told, older>>

Stutter == UNCHANGED vars

Next ==
    \/ Trim
    \/ Commit
    \/ Deliver
    \/ DeliverFails
    \/ DeliverDropped
    \/ StoreRow
    \/ Save
    \/ PublishPin
    \/ ReadOn
    \/ Stop
    \/ Open
    \/ \E to \in Offs, saves \in BOOLEAN : OpeningStopsHalfWay(to, saves)
    \/ OlderSiloDelivers
    \/ OlderSiloWritesRow
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
