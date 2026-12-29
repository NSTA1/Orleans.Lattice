---- MODULE WalWaitingValue ----
EXTENDS Integers

\* A batch's plain value waits on a key, and the key moves on to a new leaf (#7131).
\*
\* The new leaf reads the log from before its birth, and meets the prepares of changes that were over long ago. Their ends may be trimmed.
\* What they had added is in the row it was given, or has been replaced since. If it takes such a change in again, an old amount can come
\* back. So the leaf that divides says what is over, in two ways: a position up to which every prepare is, and by name what is over above that.
\*
\* But the waiting value needs some of them. When its batch ends, it replaces a row with a newer stamp only if the leaf knows that all in there was
\* prepared before it. If the leaf has passed one of those changes over, it takes the row for newer, and the value is lost though it is confirmed.
\*
\* The rule: a change that is over is needed as long as the row holds it with a stamp above the waiting value's prepare. The birth names those
\* apart. They are left out of both ways, and the new leaf takes them in again. That adds nothing, since the row has them. A change that something
\* has replaced is not needed, whatever its stamp was.
\*
\* If they are too many for the new leaf's row, or a silo of v10.6.0 writes the row and drops what the birth said, the leaf takes in all it
\* finds. An old amount can come back then, as on v10.6.0. The waiting value is never lost.
\*
\* The leaf that divides can have opened from a snapshot. It reads no prepare again that the snapshot claims, so the snapshot names what is needed, and
\* the leaf keeps that for as long as it is.
\*
\* One key, one value, one plain write, and the last of its divisions. A delete by a batch counts as a value. The leaf that divides was born by a
\* division too; the first one has the row's own notes. WalBatchAtBirth has the leaf that is born beside a batch. See WaitingValueRefinement.md.
CONSTANTS
    Changes,    \* the batches that change the key as a counter, set or map
    MaxClock

Value == 0      \* the batch that writes the key as a plain value
Written == -1   \* a plain write of the key without a batch
Batches == {Value} \cup Changes
Stamps == 0..MaxClock

VARIABLES
    clock,      \* the last stamp given
    prepared,   \* the stamp of each batch's prepare, or 0. The log has them in this order
    outcome,    \* how each batch ended, or that it has not
    heldAt,     \* how new the row was once it had the change
    writtenAt,  \* the stamp of the plain write, or 0
    row,        \* what the dividing leaf holds
    known,      \* the changes that leaf knows to be over, with the stamp in heldAt
    claimed,    \* the log up to where its last snapshot claims. It reads on from there
    right,      \* ghost: what the key has to hold
    born,       \* the key has moved to the new leaf
    atBirth,    \* what the row held then
    waits,      \* the value's batch was open then
    position,   \* the birth: every prepare up to here is over, but for those named
    named,      \* the birth: what is over above it
    needed,     \* the birth: what is over and to be taken in all the same
    forgot      \* the new leaf knows nothing of that: too many names, or a silo of v10.6.0 has written its row

leaf == <<clock, prepared, outcome, heldAt, writtenAt, row, known, claimed>>
birth == <<born, atBirth, waits>>
says == <<position, named, needed, forgot>>
vars == <<leaf, right, birth, says>>

TypeOK ==
    /\ clock \in Stamps
    /\ prepared \in [Batches -> Stamps]
    /\ outcome \in [Batches -> {"open", "committed", "aborted"}]
    /\ heldAt \in [Changes -> Stamps]
    /\ writtenAt \in Stamps
    /\ row \subseteq Batches \cup {Written}
    /\ known \subseteq Changes
    /\ claimed \in Stamps
    /\ right \subseteq Batches \cup {Written}
    /\ born \in BOOLEAN
    /\ atBirth \subseteq Batches \cup {Written}
    /\ waits \in BOOLEAN
    /\ position \in Stamps
    /\ named \subseteq Changes
    /\ needed \subseteq Changes
    /\ forgot \in BOOLEAN

Open(b) == prepared[b] > 0 /\ outcome[b] = "open"
Over(c) == outcome[c] = "committed"

\* What is left of a row once the value has replaced it: what was prepared after the value stays on top.
Replaced(held) == {Value} \cup {c \in held \cap Changes : prepared[c] > prepared[Value]}

---------------------------------------------------------------------------
\* What the new leaf makes of the log.
PassesOver(c) == (prepared[c] <= position /\ c \notin needed) \/ c \in named
TakesIn == {c \in Changes : prepared[c] > 0 /\ ~PassesOver(c)}
MadeRowNewer == {c \in atBirth \cap Changes : heldAt[c] > prepared[Value]}

Shown ==
    LET held == atBirth \cup {c \in TakesIn : Over(c)}
    IN IF waits /\ outcome[Value] = "committed" /\ writtenAt <= prepared[Value] /\ MadeRowNewer \subseteq TakesIn
       THEN Replaced(held)
       ELSE held

\* Every opening shows this again, so it holds for a leaf that opens at any time.
NothingIsLost == born => right \subseteq Shown
NoOldChangeComesBack == (born /\ ~forgot) => Shown \subseteq right

Init ==
    /\ clock = 0
    /\ prepared = [b \in Batches |-> 0]
    /\ outcome = [b \in Batches |-> "open"]
    /\ heldAt = [c \in Changes |-> 0]
    /\ writtenAt = 0
    /\ row = {}
    /\ known = {}
    /\ claimed = 0
    /\ right = {}
    /\ born = FALSE
    /\ atBirth = {}
    /\ waits = FALSE
    /\ position = 0
    /\ named = {}
    /\ needed = {}
    /\ forgot = FALSE

---------------------------------------------------------------------------
Prepare(b) ==
    /\ ~born
    /\ clock < MaxClock
    /\ prepared[b] = 0
    /\ clock' = clock + 1
    /\ prepared' = [prepared EXCEPT ![b] = clock + 1]
    /\ UNCHANGED <<outcome, heldAt, writtenAt, row, known, claimed, right, birth, says>>

\* A change is confirmed. It is added to what the row holds, which gets a new stamp.
EndChange(c) ==
    /\ ~born
    /\ clock < MaxClock
    /\ Open(c)
    /\ clock' = clock + 1
    /\ outcome' = [outcome EXCEPT ![c] = "committed"]
    /\ heldAt' = [heldAt EXCEPT ![c] = clock + 1]
    /\ row' = row \cup {c}
    /\ known' = known \cup {c}
    /\ right' = right \cup {c}
    /\ UNCHANGED <<prepared, writtenAt, claimed, birth, says>>

WritePlain ==
    /\ ~born
    /\ clock < MaxClock
    /\ writtenAt = 0
    /\ clock' = clock + 1
    /\ writtenAt' = clock + 1
    /\ row' = {Written}
    /\ right' = {Written}
    /\ UNCHANGED <<prepared, outcome, heldAt, known, claimed, birth, says>>

\* The value's batch ends, before the key moves or after.
EndValue(commits) ==
    /\ Open(Value)
    /\ outcome' = [outcome EXCEPT ![Value] = IF commits THEN "committed" ELSE "aborted"]
    /\ LET replaces == commits /\ writtenAt <= prepared[Value]
       IN /\ row' = IF replaces /\ ~born THEN Replaced(row) ELSE row
          /\ right' = IF replaces THEN Replaced(right) ELSE right
    /\ UNCHANGED <<clock, prepared, heldAt, writtenAt, known, claimed, birth, says>>

IsNeeded(c) == Open(Value) /\ Over(c) /\ c \in row /\ heldAt[c] > prepared[Value]

\* The dividing leaf stores a snapshot and opens from it. Of what is over it meets the prepares above the claim again.
OpenFromSnapshot(upTo) ==
    /\ ~born
    /\ claimed <= upTo
    /\ upTo <= clock
    /\ claimed' = upTo
    /\ known' = {c \in known : prepared[c] > upTo \/ IsNeeded(c)}
    /\ UNCHANGED <<clock, prepared, outcome, heldAt, writtenAt, row, right, birth, says>>

\* The key moves. The position can be anything that the dividing leaf has read: the batches that are open are named with it.
Move(upTo) ==
    /\ ~born
    /\ claimed <= upTo
    /\ upTo <= clock
    /\ born' = TRUE
    /\ atBirth' = row
    /\ waits' = Open(Value)
    /\ position' = upTo
    /\ needed' = {c \in known : IsNeeded(c)} \cup {c \in Changes : Open(c)}
    /\ named' = {c \in known : prepared[c] > upTo /\ ~IsNeeded(c)}
    /\ UNCHANGED <<leaf, right, forgot>>

\* The same, with more needed changes than the new leaf's row has room for. The birth says nothing of the key's part of the log then.
MoveWithTooMany(upTo) ==
    /\ ~born
    /\ upTo <= clock
    /\ \E c \in Changes : IsNeeded(c)
    /\ born' = TRUE
    /\ atBirth' = row
    /\ waits' = Open(Value)
    /\ position' = 0
    /\ needed' = {}
    /\ named' = {}
    /\ forgot' = TRUE
    /\ UNCHANGED <<leaf, right>>

\* A silo of v10.6.0 writes the new leaf's row, and drops all that it does not know.
OlderSiloWritesRow ==
    /\ born
    /\ ~forgot
    /\ position' = 0
    /\ needed' = {}
    /\ named' = {}
    /\ forgot' = TRUE
    /\ UNCHANGED <<leaf, right, birth>>

Stutter == UNCHANGED vars

Next ==
    \/ \E b \in Batches : Prepare(b)
    \/ \E c \in Changes : EndChange(c)
    \/ WritePlain
    \/ \E commits \in BOOLEAN : EndValue(commits)
    \/ \E upTo \in Stamps : OpenFromSnapshot(upTo)
    \/ \E upTo \in Stamps : Move(upTo)
    \/ \E upTo \in Stamps : MoveWithTooMany(upTo)
    \/ OlderSiloWritesRow
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
