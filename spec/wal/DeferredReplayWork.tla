------------------------- MODULE DeferredReplayWork -------------------------
(***************************************************************************)
(* What a leaf's replay may defer, and who holds it until it is applied    *)
(* (epic #6938, issue #6964).                                              *)
(*                                                                         *)
(* A tree's log has several partitions. A replay cannot apply a saga's     *)
(* commit or a range delete until it has read every partition: the         *)
(* prepares and the rows they act on may be in another one. It records     *)
(* each of them, and each undecided prepare, in the leaf's row, so that    *)
(* the checkpoint can pass it. A snapshot captured in that state claims    *)
(* the checkpoint and does not hold the effect: the record is then the     *)
(* effect's only other copy. Production dropped it as soon as the effect   *)
(* landed in memory, and an ordinary restart lost an acknowledged commit   *)
(* or undid an acknowledged range delete. The record is also only as       *)
(* durable as the row that holds it: a snapshot that claims past a record  *)
(* no stored row holds loses the effect in a crash.                        *)
(*                                                                         *)
(* One leaf reads two partitions.                                          *)
(* Partition "a" holds a range delete and then a saga's commit, which may  *)
(* arrive at any time; partition "b" holds the saga's prepare and then a   *)
(* row the range delete covers. An effect is the name of the record that   *)
(* caused it. See DeferredReplayWorkRefinement.md for production symbols,  *)
(* detectors and gaps.                                                     *)
(***************************************************************************)
EXTENDS Naturals, Integers, FiniteSets

CONSTANTS
    MaxFaults,        \* Crashes, failed writes, lost replies and overlapped rebuilds the environment may spend.
    StoreKeepsNames   \* FALSE: the snapshot store runs on an older silo, which drops the names.

Parts == {"a", "b"}
Records == {"delete", "commit", "prepare", "set"}
Part(r) == IF r \in {"delete", "commit"} THEN "a" ELSE "b"
Off(r) == IF r \in {"delete", "prepare"} THEN 0 ELSE 1
At(q, o) == CHOOSE r \in Records : Part(r) = q /\ Off(r) = o
Terminals == {"delete", "commit"}
Pos == -1..1
Unknown == {"unknown"}
NoSnapshot == [cov |-> [q \in Parts |-> -1], rows |-> {}, names |-> {}, exists |-> FALSE]
NoSibling == [rows |-> {}, start |-> 0, exists |-> FALSE]

(***************************************************************************)
(* up        the leaf has a live activation.                               *)
(* rp        its read position per partition: the checkpoint it would      *)
(*           persist, and the most a capture may claim.                    *)
(* rows      the effects its rows hold.                                    *)
(* ledger    the records in its row, as this activation holds it.          *)
(* waiting   the records of the ledger it has applied, kept until a        *)
(*           snapshot holds their effect.                                  *)
(* held      the records of the ledger it knows its stored row to hold.    *)
(* claimed   the highest offset per partition a stored snapshot may claim. *)
(* row       the leaf's stored row: its checkpoint and its ledger.         *)
(* snap      the stored snapshot: coverage, rows, and the records it names *)
(*           as missing from them.                                         *)
(* arrived   whether the saga's commit is in the log.                      *)
(* tail      the oldest offset the log still serves, per partition.        *)
(* sib       a sibling leaf born from a division at the capture seam.      *)
(* repeated  a ghost: an activation restored a record its rows held.       *)
(* faults    environment faults spent.                                     *)
(***************************************************************************)
VARIABLES up, rp, rows, ledger, waiting, held, claimed, row, snap, arrived, tail, sib, repeated, faults

memVars == <<up, rp, rows, ledger, waiting, held, claimed>>
vars == <<up, rp, rows, ledger, waiting, held, claimed, row, snap, arrived, tail, sib, repeated, faults>>

TypeOK ==
    /\ up \in BOOLEAN
    /\ rp \in [Parts -> Pos]
    /\ rows \subseteq Records
    /\ ledger \subseteq Records
    /\ waiting \subseteq ledger
    /\ held \subseteq Records
    /\ claimed \in [Parts -> Pos]
    /\ row \in [cp : [Parts -> Pos], ledger : SUBSET Records]
    /\ snap \in [cov : [Parts -> Pos], rows : SUBSET Records, names : (SUBSET Records) \cup {Unknown}, exists : BOOLEAN]
    /\ arrived \in BOOLEAN
    /\ tail \in [Parts -> 0..2]
    /\ sib \in [rows : SUBSET Records, start : Pos, exists : BOOLEAN]
    /\ repeated \in BOOLEAN
    /\ faults \in 0..MaxFaults

Max(x, y) == IF x > y THEN x ELSE y
Min(x, y) == IF x < y THEN x ELSE y
End(q) == IF q = "a" /\ ~arrived THEN 0 ELSE 1
InLog(r) == r # "commit" \/ arrived
ReplayedAll == \A q \in Parts : rp[q] = End(q)
Unapplied == ledger \ waiting

Init ==
    /\ up = TRUE
    /\ rp = [q \in Parts |-> -1]
    /\ rows = {}
    /\ ledger = {}
    /\ waiting = {}
    /\ held = {}
    /\ claimed = [q \in Parts |-> -1]
    /\ row = [cp |-> [q \in Parts |-> -1], ledger |-> {}]
    /\ snap = NoSnapshot
    /\ arrived = FALSE
    /\ tail = [q \in Parts |-> 0]
    /\ sib = NoSibling
    /\ repeated = FALSE
    /\ faults = 0

(***************************************************************************)
(* CommitArrives: the saga commits. The record is durable and acknowledged *)
(* before the leaf hears of it.                                            *)
(***************************************************************************)
CommitArrives ==
    /\ ~arrived
    /\ arrived' = TRUE
    /\ UNCHANGED <<memVars, row, snap, tail, sib, repeated, faults>>

(***************************************************************************)
(* Read(q): the replay reads the next record of a partition. A row lands   *)
(* at once; anything else is recorded, and the read position passes it.    *)
(* Production applies a terminal of the partition it reads last in place,  *)
(* which is a subset of these behaviours.                                  *)
(***************************************************************************)
Read(q) ==
    /\ up
    /\ rp[q] < End(q)
    /\ LET r == At(q, rp[q] + 1)
       IN /\ rows' = IF r = "set" THEN rows \cup {r} ELSE rows
          /\ ledger' = IF r = "set" \/ r \in rows THEN ledger ELSE ledger \cup {r}
    /\ rp' = [rp EXCEPT ![q] = @ + 1]
    /\ UNCHANGED <<up, waiting, held, claimed, row, snap, arrived, tail, sib, repeated, faults>>

(***************************************************************************)
(* The effect of records lands in memory. A record a stored snapshot may   *)
(* claim past stays in the ledger, waiting; any other is struck, because a *)
(* later activation reads it from the log again.                           *)
(***************************************************************************)
Claimed(r) == Off(r) <= claimed[Part(r)]
Keeps(r) == Claimed(r)

Land(effects) ==
    /\ rows' = rows \cup effects
    /\ ledger' = ledger \ {r \in effects : ~Keeps(r)}
    /\ waiting' = waiting \cup {r \in effects \cap ledger : Keeps(r)}

\* The second pass applies a deferred record once every partition is read. A
\* commit lands with its prepare, or finds it already applied.
Drain(r) ==
    /\ up
    /\ ReplayedAll
    /\ r \in Unapplied \cap Terminals
    /\ r = "commit" => "prepare" \in Unapplied \cup rows
    /\ Land(IF r = "commit" THEN {"commit", "prepare"} ELSE {r})
    /\ UNCHANGED <<up, rp, held, claimed, row, snap, arrived, tail, sib, repeated, faults>>

\* The commit reaches a leaf that holds the prepare undecided, or the leaf asks
\* the registry about a prepare that an older store let it restore again.
LiveCommit ==
    /\ up
    /\ arrived
    /\ rp["a"] < 1 \/ "prepare" \in rows
    /\ "prepare" \in Unapplied
    /\ Land({"commit", "prepare"})
    /\ UNCHANGED <<up, rp, held, claimed, row, snap, arrived, tail, sib, repeated, faults>>

(***************************************************************************)
(* PersistRow: an ordinary write of the leaf's row: the checkpoint and the *)
(* ledger together. A write that fails stores nothing, and the activation  *)
(* must not believe that it did.                                           *)
(***************************************************************************)
PersistRow ==
    /\ up
    /\ row # [cp |-> rp, ledger |-> ledger] \/ held # ledger
    /\ row' = [cp |-> rp, ledger |-> ledger]
    /\ held' = ledger
    /\ UNCHANGED <<up, rp, rows, ledger, waiting, claimed, snap, arrived, tail, sib, repeated, faults>>

RowWriteFails ==
    /\ up
    /\ faults < MaxFaults
    /\ row # [cp |-> rp, ledger |-> ledger]
    /\ faults' = faults + 1
    /\ held' = held
    /\ UNCHANGED <<up, rp, rows, ledger, waiting, claimed, row, snap, arrived, tail, sib, repeated>>

(***************************************************************************)
(* Capture: the leaf stores a snapshot. It holds the rows, and claims the  *)
(* read position, but never past an unapplied record that only this        *)
(* activation holds. It names the recorded items it claims past whose      *)
(* effect the rows lack. A store on an older silo drops the names.         *)
(***************************************************************************)
Unstored(q) == {r \in Unapplied \ held : Part(r) = q}
Claim == [q \in Parts |->
    IF Unstored(q) = {} THEN rp[q]
    ELSE Min(rp[q], (CHOOSE o \in 0..1 : (\E r \in Unstored(q) : Off(r) = o)
                                       /\ \A r \in Unstored(q) : Off(r) >= o) - 1)]
Missing == {r \in Unapplied : Off(r) <= Claim[Part(r)]}
Offer == [cov |-> Claim, rows |-> rows, names |-> IF StoreKeepsNames THEN Missing ELSE Unknown, exists |-> TRUE]
Advances == \A q \in Parts : Claim[q] >= snap.cov[q]

\* Worth making when it advances the coverage or a record waits for it.
Capture ==
    /\ up
    /\ Advances
    /\ Claim # snap.cov \/ waiting # {}
    /\ snap' = Offer
    /\ claimed' = [q \in Parts |-> Max(claimed[q], Claim[q])]
    /\ ledger' = ledger \ waiting
    /\ waiting' = {}
    /\ UNCHANGED <<up, rp, rows, held, row, arrived, tail, sib, repeated, faults>>

\* The store keeps the snapshot and the leaf is told that it failed.
CaptureReplyLost ==
    /\ up
    /\ faults < MaxFaults
    /\ Advances
    /\ snap' = Offer
    /\ claimed' = [q \in Parts |-> Max(claimed[q], Claim[q])]
    /\ faults' = faults + 1
    /\ UNCHANGED <<up, rp, rows, ledger, waiting, held, row, arrived, tail, sib, repeated>>

(***************************************************************************)
(* Trim(q): the log is trimmed up to what the stored checkpoint and the    *)
(* stored snapshot both cover: the leaf's pin.                             *)
(***************************************************************************)
Trim(q) ==
    /\ snap.exists
    /\ Min(row.cp[q], snap.cov[q]) + 1 > tail[q]
    /\ tail' = [tail EXCEPT ![q] = Min(row.cp[q], snap.cov[q]) + 1]
    /\ UNCHANGED <<memVars, row, snap, arrived, sib, repeated, faults>>

(***************************************************************************)
(* DivideAtCapture: a capture divides an oversized leaf. The sibling takes *)
(* the row "set" and starts reading partition "a" at the donor's position. *)
(* It waits while a range delete is unapplied: the sibling would start     *)
(* past it.                                                                *)
(***************************************************************************)
MayDivide == "delete" \notin Unapplied

DivideAtCapture ==
    /\ up
    /\ ~sib.exists
    /\ "set" \in rows
    /\ MayDivide
    /\ sib' = [rows |-> rows \cap {"set", "delete"}, start |-> rp["a"], exists |-> TRUE]
    /\ UNCHANGED <<memVars, row, snap, arrived, tail, repeated, faults>>

(***************************************************************************)
(* Crash: the activation ends and its memory is lost. A clean stop is one  *)
(* that follows PersistRow and Capture.                                    *)
(***************************************************************************)
Crash ==
    /\ up
    /\ faults < MaxFaults
    /\ up' = FALSE
    /\ rp' = [q \in Parts |-> -1]
    /\ rows' = {}
    /\ ledger' = {}
    /\ waiting' = {}
    /\ held' = {}
    /\ claimed' = [q \in Parts |-> -1]
    /\ faults' = faults + 1
    /\ UNCHANGED <<row, snap, arrived, tail, sib, repeated>>

(***************************************************************************)
(* Activate: the leaf loads its snapshot and resumes past its coverage. A  *)
(* record above the coverage is read again from the log. One below it is   *)
(* restored only if the snapshot names it; a snapshot whose names are not  *)
(* known restores every one.                                               *)
(***************************************************************************)
Owed(r) == Off(r) <= snap.cov[Part(r)] /\ (snap.names = Unknown \/ r \in snap.names)

Activate ==
    /\ ~up
    /\ up' = TRUE
    /\ rp' = snap.cov
    /\ rows' = snap.rows
    /\ ledger' = {r \in row.ledger : Owed(r)}
    /\ waiting' = {}
    /\ held' = {r \in row.ledger : Owed(r)}
    /\ claimed' = snap.cov
    /\ repeated' = (repeated \/ {r \in row.ledger : Owed(r)} \cap snap.rows # {})
    /\ UNCHANGED <<row, snap, arrived, tail, sib, faults>>

(***************************************************************************)
(* RebuildOverlapped: an operator rebuilds the leaf's projection while a   *)
(* drive runs. The rebuild resets the checkpoint and ends the activation;  *)
(* the drive drops every record it believes the log will serve again. A    *)
(* record the stored snapshot claims past is not one of those.             *)
(***************************************************************************)
KeptByDrive(r) == Off(r) <= claimed[Part(r)]

RebuildOverlapped ==
    /\ up
    /\ faults < MaxFaults
    /\ row' = [cp |-> [q \in Parts |-> -1], ledger |-> {r \in ledger : KeptByDrive(r)}]
    /\ up' = FALSE
    /\ rp' = [q \in Parts |-> -1]
    /\ rows' = {}
    /\ ledger' = {}
    /\ waiting' = {}
    /\ held' = {}
    /\ claimed' = [q \in Parts |-> -1]
    /\ faults' = faults + 1
    /\ UNCHANGED <<snap, arrived, tail, sib, repeated>>

Stutter == UNCHANGED vars

Next ==
    \/ CommitArrives
    \/ \E q \in Parts : Read(q)
    \/ \E r \in Terminals : Drain(r)
    \/ LiveCommit
    \/ PersistRow
    \/ RowWriteFails
    \/ Capture
    \/ CaptureReplyLost
    \/ \E q \in Parts : Trim(q)
    \/ DivideAtCapture
    \/ Crash
    \/ Activate
    \/ RebuildOverlapped
    \/ Stutter

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(CommitArrives)
    /\ \A q \in Parts : WF_vars(Read(q))
    /\ \A r \in Terminals : WF_vars(Drain(r))
    /\ WF_vars(LiveCommit)
    /\ WF_vars(PersistRow)
    /\ WF_vars(Capture)
    /\ WF_vars(Activate)

(***************************************************************************)
(* Safety.                                                                 *)
(***************************************************************************)

\* What an activation starting now would come to hold: the snapshot's rows,
\* what the log still serves past its coverage, and what the row still owes.
Recovered(r) ==
    \/ r \in snap.rows
    \/ /\ Off(r) > snap.cov[Part(r)]
       /\ Off(r) >= tail[Part(r)]
    \/ r \in row.ledger /\ Owed(r)

\* No acknowledged record is lost: each is recoverable, and a commit only
\* together with its prepare.
AcknowledgedWorkRecoverable ==
    \A r \in Records : InLog(r) => Recovered(r)

\* The stored snapshot's names are exactly the records its coverage passes and
\* its rows lack.
SnapshotNamesWhatItLacks ==
    (snap.exists /\ snap.names # Unknown) =>
        snap.names = {r \in Records : Off(r) <= snap.cov[Part(r)]} \ snap.rows

\* A record is never applied to rows that already hold its effect, which may
\* also hold newer ones. With an older store the names are unknown and it can
\* happen: production then keeps only records that are harmless to repeat.
NoRecordAppliedTwice == StoreKeepsNames => ~repeated

\* A row the range delete covers is never live on a sibling that starts past
\* the delete.
SiblingHonorsRangeDelete ==
    (sib.exists /\ "set" \in sib.rows) => ("delete" \in sib.rows \/ Off("delete") > sib.start)

\* The activation serves every record it has read past, once its replay is
\* complete, or still owes it.
ReplayedWorkHeld ==
    (up /\ ReplayedAll) => \A r \in Records : InLog(r) => r \in rows \cup ledger

(***************************************************************************)
(* Liveness.                                                               *)
(***************************************************************************)

\* The ledger drains once the saga is decided: no record stays in the row for
\* ever, so none can hold a slot or grow it.
LedgerEventuallyDrains == <>[](row.ledger = {} /\ {"commit", "delete", "set"} \subseteq rows)

=============================================================================
