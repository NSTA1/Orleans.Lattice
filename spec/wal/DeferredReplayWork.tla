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
(* A replay can also be interrupted after it has applied some of them, and *)
(* run again in the same activation. The second attempt loads the rows     *)
(* from the stored snapshot again, which may be older than what the first  *)
(* one applied. The activation kept its note of what it had applied, so    *)
(* the second attempt skipped those records and the next snapshot struck   *)
(* them: acknowledged values were gone, and a range-deleted row was back.  *)
(* What an activation notes about its rows goes with the rows.             *)
(*                                                                         *)
(* A leaf that opens with a long backlog may skip a partition that holds   *)
(* nothing it could own. A commit is not such a record: it is written once *)
(* for the whole shard. So the leaf may skip its shard's commits only once *)
(* it knows its prepares, and none of them is open (#7005).                *)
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
    MaxFaults,        \* Crashes, failed writes, lost snapshots and replies, interrupted replays and
                      \* overlapped rebuilds the environment may spend.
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
(* forgotten the decision registry no longer knows the saga's outcome.     *)
(* late      a snapshot reported as not kept, which may still land.        *)
(* old       an attempt nobody waits for any more: whether it still runs,  *)
(*           and the read position it holds beside a newer attempt.         *)
(* tail      the oldest offset the log still serves, per partition.        *)
(* sib       a sibling leaf born from a division at the capture seam.      *)
(* repeated  a ghost: an activation restored a record its rows held.       *)
(* faults    environment faults spent.                                     *)
(***************************************************************************)
VARIABLES up, rp, rows, ledger, waiting, held, claimed, row, snap, arrived, forgotten, late, old, tail, sib, repeated, faults

memVars == <<up, rp, rows, ledger, waiting, held, claimed>>
vars == <<up, rp, rows, ledger, waiting, held, claimed, row, snap, arrived, forgotten, late, old, tail, sib, repeated, faults>>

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
    /\ forgotten \in BOOLEAN
    /\ late \in [cov : [Parts -> Pos], rows : SUBSET Records, names : (SUBSET Records) \cup {Unknown}, exists : BOOLEAN]
    /\ old \in [runs : BOOLEAN, at : [Parts -> Pos]]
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

NoOldAttempt == [runs |-> FALSE, at |-> [q \in Parts |-> -1]]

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
    /\ forgotten = FALSE
    /\ late = NoSnapshot
    /\ old = NoOldAttempt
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
    /\ UNCHANGED <<memVars, row, snap, forgotten, late, old, tail, sib, repeated, faults>>

(***************************************************************************)
(* RegistryForgets: the registry prunes the saga's outcome. From then on   *)
(* only the log, the leaf's row and its snapshot can settle the prepare.   *)
(***************************************************************************)
RegistryForgets ==
    /\ arrived
    /\ ~forgotten
    /\ forgotten' = TRUE
    /\ UNCHANGED <<memVars, row, snap, arrived, late, old, tail, sib, repeated, faults>>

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
    /\ UNCHANGED <<up, waiting, held, claimed, row, snap, arrived, forgotten, late, old, tail, sib, repeated, faults>>

(***************************************************************************)
(* SkipCommit: the leaf skips the unread rest of the commit's partition,   *)
(* which holds nothing it owns but the commit. It asks once it has nothing *)
(* left to read in the other partition, and holds no open prepare: neither *)
(* one it has just read nor one its row had stored.                        *)
(***************************************************************************)
NothingOwnedUnread(q) == \A o \in (rp[q] + 1)..End(q) : At(q, o) = "commit"
OpenPrepare == "prepare" \in Unapplied

SkipCommit ==
    /\ up
    /\ rp["a"] < End("a")
    /\ NothingOwnedUnread("a")
    /\ NothingOwnedUnread("b")
    /\ ~OpenPrepare
    /\ rp' = [rp EXCEPT !["a"] = End("a")]
    /\ UNCHANGED <<up, rows, ledger, waiting, held, claimed, row, snap, arrived, forgotten, late, old, tail, sib, repeated, faults>>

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
    /\ UNCHANGED <<up, rp, held, claimed, row, snap, arrived, forgotten, late, old, tail, sib, repeated, faults>>

\* The commit reaches a leaf that holds the prepare undecided, or the leaf asks
\* the registry, which may have forgotten.
LiveCommit ==
    /\ up
    /\ arrived
    /\ ~forgotten
    /\ "prepare" \in Unapplied
    /\ Land({"commit", "prepare"})
    /\ UNCHANGED <<up, rp, held, claimed, row, snap, arrived, forgotten, late, old, tail, sib, repeated, faults>>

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
    /\ UNCHANGED <<up, rp, rows, ledger, waiting, claimed, snap, arrived, forgotten, late, old, tail, sib, repeated, faults>>

RowWriteFails ==
    /\ up
    /\ faults < MaxFaults
    /\ row # [cp |-> rp, ledger |-> ledger]
    /\ faults' = faults + 1
    /\ held' = held
    /\ UNCHANGED <<up, rp, rows, ledger, waiting, claimed, row, snap, arrived, forgotten, late, old, tail, sib, repeated>>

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
    /\ late' = NoSnapshot
    /\ UNCHANGED <<up, rp, rows, held, row, arrived, forgotten, old, tail, sib, repeated, faults>>

\* The store keeps the snapshot and the leaf is told that it failed.
CaptureReplyLost ==
    /\ up
    /\ faults < MaxFaults
    /\ Advances
    /\ snap' = Offer
    /\ claimed' = [q \in Parts |-> Max(claimed[q], Claim[q])]
    /\ faults' = faults + 1
    /\ late' = NoSnapshot
    /\ UNCHANGED <<up, rp, rows, ledger, waiting, held, row, arrived, forgotten, old, tail, sib, repeated>>

\* The store does not keep the snapshot, or not yet: a write that timed out can
\* land later. The leaf cannot tell, so its claim stays noted.
CaptureNotKept ==
    /\ up
    /\ faults < MaxFaults
    /\ Advances
    /\ late' = Offer
    /\ claimed' = [q \in Parts |-> Max(claimed[q], Claim[q])]
    /\ faults' = faults + 1
    /\ UNCHANGED <<up, rp, rows, ledger, waiting, held, row, snap, arrived, forgotten, old, tail, sib, repeated>>

\* The late write lands. The store takes writes in the order they were made, so
\* it lands before the next snapshot or not at all.
LateSnapshotLands ==
    /\ late.exists
    /\ snap' = late
    /\ late' = NoSnapshot
    /\ UNCHANGED <<memVars, row, arrived, forgotten, old, tail, sib, repeated, faults>>

(***************************************************************************)
(* Trim(q): the log is trimmed up to what the stored checkpoint and the    *)
(* stored snapshot both cover: the leaf's pin.                             *)
(***************************************************************************)
Trim(q) ==
    /\ snap.exists
    /\ Min(row.cp[q], snap.cov[q]) + 1 > tail[q]
    /\ tail' = [tail EXCEPT ![q] = Min(row.cp[q], snap.cov[q]) + 1]
    /\ UNCHANGED <<memVars, row, snap, arrived, forgotten, late, old, sib, repeated, faults>>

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
    /\ UNCHANGED <<memVars, row, snap, arrived, forgotten, late, old, tail, repeated, faults>>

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
    /\ late' = NoSnapshot
    /\ old' = NoOldAttempt
    /\ claimed' = [q \in Parts |-> -1]
    /\ faults' = faults + 1
    /\ UNCHANGED <<row, snap, arrived, forgotten, tail, sib, repeated>>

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
    /\ UNCHANGED <<row, snap, arrived, forgotten, late, old, tail, sib, faults>>

(***************************************************************************)
(* GiveUp: the caller of a slow replay stops waiting for it. The replay    *)
(* itself runs on until it notices.                                        *)
(* OldAttemptEnds: it does, and saves the read position it holds. The next *)
(* attempt waits for that, so it is the position of these rows.            *)
(***************************************************************************)
GiveUp ==
    /\ up
    /\ snap.exists
    /\ faults < MaxFaults
    /\ ~old.runs
    /\ old' = [old EXCEPT !.runs = TRUE]
    /\ UNCHANGED <<memVars, row, snap, arrived, forgotten, late, tail, sib, repeated, faults>>

OldAttemptEnds ==
    /\ old.runs
    /\ rp' = [q \in Parts |-> Max(rp[q], old.at[q])]
    /\ old' = NoOldAttempt
    /\ UNCHANGED <<up, rows, ledger, waiting, held, claimed, row, snap, arrived, forgotten, late, tail, sib, repeated, faults>>

(***************************************************************************)
(* AttemptAgain: the replay was interrupted, and runs again in the same    *)
(* activation. The rows are the stored snapshot's again, and so is the     *)
(* read position. A record the snapshot lacks is owed again, whether the   *)
(* first attempt had applied it or not, and one above its coverage is read *)
(* from the log. It stays in the ledger as well if an earlier snapshot was *)
(* offered that claims past it: that one may still land. (Where the loaded *)
(* rows hold its effect already, reading the log again settles it.) An     *)
(* interruption may come at any time here, which production allows only    *)
(* while a replay runs.                                                    *)
(***************************************************************************)
OfferedPast(r) == Off(r) > snap.cov[Part(r)] /\ Claimed(r) /\ r \notin snap.rows

AttemptAgain ==
    /\ up
    /\ snap.exists
    /\ ~old.runs
    /\ faults < MaxFaults
    /\ rp' = snap.cov
    /\ rows' = snap.rows
    /\ ledger' = {r \in ledger : Owed(r) \/ OfferedPast(r)}
    /\ waiting' = {}
    /\ held' = ledger' \cap held
    /\ repeated' = (repeated \/ ledger' \cap snap.rows # {})
    /\ faults' = faults + 1
    /\ UNCHANGED <<up, claimed, row, snap, arrived, forgotten, late, old, tail, sib>>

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
    /\ late' = NoSnapshot
    /\ old' = NoOldAttempt
    /\ claimed' = [q \in Parts |-> -1]
    /\ faults' = faults + 1
    /\ UNCHANGED <<snap, arrived, forgotten, tail, sib, repeated>>

Stutter == UNCHANGED vars

Next ==
    \/ CommitArrives
    \/ RegistryForgets
    \/ \E q \in Parts : Read(q)
    \/ SkipCommit
    \/ \E r \in Terminals : Drain(r)
    \/ LiveCommit
    \/ PersistRow
    \/ RowWriteFails
    \/ Capture
    \/ CaptureReplyLost
    \/ CaptureNotKept
    \/ LateSnapshotLands
    \/ \E q \in Parts : Trim(q)
    \/ DivideAtCapture
    \/ Crash
    \/ Activate
    \/ GiveUp
    \/ OldAttemptEnds
    \/ AttemptAgain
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
\* complete, or still has to apply it. A record it only believes to have applied
\* does not count.
ReplayedWorkHeld ==
    (up /\ ReplayedAll) => \A r \in Records : InLog(r) => r \in rows \cup Unapplied

(***************************************************************************)
(* Liveness.                                                               *)
(***************************************************************************)

\* The ledger drains once the saga is decided: no record stays in the row for
\* ever, so none can hold a slot or grow it. An older store can bring back a
\* prepare whose row the leaf already holds; if the registry has forgotten the
\* saga by then, nothing settles it, and it stays.
LedgerEventuallyDrains ==
    <>[](\/ row.ledger = {} /\ {"commit", "delete", "set"} \subseteq rows
         \/ forgotten /\ ~StoreKeepsNames)

=============================================================================
