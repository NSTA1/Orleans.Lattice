---- MODULE ShardOwnershipAdmission ----
EXTENDS Integers, FiniteSets

\* An atomic batch that writes a key while a shard fold moves it back onto a shard that
\* gave it away before (#6987).
\*
\* Such a survivor holds the key's slot sealed, and its write gate refused the prepares that
\* the fold's donor forwards. Every batch on a moving key then failed until the fold ended.
\*
\* The rule. Before the donor starts to mirror, the coordinator has the survivor admit the
\* fold: it stores the fold's number. While that admission stands, the survivor accepts a
\* prepare that this fold's donor forwards into the sealed slot, and does not forward it
\* again. The prepare names the fold, because one of an earlier fold may still be on its way.
\* A donor on an older build names none, and is refused. So is a prepare without its original
\* stamp, because a value that is stored from it is not marked as one that came from elsewhere. The reclaim that lifts
\* the seal clears the admission in the same write. A fold that is given up clears it last. A
\* forwarded prepare may arrive at any time, also after the slot has moved on to a third
\* shard. The survivor looks at the admission again once it has stored the prepare. If it is
\* gone and the slot has moved on, the prepare goes there too.
\*
\* One key, three shards. A batch sets or deletes the key together with keys the model does
\* not show. See RefinementAdmission.md.
CONSTANTS MaxMoves, MaxFaults,
          Stamped,    \* the batch's prepares carry their original stamp
          WasDeleted  \* also start with a key that has been deleted

Shards == 1..3

VARIABLES
    owner,    \* the shard the routing map gives the slot to
    used,     \* the shards that exist
    retired,  \* donors of finished folds
    sealed,   \* per shard: the shard it gave the slot to, or 0
    adm,      \* per shard: the number of the fold it has admitted, or 0
    left,     \* shards whose admission an older coordinator left behind
    phase,    \* the open migration: "idle"; "admitted", "open", "swept", "frozen",
              \* "reclaimed", "flipped"; "sealing" and "cleared" while it is given up
    kind,     \* "split" or "fold"
    src, dst, \* its source and its destination
    moves,    \* migrations started
    named,    \* the donor knows the fold's number, and sends it
    row,      \* per shard: the key's row, a stamp and whether it is live; stamp 0 is no row
    pend,     \* per shard: the batch's prepare
    term,     \* per shard: it has applied the batch's outcome
    sg,       \* the batch: "idle", "exec", "committed", "aborted"; "done" and "gone"
              \* once the outcome is everywhere
    bdel,     \* the batch deletes the key
    bare,     \* shards that took a prepare without one from a running fold into a sealed slot.
              \* The rule allows none. The row it leaves has no mark
    prepped,  \* its prepare has been acknowledged
    msg,      \* the forwarded prepare on its way: to a shard, for which migration, past the
              \* gate or not, the shards that hold it
    lost,     \* a leaf has lost a prepare it had stored
    told,     \* the shards the outcome has reached
    plan,     \* the shards the batch tells, and those it sends the key's value
    later,    \* the later write or delete has happened
    latest,   \* the newest version acknowledged to a client
    faults    \* environment faults spent

place == <<owner, used, retired, sealed>>
fold == <<adm, left>>
move == <<phase, kind, src, dst, moves, named>>
data == <<row, pend, term>>
batch == <<sg, bdel, bare, prepped, msg, lost, told, plan>>
client == <<later, latest>>
vars == <<place, fold, move, data, batch, client, faults>>

None == [at |-> 0, live |-> FALSE]
Unnamed == MaxMoves + 1
NoMsg == [to |-> 0, op |-> 0, passed |-> FALSE, seen |-> {}]
Batch == [at |-> 4, live |-> ~bdel]
Newer(a, b) == IF a.at >= b.at THEN a ELSE b

---------------------------------------------------------------------------
\* The source mirrors to the destination until it is frozen, or its record is cleared.
Mirroring == phase \in {"open", "swept", "sealing"}
Frozen(s) == s = src /\ phase \in {"frozen", "reclaimed", "flipped"}
Given(s) == IF s = src /\ (Mirroring \/ Frozen(s)) THEN dst ELSE sealed[s]

\* The migration for which a shard forwards, or 0 if it only passes on what came late.
ForMove(s) ==
    IF s = src /\ (Mirroring \/ Frozen(s))
    THEN IF kind = "fold" /\ ~named THEN Unnamed ELSE moves
    ELSE 0

\* A shard's write gate. A sealed slot takes nothing but a prepare that a donor forwards
\* for the fold that is admitted. A plain write names none: op is 0.
Gate(s, op) == ~Frozen(s) /\ (sealed[s] = 0 \/ (op # 0 /\ adm[s] = op /\ Stamped))

\* What a reader gets from a shard: the batch, once it is decided, or the row.
View(s) == IF pend[s] /\ ~term[s] /\ sg \in {"committed", "done"} THEN Newer(row[s], Batch) ELSE row[s]

\* The final drain. A live row of the survivor gets a tombstone just above it if the frozen
\* donor holds the key not at all, because compaction has removed its tombstone, or as a
\* tombstone no newer than the row (#5130, #6991). The row must be old, older than an
\* undecided batch: a young one is a value that the batch has just committed, and the donor
\* had lost its prepare. But a row in a sealed slot goes at any age if it is not marked: the
\* survivor wrote it itself, as the owner. A prepare on the donor protects only a row that may
\* be its own value: one whose tombstone would not be below the prepare. Without its original
\* stamp that cannot be told, and it protects every row. A newer tombstone is brought over.
Old(r) == r.at # Batch.at \/ sg = "done" \/ (dst \in bare /\ sealed[dst] # 0)
DonorDeleted ==
    /\ pend[src] => Stamped /\ row[dst].at + 1 < Batch.at
    /\ ~row[src].live
    /\ row[src].at <= row[dst].at
Drained ==
    IF kind = "fold" /\ DonorDeleted /\ row[dst].live /\ Old(row[dst])
    THEN [at |-> row[dst].at + 1, live |-> FALSE]
    ELSE Newer(row[dst], row[src])

\* What a fresh reader is told. One that meets a frozen owner tries again after the move.
Shown ==
    IF ~Frozen(owner) THEN View(owner)
    ELSE IF phase = "frozen" /\ ~(pend[dst] /\ ~term[dst] /\ sg \in {"committed", "done"}) THEN Drained
    ELSE IF phase = "frozen" THEN Newer(Drained, Batch)
    ELSE View(dst)

\* The shards the batch's outcome must reach: the owner, those with a prepare, and every
\* shard one of them gave the slot to.
Step(S) == (S \cup {Given(s) : s \in S}) \ {0}
Targets == Step(Step(Step({owner} \cup told \cup {s \in Shards : pend[s]})))

\* A shard is sent the batch's value as a fallback if it owns the slot, or the slot is being
\* passed on to it, starting from the owner.
Receivers == Step(Step({owner}))

\* A shard that is sent the value names the shard its slot goes to, if it is frozen for a
\* migration or has given the slot away. The batch sends the value there, once per shard.
Names(s) == IF Frozen(s) THEN dst ELSE sealed[s]

---------------------------------------------------------------------------
TypeOK ==
    /\ owner \in Shards
    /\ used \subseteq Shards
    /\ retired \subseteq used
    /\ sealed \in [Shards -> 0..3]
    /\ adm \in [Shards -> 0..MaxMoves]
    /\ left \subseteq Shards
    /\ phase \in {"idle", "admitted", "open", "swept", "frozen", "reclaimed", "flipped", "sealing", "cleared"}
    /\ kind \in {"split", "fold"}
    /\ src \in Shards
    /\ dst \in Shards
    /\ moves \in 0..MaxMoves
    /\ named \in BOOLEAN
    /\ row \in [Shards -> [at : 0..7, live : BOOLEAN]]
    /\ pend \in [Shards -> BOOLEAN]
    /\ term \in [Shards -> BOOLEAN]
    /\ sg \in {"idle", "exec", "committed", "aborted", "done", "gone"}
    /\ bdel \in BOOLEAN
    /\ bare \subseteq Shards
    /\ prepped \in BOOLEAN
    /\ msg \in [to : 0..3, op : 0..Unnamed, passed : BOOLEAN, seen : SUBSET Shards]
    /\ lost \in BOOLEAN
    /\ told \subseteq Shards
    /\ plan \in [to : SUBSET Shards, val : SUBSET Shards]
    /\ later \in BOOLEAN
    /\ latest \in [at : 0..6, live : BOOLEAN]
    /\ faults \in 0..MaxFaults

\* A running fold never refuses a prepare with its original stamp that its donor forwards by
\* name, or that its first step copies, unless there was a fault: the survivor may have lost the admission.
RunningFoldAccepts ==
    (faults = 0 /\ Stamped /\ kind = "fold" /\ phase \in {"open", "swept"}
        /\ ((msg.to = dst /\ msg.op = moves /\ ~msg.passed) \/ (phase = "open" /\ pend[src])))
    => Gate(dst, moves)

\* From its decision on, a committed batch is seen on the key, unless a leaf has lost the
\* prepare. The batch's other keys are seen from then on, so anything else is a torn batch.
CommittedBatchSeen == (sg = "committed" /\ ~lost /\ ~later) => Shown.at >= Batch.at

\* The newest acknowledged version is what the owner shows, for good. An older tombstone may
\* stand for a newer one that compaction has removed.
AcknowledgedKept ==
    \/ Shown.at > latest.at
    \/ Shown.at = latest.at /\ Shown.live = latest.live
    \/ ~latest.live /\ ~Shown.live

\* A shard that neither owns the slot nor is being given it shows nothing of the key.
NothingLeftInView ==
    \A s \in Shards \ {owner} :
        (sealed[s] = 0 /\ ~(phase # "idle" /\ s \in {src, dst})) => ~row[s].live /\ ~pend[s]

\* No admission outlives its fold, but for one that an older coordinator left.
AdmissionEnds == phase = "idle" => \A s \in Shards : adm[s] # 0 => s \in left

MoveEnds == phase # "idle" ~> phase = "idle"
BatchEnds == sg = "exec" ~> sg \in {"done", "gone"}

---------------------------------------------------------------------------
\* The slot starts on shard 2. Shard 1 gave it away, or never had it. The key is there, or
\* it never was, or it has been deleted since shard 1 gave it away. Shard 1 then still has
\* the old row behind its seal. Shard 2 has nothing any more, or a tombstone that an earlier
\* fold put over a row older than that one (#6991). A batch without original stamps does not
\* meet a deleted key here: see the deliberate gaps in RefinementAdmission.md.
Init ==
    /\ owner = 2
    /\ used = {1, 2}
    /\ retired = {}
    /\ bare = {}
    /\ \E gave \in BOOLEAN, was \in {"never", "there"} \cup (IF WasDeleted THEN {"deleted"} ELSE {}), covered \in BOOLEAN :
          /\ was = "deleted" => gave
          /\ covered => was = "deleted"
          /\ latest = CASE was = "never" -> None
                        [] was = "there" -> [at |-> 2, live |-> TRUE]
                        [] OTHER -> [at |-> 3, live |-> FALSE]
          /\ sealed = [s \in Shards |-> IF gave /\ s = 1 THEN 2 ELSE 0]
          /\ row = [s \in Shards |->
                       IF (s = 1 /\ gave /\ was # "never") \/ (s = 2 /\ was = "there") THEN [at |-> 2, live |-> TRUE]
                       ELSE IF s = 2 /\ covered THEN [at |-> 1, live |-> FALSE]
                       ELSE None]
    /\ adm = [s \in Shards |-> 0]
    /\ left = {}
    /\ phase = "idle"
    /\ kind = "split"
    /\ src = 1
    /\ dst = 1
    /\ moves = 0
    /\ named = TRUE
    /\ pend = [s \in Shards |-> FALSE]
    /\ term = [s \in Shards |-> FALSE]
    /\ sg = "idle"
    /\ bdel \in BOOLEAN
    /\ prepped = FALSE
    /\ msg = NoMsg
    /\ lost = FALSE
    /\ told = {}
    /\ plan = [to |-> {}, val |-> {}]
    /\ later = FALSE
    /\ faults = 0

---------------------------------------------------------------------------
\* Migrations.

\* A fold joins neighbours: no shard that is still in the map lies between the two. Shards
\* are numbered in the order they are made, and a retired number does not come back.
Neighbours(a, b) == \A x \in used \ retired : ~(a < x /\ x < b) /\ ~(b < x /\ x < a)

\* The coordinator has the survivor store the fold's number. A new one replaces an old one.
FoldAdmit(d) ==
    /\ phase = "idle"
    /\ moves < MaxMoves
    /\ d \in used \ (retired \cup {owner})
    /\ Neighbours(owner, d)
    /\ phase' = "admitted"
    /\ kind' = "fold"
    /\ src' = owner
    /\ dst' = d
    /\ moves' = moves + 1
    /\ named' = TRUE
    /\ adm' = [adm EXCEPT ![d] = moves + 1]
    /\ left' = left \ {d}
    /\ UNCHANGED <<place, data, batch, client, faults>>

\* The donor starts to mirror.
FoldOpen ==
    /\ phase = "admitted"
    /\ phase' = "open"
    /\ UNCHANGED <<place, fold, kind, src, dst, moves, named, data, batch, client, faults>>

\* The donor's silo goes back to an older build, which drops the fold's number and sends
\* none, or a newer one is told it again. The donor may have been on the older build before.
DonorBuildChanges ==
    /\ kind = "fold"
    /\ phase \in {"admitted", "open", "swept"}
    /\ named' = ~named
    /\ UNCHANGED <<place, fold, phase, kind, src, dst, moves, data, batch, client, faults>>

\* The survivor's silo goes back to an older build, which drops the admission. The
\* coordinator repeats it before each step of its copy.
SurvivorBuildChanges ==
    /\ kind = "fold"
    /\ phase \in {"admitted", "open", "swept"}
    /\ adm[dst] # 0 => faults < MaxFaults
    /\ faults' = IF adm[dst] # 0 THEN faults + 1 ELSE faults
    /\ adm' = [adm EXCEPT ![dst] = IF @ # 0 THEN 0 ELSE moves]
    /\ UNCHANGED <<place, left, move, data, batch, client>>

\* The slot moves on to a new shard.
SplitOpen(d) ==
    /\ phase = "idle"
    /\ moves < MaxMoves
    /\ d \notin used
    /\ used' = used \cup {d}
    /\ phase' = "open"
    /\ kind' = "split"
    /\ src' = owner
    /\ dst' = d
    /\ moves' = moves + 1
    /\ named' = TRUE
    /\ UNCHANGED <<owner, retired, sealed, fold, data, batch, client, faults>>

\* The first step of the copy: a prepare that was there before the donor mirrored. The gate
\* must take it. A decided batch is settled at the destination instead.
Sweep ==
    /\ phase = "open"
    /\ phase' = "swept"
    /\ IF ~pend[src] THEN UNCHANGED <<data, msg, faults>>
       ELSE IF sg \in {"idle", "exec"}
            THEN /\ Gate(dst, moves)
                 /\ pend' = [pend EXCEPT ![dst] = TRUE]
                 \* A call of a copy that was given up and repeated may still be on its way.
                 /\ \E late \in BOOLEAN :
                       /\ late => prepped /\ msg = NoMsg /\ faults < MaxFaults
                       /\ faults' = IF late THEN faults + 1 ELSE faults
                       /\ msg' = IF late THEN [to |-> dst, op |-> moves, passed |-> FALSE, seen |-> {src}] ELSE msg
                 /\ UNCHANGED <<row, term>>
            ELSE /\ row' = IF sg \in {"aborted", "gone"} THEN row ELSE [row EXCEPT ![dst] = Newer(@, Batch)]
                 /\ pend' = [pend EXCEPT ![dst] = FALSE]
                 /\ term' = [term EXCEPT ![dst] = TRUE]
                 /\ UNCHANGED <<msg, faults>>
    /\ UNCHANGED <<place, fold, kind, src, dst, moves, named, sg, bdel, bare, prepped, lost, told, plan, client>>

Freeze ==
    /\ phase = "swept"
    /\ phase' = "frozen"
    /\ UNCHANGED <<place, fold, kind, src, dst, moves, named, data, batch, client, faults>>

\* The final drain. Then the survivor lifts its seal and clears the admission in one write.
Reclaim ==
    /\ phase = "frozen"
    /\ phase' = "reclaimed"
    /\ row' = [row EXCEPT ![dst] = Drained]
    /\ sealed' = [sealed EXCEPT ![dst] = 0]
    /\ adm' = [adm EXCEPT ![dst] = 0]
    /\ left' = left \ {dst}
    /\ UNCHANGED <<owner, used, retired, kind, src, dst, moves, named, pend, term, batch, client, faults>>

\* The routing map changes.
Flip ==
    /\ phase = "reclaimed"
    /\ phase' = "flipped"
    /\ owner' = dst
    /\ UNCHANGED <<used, retired, sealed, fold, kind, src, dst, moves, named, data, batch, client, faults>>

\* One more copy takes what came after the last one. Then the source records what it gave
\* away. A fold's donor is retired, and its storage is released unless a prepare is in it.
Finish ==
    /\ phase = "flipped"
    /\ phase' = "idle"
    /\ sealed' = [sealed EXCEPT ![src] = dst]
    /\ retired' = IF kind = "fold" THEN retired \cup {src} ELSE retired
    /\ row' = [row EXCEPT ![dst] = Newer(@, row[src]),
                          ![src] = IF kind = "fold" /\ ~pend[src] THEN None ELSE @]
    /\ UNCHANGED <<owner, used, fold, kind, src, dst, moves, named, pend, term, batch, client, faults>>

\* A fold is given up before the donor is frozen, in three writes: the survivor seals what it
\* was given, the donor's record goes, the admission goes.
GiveUp ==
    /\ kind = "fold"
    /\ phase \in {"open", "swept"}
    /\ phase' = "sealing"
    /\ sealed' = [sealed EXCEPT ![dst] = src]
    /\ UNCHANGED <<owner, used, retired, fold, kind, src, dst, moves, named, data, batch, client, faults>>

ClearDonor ==
    /\ phase = "sealing"
    /\ phase' = "cleared"
    /\ UNCHANGED <<place, fold, kind, src, dst, moves, named, data, batch, client, faults>>

\* A coordinator of an older build does not know the admission and leaves it.
ClearAdmission(older) ==
    /\ phase = "cleared"
    /\ phase' = "idle"
    /\ older => faults < MaxFaults
    /\ faults' = IF older THEN faults + 1 ELSE faults
    /\ adm' = IF older THEN adm ELSE [adm EXCEPT ![dst] = 0]
    /\ left' = IF older THEN left \cup {dst} ELSE left
    /\ UNCHANGED <<place, kind, src, dst, moves, named, data, batch, client>>

---------------------------------------------------------------------------
\* The batch.

BatchStart ==
    /\ sg = "idle"
    /\ sg' = "exec"
    /\ UNCHANGED <<place, fold, move, data, bdel, bare, prepped, msg, lost, told, plan, client, faults>>

\* The prepare lands on a shard, through a fresh router or a stale one that still goes to a
\* shard which gave the slot away. A source that mirrors forwards it, and it is acknowledged
\* only when the forward has landed.
Prepare(s) ==
    /\ sg = "exec"
    /\ ~prepped
    /\ msg = NoMsg
    /\ s = owner \/ sealed[s] # 0
    /\ Gate(s, 0)
    /\ pend' = [pend EXCEPT ![s] = TRUE]
    /\ IF s = src /\ Mirroring
       THEN /\ msg' = [to |-> dst, op |-> ForMove(s), passed |-> FALSE, seen |-> {s}]
            /\ UNCHANGED prepped
       ELSE /\ prepped' = TRUE
            /\ UNCHANGED msg
    /\ UNCHANGED <<place, fold, move, row, term, sg, bdel, bare, lost, told, plan, client, faults>>

\* The forward meets the gate. If it is refused the prepare fails, and is sent again.
MeetGate ==
    /\ msg.to # 0
    /\ ~msg.passed
    /\ msg' = IF Gate(msg.to, msg.op) THEN [msg EXCEPT !.passed = TRUE] ELSE NoMsg
    /\ UNCHANGED <<place, fold, move, data, sg, bdel, bare, prepped, lost, told, plan, client, faults>>

\* The leaf stores it, at any time after that. The shard then looks where the slot is now: it
\* keeps the prepare while that fold's admission stands, and forwards it if the slot has
\* moved on. A leaf asks for the batch's outcome first, and stores no prepare of a decided one.
Store ==
    /\ msg.passed
    /\ LET s == msg.to
           on == IF msg.op # 0 /\ adm[s] = msg.op /\ Stamped THEN 0 ELSE Given(s)
       IN /\ pend' = [pend EXCEPT ![s] = @ \/ sg = "exec"]
          /\ bare' = IF ~Stamped /\ sg = "exec" /\ sealed[s] # 0 /\ s = dst /\ msg.op = moves /\ phase \in {"open", "swept"}
                     THEN bare \cup {s} ELSE bare
          /\ IF on = 0 \/ on \in msg.seen
             THEN /\ msg' = NoMsg
                  /\ prepped' = (prepped \/ sg = "exec")
             ELSE /\ msg' = [to |-> on, op |-> ForMove(s), passed |-> FALSE, seen |-> msg.seen \cup {s}]
                  /\ UNCHANGED prepped
    /\ UNCHANGED <<place, fold, move, row, term, sg, bdel, lost, told, plan, client, faults>>

\* A leaf no longer has the prepare it stored: it has divided (#6990), or it belongs to a
\* receiving shard and restarts before the last copy, and its replay takes only what the shard
\* owns.
LosePrepare(s) ==
    /\ pend[s]
    /\ s = owner \/ (s = dst /\ phase \in {"open", "swept"})
    /\ sg \in {"exec", "committed"}
    /\ faults < MaxFaults
    /\ pend' = [pend EXCEPT ![s] = FALSE]
    /\ lost' = TRUE
    /\ faults' = faults + 1
    /\ UNCHANGED <<place, fold, move, row, term, sg, bdel, bare, prepped, msg, told, plan, client>>

Commit ==
    /\ sg = "exec"
    /\ prepped
    /\ sg' = "committed"
    /\ UNCHANGED <<place, fold, move, data, bdel, bare, prepped, msg, lost, told, plan, client, faults>>

\* The batch is given up. A forward that is still on its way may land afterwards.
Abort ==
    /\ sg = "exec"
    /\ sg' = "aborted"
    /\ UNCHANGED <<place, fold, move, data, bdel, bare, prepped, msg, lost, told, plan, client, faults>>

\* The batch works out once whom it tells and who gets the value, maybe just before it
\* decides. It looks again only for a shard that has been given a prepare since.
Announce ==
    /\ sg \in {"committed", "aborted"} \/ (sg = "exec" /\ prepped)
    /\ plan.to \subseteq told
    /\ plan.to = {} \/ \E s \in Shards \ told : pend[s]
    /\ plan' = [to |-> plan.to \cup Targets, val |-> plan.val \cup Receivers]
    /\ UNCHANGED <<place, fold, move, data, sg, bdel, bare, prepped, msg, lost, told, client, faults>>

\* The outcome reaches a shard. A commit drains the prepare. A shard without one takes the
\* fallback, if it was sent one: a tombstone if the batch deletes the key (#6990).
Terminal(s) ==
    /\ sg \in {"committed", "aborted"}
    /\ s \in plan.to \ told
    /\ LET next == IF sg = "committed" /\ s \in plan.val THEN {Names(s)} \ (plan.val \cup {0}) ELSE {}
       IN /\ told' = (told \cup {s}) \ next
          /\ plan' = [to |-> plan.to \cup next, val |-> plan.val \cup next]
    \* A retired shard stores no value, and names its target all the same.
    /\ row' = IF sg = "committed" /\ ((pend[s] /\ ~term[s]) \/ (s \in plan.val /\ s \notin retired))
              THEN [row EXCEPT ![s] = Newer(@, Batch)]
              ELSE row
    /\ pend' = [pend EXCEPT ![s] = FALSE]
    /\ term' = [term EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<place, fold, move, sg, bdel, bare, prepped, msg, lost, client, faults>>

\* The outcome is everywhere. A committed batch is acknowledged.
Complete ==
    /\ sg \in {"committed", "aborted"}
    /\ plan.to # {}
    /\ plan.to \subseteq told
    /\ \A s \in Shards : pend[s] => s \in told
    /\ sg' = IF sg = "committed" THEN "done" ELSE "gone"
    /\ latest' = IF sg = "committed" THEN Newer(latest, Batch) ELSE latest
    /\ UNCHANGED <<place, fold, move, data, bdel, bare, prepped, msg, lost, told, plan, later, faults>>

---------------------------------------------------------------------------
\* A later write or delete of the key. A donor mirrors both. A split's source mirrors a
\* write, and its last copy carries a delete.
Later(del) ==
    /\ ~later
    /\ sg \in {"committed", "aborted", "done", "gone"}
    /\ Gate(owner, 0)
    /\ later' = TRUE
    /\ LET v == [at |-> 6, live |-> ~del] IN
       /\ latest' = v
       /\ row' = [s \in Shards |->
                    IF s = owner \/ (owner = src /\ s = dst /\ Mirroring /\ (kind = "fold" \/ ~del))
                    THEN Newer(row[s], v) ELSE row[s]]
    /\ UNCHANGED <<place, fold, move, pend, term, batch, faults>>

\* Compaction removes a tombstone long after it was written.
Compact(s) ==
    /\ phase = "idle"
    /\ sg \in {"done", "gone"}
    /\ row[s].at # 0
    /\ ~row[s].live
    /\ row' = [row EXCEPT ![s] = None]
    /\ UNCHANGED <<place, fold, move, pend, term, batch, client, faults>>

Stutter == UNCHANGED vars

Next ==
    \/ \E d \in Shards : FoldAdmit(d)
    \/ FoldOpen
    \/ DonorBuildChanges
    \/ SurvivorBuildChanges
    \/ \E d \in Shards : SplitOpen(d)
    \/ Sweep
    \/ Freeze
    \/ Reclaim
    \/ Flip
    \/ Finish
    \/ GiveUp
    \/ ClearDonor
    \/ \E older \in BOOLEAN : ClearAdmission(older)
    \/ BatchStart
    \/ \E s \in Shards : Prepare(s)
    \/ MeetGate
    \/ Store
    \/ \E s \in Shards : LosePrepare(s)
    \/ Commit
    \/ Abort
    \/ Announce
    \/ \E s \in Shards : Terminal(s)
    \/ Complete
    \/ \E del \in BOOLEAN : Later(del)
    \/ \E s \in Shards : Compact(s)
    \/ Stutter

\* What a running coordinator, saga or shard does next is fair. Starting a migration, giving
\* one up, an abort, a fault, a stale router and a client's later call are not.
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(FoldOpen) /\ WF_vars(Sweep) /\ WF_vars(Freeze) /\ WF_vars(Reclaim)
    /\ WF_vars(Flip) /\ WF_vars(Finish)
    /\ WF_vars(adm[dst] = 0 /\ SurvivorBuildChanges) /\ WF_vars(ClearDonor) /\ WF_vars(ClearAdmission(FALSE))
    /\ WF_vars(Prepare(owner)) /\ WF_vars(MeetGate) /\ WF_vars(Store)
    /\ WF_vars(Commit) /\ WF_vars(Announce) /\ WF_vars(\E s \in Shards : Terminal(s)) /\ WF_vars(Complete)
====
