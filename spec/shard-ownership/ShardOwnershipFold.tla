------------------------- MODULE ShardOwnershipFold -------------------------
(***************************************************************************)
(* Key ownership across a round trip: an adaptive shard split moves k2's   *)
(* slot from s1 to s2, and an online shard fold later moves it back.       *)
(* The fold's survivor is the split's source, so it still carries the      *)
(* slot in its permanent moved-away seal and still holds the rows it had   *)
(* when the split moved the slot away; the fold reclaims the slot before   *)
(* the map moves back. The fold's donor is retired once it has committed,  *)
(* and a fold may be cancelled before it freezes. An atomic-write saga     *)
(* that sets or deletes each of k1 and k2, stale routers, one later write  *)
(* or delete of a key, and tombstone compaction run alongside.             *)
(*                                                                         *)
(* The split may also take only a slot that holds neither key, and the     *)
(* fold may then run the other way, onto the shard the split made. That    *)
(* shard never owned the keys, so nothing there is sealed. The saga's      *)
(* terminal still reaches it, with the batch's fallback values (#6990,     *)
(* #6991). A behaviour may also start with a row that an earlier build     *)
(* left on such a shard.                                                   *)
(*                                                                         *)
(* The copy is the alias target of a logical tree, whose registry row is   *)
(* the map routers read. The copy keeps its own row too, and a migration   *)
(* commits its slot diff onto the row of the tree id its coordinator is    *)
(* keyed by, so a fold keyed by the copy would move nothing a router reads *)
(* (#6083).                                                                *)
(*                                                                         *)
(* One physical copy: the resize, the undo and the registry's retention    *)
(* are the companion modules' (ShardOwnership, ShardOwnershipRetention).   *)
(* See README.md for the instance and how to run TLC, and RefinementFold.md *)
(* for the mapping of every variable, action and property to production.   *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS s1, s2, k1, k2, other, MaxLeft

Shards == {s1, s2}
Keys == {k1, k2}
\* A virtual slot is named by the key in it; "other" stands for the slots with neither.
Slots == Keys \cup {other}
Other(s) == IF s = s1 THEN s2 ELSE s1

\* A row holds a version of a write. Rank orders versions by the writes'
\* real-time order, which acknowledgement and reads are judged by; Stamp is the
\* HLC stamp last-writer-wins compares. Reaped is a tombstone that compaction
\* removed: it reads as deleted, but it no longer exists to win a merge, so it
\* carries no stamp at all.
\*
\* StrayV is an older value that an earlier build left on a shard that does not own
\* the key. EmptyV is what a fallback value that forgets the delete stores: a live row
\* with no content, where the batch's delete should be. ReapedO, ReapedS and Reaped
\* stand for the reaped tombstones of a delete before the saga, of the saga's and of
\* the later one.
Absent == 0
ReapedO == 1
ReapedS == 2
Reaped == 3
StrayV == 4
InitV == 5
EmptyV == 6
SagaD == 7
SagaV == 8
LaterV == 9
DelV == 10
Live == {StrayV, InitV, EmptyV, SagaV, LaterV}
Gone == {Absent, ReapedO, ReapedS, Reaped}
\* The fold's reconciliation tombstone over a live version v, stamped just above
\* it (TreeShardConsolidationGrain.JustAbove): it reads as deleted, beats the
\* version it covers, and loses to any later write. It ranks as the delete whose
\* tombstone the donor reaped, r.
ReconOf(v, r) == 10 * r + v
Recons == {ReconOf(v, r) : v \in Live \cup {SagaD}, r \in {2, 3, 5}}
Tombs == {SagaD, DelV} \cup Recons
Vals == Live \cup Gone \cup {SagaD, DelV} \cup Recons

Rank(v) == CASE v \in Recons -> v \div 10
             [] v \in {Absent, StrayV} -> 0
             [] v \in {InitV, EmptyV} -> 1
             [] v = ReapedO -> 2
             [] v \in {SagaV, SagaD, ReapedS} -> 3
             [] v = LaterV -> 4
             [] v \in {DelV, Reaped} -> 5
BaseStamp(v) == CASE v \in Gone -> 0
                  [] v = StrayV -> 5
                  [] v = InitV -> 10
                  [] v \in {SagaV, SagaD, EmptyV} -> 20
                  [] v = LaterV -> 30
                  [] v = DelV -> 40
Stamp(v) == IF v \in Recons THEN BaseStamp(v % 10) + 1 ELSE BaseStamp(v)

Max(a, b) == IF a > b THEN a ELSE b
\* Last-writer-wins. A missing row and a reaped tombstone both lose to any row;
\* between the two, the reaped tombstone stands for the delete that happened. A
\* tombstone wins a tie with a live row.
LWW(a, b) == IF Stamp(a) > Stamp(b) THEN a
             ELSE IF Stamp(b) > Stamp(a) THEN b
             ELSE Max(a, b)

\* A routing map gives each slot its shard.
MapOf(m, k) == m[k]

\* The two registry rows a coordinator can be keyed by: the logical tree's, which
\* routers read, and the alias target's own.
Rows == {"logical", "copy"}

VARIABLES
    rmap,       \* registry: the logical row's map, which routers read
    cmap,       \* registry: the alias target's own map, which a router addressed by the copy's id reads
    ck,         \* the registry row the current or last migration's coordinator is keyed by
    published,  \* every map the registry has published; any stale router may still hold one
    row,        \* row[s][k]: committed projection value on shard s
    pend,       \* pend[s][k]: the saga's prepared bucket, "none" or "pending"
    term,       \* term[s]: the leaf activation's memory that the saga's terminal applied here
    sealed,     \* sealed[s]: the slots in shard s's permanent moved-away seal, each given to the other shard
    retired,    \* retired[s]: shard s was retired by a committed fold
    mp,         \* migration phase
    mk,         \* migration kind: "none", "split" or "fold"
    src,        \* the migration's source (a fold's donor)
    dst,        \* the migration's destination (a fold's survivor)
    mv,         \* the slots the open migration moves
    mdone,      \* the migrations that have committed
    cancels,    \* the environment's budget for cancelling a fold
    sg,         \* saga phase
    prepped,    \* keys the saga has dispatched
    told,       \* shards the terminal broadcast has visited
    plan,       \* what the saga delivers (see NoPlan)
    dec,        \* the registry's recorded decision for the saga
    dels,       \* the keys the saga deletes; it sets the others
    opDone,     \* the later write or delete of a key has happened
    young,      \* the delete landed while the saga was deciding, which has not completed yet
    ackOn,      \* ghost: ackOn[k] is the rank of the newest version acknowledged for k
    vis         \* ghost: vis[k] is the highest rank a fresh reader has been served for k

vars == <<rmap, cmap, ck, published, row, pend, term, sealed, retired, mp, mk, src, dst, mv, mdone,
          cancels, sg, prepped, told, plan, dec, dels, opDone, young, ackOn, vis>>

\* Every variable but the ghost vis, which the step relation sets alongside each
\* action (see VisStep).
svars == <<rmap, cmap, ck, published, row, pend, term, sealed, retired, mp, mk, src, dst, mv, mdone,
           cancels, sg, prepped, told, plan, dec, dels, opDone, young, ackOn>>

-----------------------------------------------------------------------------
(* Derived state                                                           *)

\* The migration's source mirrors its moving keys to its destination while the
\* window is open, before the freeze.
Mirrors(s, k) == mp \in {"shadow", "swept"} /\ s = src /\ k \in mv

\* The source refuses the moving slots from the freeze on, until the migration
\* finishes and the seal takes over.
Frozen(s, k) == mp \in {"frozen", "flipped"} /\ s = src /\ k \in mv

\* A routed operation on key k refused at shard s: the shard's write and read
\* gates refuse a slot that is frozen there or in its permanent seal.
Refused(s, k) == k \in sealed[s] \/ Frozen(s, k)

Owner(k) == MapOf(rmap, k)
InMap(s) == \E k \in Slots : Owner(k) = s

\* What the saga writes to k.
SagaOf(k) == IF k \in dels THEN SagaD ELSE SagaV

\* What the registry answers for the saga: InFlight before a decision.
RegistryView == IF dec = "none" THEN "inflight" ELSE dec

\* The leaf read gate: a bucket of a committed saga surfaces unless the
\* activation remembers applying its terminal (the orphan guard).
Surfaced(s, k) == pend[s][k] = "pending" /\ RegistryView = "committed" /\ ~term[s]

ValueAtRow(s, k, r) == IF Surfaced(s, k) THEN LWW(r, SagaOf(k)) ELSE r
ValueAt(s, k) == ValueAtRow(s, k, row[s][k])

Serves(m, k) == ~Refused(MapOf(m, k), k)
ReadVia(m, k) == Rank(ValueAt(MapOf(m, k), k))

\* The frozen donor holds k not at all, because compaction has reaped its tombstone, or as
\* a tombstone no newer than the survivor's row. A fold leaves such a tombstone where a row
\* it covers was older than the delete it stands for. A prepare on the donor protects only a
\* row that may be the batch's own value: one whose tombstone would not be below the prepare.
DonorDeleted(k) ==
    /\ mk = "fold"
    /\ pend[src][k] # "none" => Stamp(row[dst][k]) + 1 < Stamp(SagaOf(k))
    /\ \/ row[src][k] \in Gone
       \/ row[src][k] \in Tombs /\ Stamp(row[src][k]) <= Stamp(row[dst][k])

OldRows == IF sg = "done" THEN Live ELSE Live \ {SagaV, EmptyV}

\* k's row at the destination once the final drain and the reconciliation ran
\* (TreeShardConsolidationGrain.TombstoneRowsTheDonorReapedAsync): every live row of a
\* moving key on the survivor, sealed or not, whose key the donor has deleted is tombstoned
\* just above its stamp. A sealed one is from before a split (#5130); one that is not sealed
\* was left there by a saga's fallback values (#6991). The row must be old, that is no value
\* of a saga that is not over yet: the donor may have lost its prepare of that value. The
\* module has no clock (see the deliberate gaps in RefinementFold.md).
\* A tombstone of the saga stays, and from then on stands for the newer delete too: the key
\* reads as deleted either way.
Drained(k) ==
    LET r == row[dst][k]
        d == Rank(row[src][k])
    IN IF DonorDeleted(k) /\ (r \in OldRows \/ (r = SagaD /\ d = 5))
       THEN ReconOf(r, IF d \in {2, 3} THEN d ELSE 5)
       ELSE LWW(r, row[src][k])

\* What a fresh reader gets. A read the frozen source refuses is retried once
\* the map has moved, so the reader sees the destination after the final drain.
OwnerValue(k) ==
    Rank(IF Frozen(Owner(k), k)
         THEN ValueAtRow(dst, k, Drained(k))
         ELSE ValueAt(Owner(k), k))

\* Where a mutation accepted at shard s for key k lands: there, and at the
\* migration's destination while the window mirrors it.
Landing(s, k) == {s} \cup (IF Mirrors(s, k) THEN {dst} ELSE {})

\* A saga prepare's forward reaches the destination through its write gate
\* (ShardRootGrain.SetAsync), so a destination that refuses the slot fails the
\* whole call, which the saga retries. A plain write's forward is a migration
\* import (MergeManyAsync with isCrossShardMigration), which no gate refuses.
PrepareLandable(s, k) == ~Mirrors(s, k) \/ ~Refused(dst, k)

\* Shard s records slots as given, or as being given, to the other shard: its
\* permanent seal, or an open migration (ShardRootGrain.GetSplitForwardTargetsAsync).
GivesTo(s) == sealed[s] # {} \/ (mp # "idle" /\ s = src)

\* The shards the terminal broadcast must visit: the owners of the batch's keys,
\* every shard holding one of its buckets, every shard it has visited, and every
\* shard one of those has given slots to, at any time (TerminalFanOutResolver).
TermTargets ==
    LET touched == {Owner(k) : k \in Keys} \cup told \cup plan.base
                   \cup {s \in Shards : \E k \in Keys : pend[s][k] # "none"}
    IN touched \cup {t \in Shards : GivesTo(Other(t)) /\ Other(t) \in touched}

\* The keys shard s gets fallback values for: those it owns, and those whose slot the
\* owner records as given, or as being given, to it.
FallbackKeys(s) ==
    {k \in Keys : \/ Owner(k) = s
                  \/ k \in sealed[Owner(k)]
                  \/ (mp # "idle" /\ s = dst /\ k \in mv)}

\* A shard that is sent k's value names the shard k's slot goes to, if it is giving the slot
\* away in the open migration or has given it away (#6991). The saga sends the value there.
Names(s, k) == IF mp # "idle" /\ s = src /\ k \in mv THEN {dst}
               ELSE IF k \in sealed[s] THEN {Other(s)} ELSE {}

\* The shards that get a value although they do not own its key yet. The saga tells them
\* after the others, because the owner first says which values it has a newer row for (#7002).
Receivers == {s \in Shards : \E k \in FallbackKeys(s) : Owner(k) # s}

\* The fallback value of k: the batch's value, or a tombstone if the batch deletes k.
Fallback(k) == SagaOf(k)

\* The terminal's effect on one key at one shard. A bucket drains, unless the
\* activation has applied the terminal before, which discards it. A key with no
\* bucket there takes the fallback value, if the shard was sent one. The keys in
\* lost have a bucket the leaf no longer holds: it divided, or restarted.
TermRow(s, k, lost) ==
    IF dec = "aborted" THEN row[s][k]
    ELSE IF pend[s][k] # "none" /\ k \notin lost /\ ~term[s] THEN LWW(row[s][k], SagaOf(k))
    ELSE IF k \in plan.val[s] /\ ~retired[s] THEN LWW(row[s][k], Fallback(k))
    ELSE row[s][k]

\* The shards in which a scan finds k as a live row. It visits every shard in the
\* map, and a shard leaves out only the slots it has sealed or is frozen for, not a row
\* of a slot it never owned.
ScanFinds(k) ==
    {s \in Shards : /\ InMap(s)
                    /\ ~Refused(s, k)
                    /\ ValueAt(s, k) \in Live}

\* The shards whose row of k the scan can return. It takes the owner's row if the owner
\* has a live one (ScanOwnership.PickOwnerRow). Otherwise it takes whichever it met first.
ScanTakes(k) == IF Owner(k) \in ScanFinds(k) THEN {Owner(k)} ELSE ScanFinds(k)

\* What the saga delivers. to: the shards it tells. val: the keys it sends each of them a value
\* for. late: those of them it tells last. newer: the keys a shard has reported a newer row for.
\* again: whether an answer was lost and it has begun anew. base: the shards it knew of then.
NoPlan == [to |-> {}, val |-> [s \in Shards |-> {}], late |-> {}, newer |-> {}, again |-> FALSE, base |-> {}]

-----------------------------------------------------------------------------
MapWith(slots) == [k \in Slots |-> IF k \in slots THEN s2 ELSE s1]

\* A behaviour starts in one of three ways. 0: nothing has happened yet. 1: the split has
\* finished, and an earlier build has left an older value of k1 on the split's new shard,
\* which never owned it. 2: k1's slot went from s1 to a third shard and was folded onto s2,
\* which had such an older value. k1 had been deleted by then, so that fold covered the old
\* value with a tombstone. It is older than the row that s1 still has behind its seal.
Init ==
    /\ \E left \in 0..MaxLeft :
          LET given == IF left = 1 THEN {k2, other} ELSE IF left = 2 THEN {k1, other} ELSE {}
          IN /\ rmap = MapWith(given)
             /\ ackOn = [k \in Keys |-> IF left = 2 /\ k = k1 THEN 2 ELSE Rank(InitV)]
             /\ vis = [k \in Keys |-> IF left = 2 /\ k = k1 THEN 2 ELSE Rank(InitV)]
             /\ cmap = MapWith(given)
             /\ published = {MapWith({}), MapWith(given)}
             /\ row = [s \in Shards |-> [k \in Keys |->
                          IF left = 2 /\ s = s2 THEN IF k = k1 THEN ReconOf(StrayV, 2) ELSE Absent
                          ELSE IF s = s1 \/ k \in given THEN InitV
                          ELSE IF left = 1 THEN StrayV ELSE Absent]]
             /\ sealed = [s \in Shards |-> IF s = s1 THEN given ELSE {}]
             /\ mdone = IF left # 0 THEN {"split"} ELSE {}
    /\ ck = "logical"
    /\ pend = [s \in Shards |-> [k \in Keys |-> "none"]]
    /\ term = [s \in Shards |-> FALSE]
    /\ retired = [s \in Shards |-> FALSE]
    /\ mp = "idle"
    /\ mk = "none"
    /\ src = s1
    /\ dst = s2
    /\ mv = {}
    /\ cancels = 1
    /\ sg = "idle"
    /\ prepped = {}
    /\ told = {}
    /\ plan = NoPlan
    /\ dec = "none"
    /\ dels \in SUBSET Keys
    /\ opDone = FALSE
    /\ young = FALSE

-----------------------------------------------------------------------------
(* Migrations. The split (TreeShardSplitGrain) and the fold                *)
(* (TreeShardConsolidationGrain) open the source's window through the same *)
(* primitive and share every later step. They differ in admission, in the  *)
(* fold's reclaim of a survivor that once gave the slot away, and in the   *)
(* fold's retirement of its donor.                                         *)

SplitBegin ==
    /\ mp = "idle"
    /\ "split" \notin mdone
    \* The split takes k2's slot with the others, or leaves both keys where they are.
    /\ \E slots \in {{other}, {k2, other}} : mv' = slots
    /\ mp' = "shadow"
    /\ mk' = "split"
    /\ src' = s1
    /\ dst' = s2
    /\ ck' = "logical"
    /\ UNCHANGED <<rmap, cmap, published, row, pend, term, sealed, retired, mdone, cancels, sg, prepped, told, plan, dec, dels, opDone, young, ackOn>>

FoldBegin ==
    /\ mp = "idle"
    /\ "split" \in mdone
    /\ "fold" \notin mdone
    /\ mp' = "shadow"
    /\ mk' = "fold"
    \* Either shard may be the donor: the one with fewer slots is retired, and a
    \* shard may have split again since (ShardConsolidationPlanner.TryPlanNext).
    /\ \E donor \in Shards :
          /\ src' = donor
          /\ dst' = Other(donor)
          /\ mv' = {k \in Slots : Owner(k) = donor}
    \* The coordinator is keyed by the logical tree: the healer keys every fold
    \* by it (ShardHealingOrchestratorGrain.ConsolidationGrain), and a fold keyed
    \* by the alias target's own id is refused before its window opens
    \* (ShardMapCommitFence.IsAliasTargetAsync, #6083).
    /\ \E key \in Rows :
          /\ key = "logical"
          /\ ck' = key
    /\ UNCHANGED <<rmap, cmap, published, row, pend, term, sealed, retired, mdone, cancels, sg, prepped, told, plan, dec, dels, opDone, young, ackOn>>

\* The retroactive sweep of a prepare that predates the window: a decided saga
\* is resolved at the destination by applying the saga's terminal there
\* (AppendTxTerminalAsync), which drains every bucket the destination holds for
\* it and gives the moving keys the saga's value, deletes included, for a commit; an undecided one is replayed through the
\* destination's write gate, so a destination that refuses the slot fails the
\* sweep, which the coordinator re-runs on its next pass. A fold's survivor can
\* hold the saga's other buckets; a split's fresh destination never does. A prepare that a
\* newer row of the source supersedes is left out (#6206).
MigSweep ==
    /\ mp = "shadow"
    /\ LET found == {k \in mv \cap Keys : pend[src][k] # "none" /\ Stamp(row[src][k]) <= Stamp(SagaOf(k))}
       IN IF found = {}
          THEN UNCHANGED <<row, pend, term>>
          ELSE IF RegistryView \in {"committed", "aborted"}
               THEN /\ row' = IF RegistryView = "committed"
                              THEN [row EXCEPT ![dst] = [k \in Keys |->
                                       IF k \in found \/ (pend[dst][k] # "none" /\ ~term[dst])
                                       THEN LWW(row[dst][k], SagaOf(k)) ELSE row[dst][k]]]
                              ELSE row
                    /\ pend' = [pend EXCEPT ![dst] = [k \in Keys |-> "none"]]
                    /\ term' = [term EXCEPT ![dst] = TRUE]
               ELSE /\ \A k \in found : ~Refused(dst, k)
                    /\ pend' = [pend EXCEPT ![dst] = [k \in Keys |->
                                   IF k \in found THEN pend[src][k] ELSE pend[dst][k]]]
                    /\ UNCHANGED <<row, term>>
    /\ mp' = "swept"
    /\ UNCHANGED <<rmap, cmap, ck, published, sealed, retired, mk, src, dst, mv, mdone, cancels, sg, prepped, told, plan, dec, dels, opDone, young, ackOn>>

\* Seal the source's leaves and enter Reject: the source refuses the moving slots.
MigFreeze ==
    /\ mp = "swept"
    /\ mp' = "frozen"
    /\ UNCHANGED <<rmap, cmap, ck, published, row, pend, term, sealed, retired, mk, src, dst, mv, mdone, cancels, sg, prepped, told, plan, dec, dels, opDone, young, ackOn>>

\* A map once the migration has moved its slots.
Moved(m) == [k \in Slots |-> IF k \in mv THEN dst ELSE m[k]]

\* The authoritative final drain over the frozen source, then, for a fold, the
\* survivor's reclaim of the slot, then the map moves. The drain is a migration
\* import, resolved by last-writer-wins even over a row the survivor still holds
\* behind its seal (BPlusLeafGrain.MergeIntoStateAsync, #5130). A fold then
\* tombstones, just above its stamp, a live row of the survivor whose key the
\* frozen donor no longer holds, neither as a row nor as a prepared bucket:
\* compaction reaped the delete that superseded it (Drained).
MigCommit ==
    /\ mp = "frozen"
    /\ row' = [row EXCEPT ![dst] = [k \in Keys |-> IF k \in mv THEN Drained(k) ELSE row[dst][k]]]
    /\ sealed' = IF mk = "fold" THEN [sealed EXCEPT ![dst] = @ \ mv] ELSE sealed
    \* The fenced slot diff lands on the row of the tree id the coordinator is
    \* keyed by (ILatticeRegistry.ReassignSlotsAsync); only the logical row is
    \* published to routers.
    /\ rmap' = IF ck = "logical" THEN Moved(rmap) ELSE rmap
    \* A commit onto the logical row is mirrored onto the alias target's own row
    \* in the same registry turn (LatticeRegistryGrain.MirrorOntoAliasTargetAsync,
    \* #6089), so a router addressed by the copy's id reads the same map.
    /\ cmap' = Moved(cmap)
    /\ published' = IF ck = "logical" THEN published \cup {Moved(rmap)} ELSE published
    /\ mp' = "flipped"
    /\ UNCHANGED <<ck, pend, term, retired, mk, src, dst, mv, mdone, cancels, sg, prepped, told, plan, dec, dels, opDone, young, ackOn>>

\* A fold's swap runs again if the answer to its map change was lost. Clients may write
\* to the survivor by then, so this time only its sealed rows are looked at (#6991).
SwapAgain ==
    /\ mp = "flipped"
    /\ mk = "fold"
    /\ row' = [row EXCEPT ![dst] = [k \in Keys |->
                  IF k \notin mv THEN row[dst][k]
                  ELSE IF k \in sealed[dst] THEN Drained(k)
                  ELSE LWW(row[dst][k], row[src][k])]]
    /\ UNCHANGED <<rmap, cmap, ck, published, pend, term, sealed, retired, mp, mk, src, dst, mv, mdone, cancels, sg, prepped, told, plan, dec, dels, opDone, young, ackOn>>

\* The migration finishes: the source records the slot in its permanent seal.
\* A fold then retires its donor, releasing its storage, unless a prepared
\* bucket still blocks retirement, which leaves a routing-only retirement.
MigFinish ==
    /\ mp = "flipped"
    /\ LET release == mk = "fold" /\ \A k \in Keys : pend[src][k] = "none"
       IN /\ row' = [s \in Shards |-> [k \in Keys |->
                     IF s = dst /\ k \in mv THEN LWW(row[dst][k], row[src][k])
                     ELSE IF s = src /\ release THEN Absent
                     ELSE row[s][k]]]
          /\ retired' = IF mk = "fold" THEN [retired EXCEPT ![src] = TRUE] ELSE retired
    /\ sealed' = [sealed EXCEPT ![src] = @ \cup mv]
    /\ mv' = {}
    /\ mdone' = mdone \cup {mk}
    /\ mp' = "idle"
    /\ mk' = "none"
    /\ UNCHANGED <<rmap, cmap, ck, published, pend, term, src, dst, cancels, sg, prepped, told, plan, dec, dels, opDone, young, ackOn>>

\* A fold cancelled before its freeze: the donor's window closes and the fold
\* may start again. The survivor keeps whatever it was given, behind its seal
\* (TreeShardConsolidationGrain.SealLeftoversOnSurvivorAsync, #6981).
FoldCancel ==
    /\ mp \in {"shadow", "swept"}
    /\ mk = "fold"
    /\ cancels > 0
    /\ cancels' = cancels - 1
    /\ mp' = "idle"
    /\ mk' = "none"
    /\ sealed' = [sealed EXCEPT ![dst] = @ \cup mv]
    /\ mv' = {}
    /\ UNCHANGED <<rmap, cmap, ck, published, row, pend, term, retired, src, dst, mdone, sg, prepped, told, plan, dec, dels, opDone, young, ackOn>>

-----------------------------------------------------------------------------
(* The atomic-write saga (AtomicWriteGrain), setting or deleting k1 and k2. *)

SagaStart ==
    /\ sg = "idle"
    /\ sg' = "exec"
    /\ UNCHANGED <<rmap, cmap, ck, published, row, pend, term, sealed, retired, mp, mk, src, dst, mv, mdone, cancels, prepped, told, plan, dec, dels, opDone, young, ackOn>>

\* One key's prepared write, dispatched through a router holding map m.
SagaPrepare(k, m) ==
    /\ sg = "exec"
    /\ k \notin prepped
    /\ m \in published
    /\ LET s == MapOf(m, k)
       IN /\ ~Refused(s, k)
          /\ PrepareLandable(s, k)
          /\ pend' = [x \in Shards |-> [j \in Keys |->
                         IF j = k /\ x \in Landing(s, k) THEN "pending" ELSE pend[x][j]]]
    /\ prepped' = prepped \cup {k}
    /\ UNCHANGED <<rmap, cmap, ck, published, row, term, sealed, retired, mp, mk, src, dst, mv, mdone, cancels, sg, told, plan, dec, dels, opDone, young, ackOn>>

SagaDecide ==
    /\ sg = "exec"
    /\ prepped = Keys
    /\ dec' = "committed"
    /\ sg' = "decided"
    /\ UNCHANGED <<rmap, cmap, ck, published, row, pend, term, sealed, retired, mp, mk, src, dst, mv, mdone, cancels, prepped, told, plan, dels, opDone, young, ackOn>>

\* The saga records an abort: a prepare failed past its retries, or the caller
\* went away.
SagaAbort ==
    /\ sg = "exec"
    /\ dec' = "aborted"
    /\ sg' = "decided"
    /\ UNCHANGED <<rmap, cmap, ck, published, row, pend, term, sealed, retired, mp, mk, src, dst, mv, mdone, cancels, prepped, told, plan, dels, opDone, young, ackOn>>

\* The saga works out once which shards it tells and which values each of them gets. It
\* looks again only for a shard that has been given a prepare since.
SagaAnnounce ==
    /\ sg = "decided"
    /\ plan.to \subseteq told
    /\ plan.to = {} \/ \E s \in Shards \ told, k \in Keys : pend[s][k] # "none"
    /\ plan' = [plan EXCEPT
                !.to = @ \cup TermTargets,
                !.val = [s \in Shards |-> @[s] \cup
                            IF dec = "committed" THEN FallbackKeys(s) \ plan.newer ELSE {}],
                !.late = @ \cup IF dec = "committed" THEN Receivers \ told ELSE {}]
    /\ UNCHANGED <<rmap, cmap, ck, published, row, pend, term, sealed, retired, mp, mk, src, dst, mv, mdone, cancels, sg, prepped, told, dec, dels, opDone, young, ackOn>>

\* The commit or abort arrives at one shard. Any of its buckets may be gone by then: the
\* leaf that took the prepare divided, or a receiving leaf restarted (#6990).
TerminalArrives(s) ==
    /\ sg = "decided"
    /\ s \in plan.to \ told
    /\ s \in plan.late => plan.to \ plan.late \subseteq told
    /\ \E lost \in SUBSET {k \in Keys : pend[s][k] # "none"} :
          row' = [row EXCEPT ![s] = [k \in Keys |-> TermRow(s, k, lost)]]
    /\ pend' = [pend EXCEPT ![s] = [k \in Keys |-> "none"]]
    /\ term' = [term EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<rmap, cmap, ck, published, sealed, retired, mp, mk, src, dst, mv, mdone, cancels, sg, prepped, dec, dels, opDone, young, ackOn>>

\* The keys shard s reports, in its answer, a newer row for than the batch's: a write or a
\* delete that came between. It is asked only for keys it gives away, whose newer row the
\* migration copies. A retired shard has no rows to look at.
Newer(s) ==
    {k \in plan.val[s] : Names(s, k) # {} /\ ~retired[s] /\ Stamp(row'[s][k]) > Stamp(SagaOf(k))}

\* One shard of the terminal broadcast, and its answer.
SagaTerminal(s) ==
    /\ TerminalArrives(s)
    /\ LET sent(x) == {k \in plan.val[s] \ Newer(s) : x \in Names(s, k)} \ plan.val[x]
       IN /\ told' = (told \cup {s}) \ {x \in Shards : sent(x) # {}}
          /\ plan' = [plan EXCEPT
                      !.to = @ \cup {x \in Shards : sent(x) # {}},
                      !.val = [x \in Shards |-> IF x = s THEN @[x] ELSE (@[x] \ Newer(s)) \cup sent(x)],
                      !.newer = @ \cup Newer(s)]

\* The shard's answer is lost, or the saga's coordinator is. The saga works everything out anew
\* and tells every shard again, once in a behaviour.
TerminalAnswerLost(s) ==
    /\ ~plan.again
    /\ TerminalArrives(s)
    /\ told' = {}
    /\ plan' = [NoPlan EXCEPT !.again = TRUE, !.base = plan.to]

\* The broadcast has visited every target: the saga completes, and a committed
\* saga's caller is acknowledged.
SagaComplete ==
    /\ sg = "decided"
    /\ plan.to # {}
    /\ plan.to \subseteq told
    /\ \A s \in Shards, k \in Keys : pend[s][k] # "none" => s \in told
    /\ sg' = "done"
    /\ ackOn' = IF dec = "committed" THEN [k \in Keys |-> Max(ackOn[k], Rank(SagaV))] ELSE ackOn
    /\ young' = FALSE
    /\ UNCHANGED <<rmap, cmap, ck, published, row, pend, term, sealed, retired, mp, mk, src, dst, mv, mdone, cancels, prepped, told, plan, dec, dels, opDone>>

-----------------------------------------------------------------------------
(* Environment                                                              *)

\* A later plain write (LaterV) or delete (DelV) of a key, through a router holding
\* map m. The donor of a fold mirrors a plain delete to the survivor, as it does a
\* write (ShardRootGrain.ForwardLocalDeleteToShadowIfNeededAsync, #6981). In a split
\* it is not forwarded: the final drain carries its tombstone.
LaterOp(m, k, v) ==
    /\ ~opDone
    /\ dec # "none"
    /\ m \in published
    /\ LET s == MapOf(m, k)
           lands == IF v = DelV /\ mk = "split" THEN {s} ELSE Landing(s, k)
       IN /\ ~Refused(s, k)
          /\ row' = [x \in Shards |-> [j \in Keys |->
                        IF j = k /\ x \in lands THEN LWW(row[x][j], v) ELSE row[x][j]]]
    /\ ackOn' = [ackOn EXCEPT ![k] = Max(@, Rank(v))]
    /\ opDone' = TRUE
    /\ young' = (v = DelV /\ sg = "decided")
    /\ UNCHANGED <<rmap, cmap, ck, published, pend, term, sealed, retired, mp, mk, src, dst, mv, mdone, cancels, sg, prepped, told, plan, dec, dels>>

\* Tombstone compaction (TombstoneCompactionGrain) reaps a tombstone once its
\* grace period has passed, on whichever shard holds it. A key whose saga bucket
\* is still undrained is left alone here: production does not check, but a
\* bucket that outlives the grace period (a day by default) is a stranded
\* bucket, which ShardOwnershipRetention's NoStrandedBucket rules out
\* (RefinementFold.md, deliberate gaps). For the same reason a tombstone is not
\* reaped while the saga that was deciding when it was written has not
\* completed. Compaction is taken between migrations: reaping a tombstone that
\* had already aged out when a window opened is the same as reaping it just
\* before, and one that ages out inside a window needs a migration open for
\* most of the grace period.
Compact(s, k) ==
    /\ mp = "idle"
    /\ row[s][k] \in {DelV, SagaD} \cup Recons
    /\ pend[s][k] = "none"
    /\ ~young
    /\ row[s][k] = SagaD => sg = "done"
    /\ row' = [row EXCEPT ![s][k] = CASE Rank(@) = 2 -> ReapedO
                                         [] Rank(@) = 3 -> ReapedS
                                         [] OTHER -> Reaped]
    /\ UNCHANGED <<rmap, cmap, ck, published, pend, term, sealed, retired, mp, mk, src, dst, mv, mdone, cancels, sg, prepped, told, plan, dec, dels, opDone, young, ackOn>>

\* Nothing is in flight.
Quiescent ==
    /\ sg \in {"idle", "done"}
    /\ mp = "idle"

Stutter ==
    /\ Quiescent
    /\ UNCHANGED vars

-----------------------------------------------------------------------------
Next ==
    \/ SplitBegin
    \/ FoldBegin
    \/ MigSweep
    \/ MigFreeze
    \/ MigCommit
    \/ SwapAgain
    \/ MigFinish
    \/ FoldCancel
    \/ SagaStart
    \/ \E k \in Keys, m \in published : SagaPrepare(k, m)
    \/ SagaDecide
    \/ SagaAbort
    \/ SagaAnnounce
    \/ \E s \in Shards : SagaTerminal(s)
    \/ \E s \in Shards : TerminalAnswerLost(s)
    \/ SagaComplete
    \/ \E m \in published, k \in Keys, v \in {LaterV, DelV} : LaterOp(m, k, v)
    \/ \E s \in Shards, k \in Keys : Compact(s, k)
    \/ Stutter

\* The ghost vis tracks, per key, the highest rank a fresh reader has been served.
VisStep == vis' = [k \in Keys |-> Max(vis[k], OwnerValue(k)')]

\* A saga rolls back when its prepares are refused for too long. That happens when a
\* fold moves both keys onto a survivor that holds them sealed: the seal refuses the
\* forwarded prepare of the one, and the sweep of the other waits for the saga (#6987).
RollBack ==
    /\ SagaAbort
    /\ \E k \in Keys \ prepped : ~Refused(Owner(k), k) /\ ~PrepareLandable(Owner(k), k)

\* Every step a running coordinator takes on its own is weakly fair. Starting a
\* migration, a cancel, any other abort, a stale router's call and compaction are not.
Spec ==
    /\ Init /\ [][Next /\ VisStep]_vars
    /\ WF_svars(MigSweep) /\ WF_svars(MigFreeze) /\ WF_svars(MigCommit) /\ WF_svars(MigFinish)
    /\ WF_svars(\E k \in Keys : SagaPrepare(k, rmap))
    /\ WF_svars(SagaDecide) /\ WF_svars(RollBack)
    /\ WF_svars(SagaAnnounce) /\ WF_svars(\E s \in Shards : SagaTerminal(s)) /\ WF_svars(SagaComplete)

-----------------------------------------------------------------------------
(* Properties                                                               *)

TypeOK ==
    /\ rmap \in [Slots -> Shards]
    /\ cmap \in [Slots -> Shards]
    /\ ck \in Rows
    /\ published \subseteq [Slots -> Shards]
    /\ row \in [Shards -> [Keys -> Vals]]
    /\ pend \in [Shards -> [Keys -> {"none", "pending"}]]
    /\ term \in [Shards -> BOOLEAN]
    /\ sealed \in [Shards -> SUBSET Slots]
    /\ retired \in [Shards -> BOOLEAN]
    /\ mp \in {"idle", "shadow", "swept", "frozen", "flipped"}
    /\ mk \in {"none", "split", "fold"}
    /\ src \in Shards
    /\ dst \in Shards
    /\ mv \subseteq Slots
    /\ mdone \subseteq {"split", "fold"}
    /\ cancels \in 0..1
    /\ sg \in {"idle", "exec", "decided", "done"}
    /\ prepped \subseteq Keys
    /\ told \subseteq Shards
    /\ plan \in [to : SUBSET Shards, val : [Shards -> SUBSET Keys], late : SUBSET Shards,
                 newer : SUBSET Keys, again : BOOLEAN, base : SUBSET Shards]
    /\ dec \in {"none", "committed", "aborted"}
    /\ dels \subseteq Keys
    /\ opDone \in BOOLEAN
    /\ young \in BOOLEAN
    /\ ackOn \in [Keys -> 0..5]
    /\ vis \in [Keys -> 0..5]

\* Every map any router may hold, fresh or stale, either is refused for a key or
\* reaches that key's one owner.
UniqueOwner ==
    \A m \in published, k \in Keys : Serves(m, k) => MapOf(m, k) = Owner(k)

\* The owner holds every version acknowledged to a writer of the key, and a
\* deleted key stays deleted.
NoKeyLost ==
    \A k \in Keys : OwnerValue(k) >= ackOn[k]

\* No read served through any map returns a version older than one already
\* acknowledged.
NoResurrection ==
    \A m \in published, k \in Keys :
        Serves(m, k) => ReadVia(m, k) >= ackOn[k]

\* Until the later operation lands, a fresh reader sees the saga's batch on both
\* keys or on neither.
AtomicOnOwner ==
    ~opDone => ((OwnerValue(k1) >= Rank(SagaV)) = (OwnerValue(k2) >= Rank(SagaV)))

\* The version a fresh reader gets for a key never moves backwards.
OwnerMonotonic ==
    \A k \in Keys : OwnerValue(k) >= vis[k]

\* A scan shows no value older than one already acknowledged, and no deleted key, with
\* one exception: a row that an earlier build left on a shard that does not own the key
\* shows while the owner has no live row, that is while the key is deleted. A scan that
\* meets a frozen owner is refused and retried.
ScanShowsNoOldValue ==
    \A k \in Keys : ~Frozen(Owner(k), k) =>
        \A s \in ScanTakes(k) :
            \/ Rank(ValueAt(s, k)) >= ackOn[k]
            \/ Owner(k) \notin ScanFinds(k) /\ ValueAt(s, k) = StrayV

\* No shard keeps a live row, outside its seal, of a key it neither owns nor is being
\* given, but for one an earlier build left.
NoStrayRows ==
    \A s \in Shards, k \in Keys :
        (Owner(k) # s /\ k \notin sealed[s] /\ k \notin mv) => row[s][k] \in {StrayV} \cup (Vals \ Live)

MigrationCompletes == mp # "idle" ~> mp = "idle"
SagaCompletes == sg \in {"exec", "decided"} ~> sg = "done"
\* Both identities converge: the logical row routers read, and the copy's own
\* row that a router addressed by the copy's id (a view maintainer) reads.
RoutingConverges == <>[](\A k \in Keys : Serves(rmap, k) /\ Serves(cmap, k))

=============================================================================
