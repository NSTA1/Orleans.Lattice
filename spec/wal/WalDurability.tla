--------------------------- MODULE WalDurability ---------------------------
(***************************************************************************)
(* An abstract TLA+ specification of the Orleans.Lattice write-ahead-log    *)
(* durability lifecycle at the leaf, end to end and with crash-anywhere     *)
(* recovery.                                                               *)
(*                                                                         *)
(* One WAL partition is a stream shared by every leaf of a tree. Writes    *)
(* are appended at dense offsets, flushed (possibly out of order) and       *)
(* acknowledged once durable. Each leaf reads the stream through a per-leaf *)
(* READ position (its checkpoint), folds the entries it owns into an        *)
(* in-memory projection, persists the read position (a write that can      *)
(* fail), captures durable snapshots of its projection (which can fail),   *)
(* and publishes a durable materialiser pin. The WAL garbage collector     *)
(* trims the stream's prefix up to the minimum pin. The WAL shard and a   *)
(* leaf crash at any step between actions; a leaf recovers from its        *)
(* snapshot, or cold from the readable WAL, and either rebuilds every      *)
(* acknowledged write it owns or fails closed.                             *)
(*                                                                         *)
(* Shard moves are specified separately, in WalMove.tla: a move touches    *)
(* the stream and its allocator but none of this module's leaf state, and *)
(* keeping it out keeps this module small enough to check its liveness     *)
(* properties exhaustively in CI.                                          *)
(*                                                                         *)
(* This models the protocol DESIGN, not the code. Values, keys, HLCs,       *)
(* partitions beyond one, retention TTLs and replication are abstracted     *)
(* away: a write is identified by its offset and a projection is the set   *)
(* of offsets it holds. See Refinement.md for the mapping from every        *)
(* variable, action and property to production and to the tests that       *)
(* detect a regression, and for what this model does NOT cover.             *)
(*                                                                         *)
(* Epic #4430, issue #4432.                                                *)
(***************************************************************************)
EXTENDS Naturals, Integers, FiniteSets, TLC

(***************************************************************************)
(* Model instance. Two leaves share one partition of three offsets. Every  *)
(* write belongs to l1; l2 owns nothing in the partition - the common case *)
(* behind issue #3453, since keys hash across every partition - so l2 must *)
(* advance its read position over entries it never applies, which is why  *)
(* a checkpoint is a read position and not an applied high-water mark.     *)
(* MaxFaults bounds the environment's faults (a shard crash, a leaf stop, a *)
(* failed persist or capture): the fairness ceiling that lets the liveness *)
(* properties be checked. One is enough to reach every defect paired below.*)
(***************************************************************************)
CONSTANTS l1, l2

Leaves == {l1, l2}
MaxOff == 3
Offs == 0..(MaxOff - 1)
Owner == (0 :> l1) @@ (1 :> l1) @@ (2 :> l1)
MaxFaults == 1

\* Whether the environment may destroy a leaf's durable snapshot or its row
\* (storage loss or an operator deletion, issues #4634 and #4654). FALSE in the
\* base; the SnapshotLoss variant configuration sets it.
SnapshotLoss == FALSE

\* The "no snapshot" sentinel for snapshot coverage; -1 is a real coverage
\* claim ("a snapshot exists and covers no offset").
\* Whether the environment may lose the WAL shard's grain activation on a silo
\* that keeps running, leaving its provider calls in motion (ActivationLoss,
\* issue #5799). A variant may turn it off to stay within the TLC budget.
WithActivationLoss == TRUE

\* Whether the lost activation's successor may be on another silo, which cannot
\* see the predecessor's calls in motion (issue #5799). Off in the base, whose
\* liveness check it would put past the TLC budget; the CrossSilo variant
\* turns it on and checks the safety properties.
WithCrossSiloMove == FALSE

\* Whether a flush may be abandoned with its provider call still running
\* (Abandon, issue #4621). A variant may turn it off to stay within the TLC
\* budget.
WithAbandonedFlush == TRUE

\* Whether an operator may rebuild a leaf's projection (Rebuild, issue #6961).
\* Off in the base, whose liveness check it would put past the TLC budget; the
\* Rebuild variant turns it on and checks the safety properties.
WithRebuild == FALSE

NoSnap == -2

\* The anchor of an activation whose projection a rebuild has discarded: it
\* started from nothing that it still holds (issue #6961).
Discarded == -2

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y

(***************************************************************************)
(* State.                                                                  *)
(*                                                                         *)
(* WAL shard (one partition):                                              *)
(*  next      the next offset the allocator hands out.                     *)
(*  inflight  offsets assigned to an append whose flush has not completed. *)
(*  occ       the WAL store's entry at each offset: "none" when empty      *)
(*            (trim empties it), "acked" when the write the shard          *)
(*            acknowledged there occupies it, starting a batch, "ackedMid" *)
(*            when it continues the batch before it, "late" when an        *)
(*            abandoned call landed there. After a cross-silo move the     *)
(*            predecessor's rows are "ackedPrev" and "latePrev". "dup" is  *)
(*            an offset two batches with different starts both hold.       *)
(*            durable, below, is the occupied offsets.                     *)
(*  tail      the oldest readable offset; every offset below it is gone.   *)
(*  acked     offsets acknowledged to their writer (only once durable).    *)
(*  orphans   abandoned appends: the flush deadline or the drain budget     *)
(*            faulted their acknowledgement, but the provider call may      *)
(*            still land (issue #4621). Never acknowledged.                 *)
(*  hidden    the abandoned calls in motion that the shard's current       *)
(*            activation cannot see: a predecessor's on another silo.      *)
(*            WalAbandonedFlushRegistry is per process (issue #5799).      *)
(*  resyncing "no", or the allocator's pending re-seed: "resync" after a   *)
(*            failed flush (a sticky failure), "recover" for a new          *)
(*            activation; it hands out no offset meanwhile (issue #5799).  *)
(*  ct        the store's TAIL row: the highest committed offset (Azure    *)
(*            Table). Cross-silo only; with one silo it is the highest     *)
(*            stored offset and is not tracked separately.                 *)
(*  curFresh, prevFresh  whether the current activation's provider         *)
(*            instance, and its predecessor's on another silo, hold a      *)
(*            current view of TAIL: the TAIL commit fence (issue #5810).   *)
(*            The fence's ETag and generation are abstracted to this flag. *)
(*                                                                         *)
(* Leaf l:                                                                 *)
(*  up[l]     an activation exists and has finished activating.            *)
(*  cache[l]  the in-memory projection: offsets of owned writes it holds.  *)
(*  rp[l]     the in-memory read position (persisted or pending), -1 none. *)
(*  stCp[l]   the activation's belief about its persisted checkpoint       *)
(*            (state.State).                                               *)
(*  durCp[l]  the checkpoint grain storage actually holds.                 *)
(*  anchor[l] the checkpoint this activation started from: the snapshot's   *)
(*            coverage it rehydrated, or the stored checkpoint on a cold   *)
(*            start. The activation may hold this belief before persisting.*)
(*            Discarded once a rebuild has emptied the activation.          *)
(*  clk[l]    whether the leaf's persisted clock is past Zero (it has      *)
(*            durably recorded applying a write).                          *)
(*  cov[l]    the snapshot coverage this activation has recorded from a    *)
(*            kept capture or a successful load; NoSnap when none.         *)
(*  snapCov[l], snapRows[l]  the durable snapshot: its coverage claim and  *)
(*            the rows it holds; snapCov = NoSnap when none exists.        *)
(*  stale[l]  the leaf has latched LeafProjectionStaleException (fail      *)
(*            closed: operator rebuild required). Absorbing.               *)
(*                                                                         *)
(* Durable pin store (per leaf, merged by monotone max):                   *)
(*  pinOff[l] the highest offset the leaf has ever published, -1 none.     *)
(*  hadSnap[l] the leaf row's durable record that the leaf has held        *)
(*            snapshot coverage (LeafNodeState.SnapshotCoveredPartitions,   *)
(*            issue #4634): written before any pin that relies on it, so it *)
(*            travels with the pin variables. Tracked only under            *)
(*            SnapshotLoss.                                                 *)
(*  row[l]    the leaf row (LeafNodeState) exists. Grouped with the pin     *)
(*            variables for the same reason as hadSnap; it changes only     *)
(*            under SnapshotLoss (LeafRowVanish, issue #4654).              *)
(*  purgeRec[l] the leaf's durable purge marker (PurgeCleared on its row   *)
(*            record, the issue #4700 fix): written first when a purge     *)
(*            reaches the leaf, kept through the clear, and reset by       *)
(*            recovery only once the leaf's row is durable again. Grouped  *)
(*            with the pin variables like row; changes only under          *)
(*            SnapshotLoss.                                                *)
(*  cleared[l] a ghost: the purge cleared the leaf's row and recovery has  *)
(*            not re-created it yet.                                       *)
(*  deleted   a ghost: the acknowledged writes a purge deleted, those the  *)
(*            leaf owned when the purge marked it.                         *)
(*  purged    a ghost bounding the instance to one purge per behaviour.    *)
(*  pinHlc[l] "gone" once the GC retired the entry (PinRetire); otherwise  *)
(*            "zero" while only Zero-frontier pins were published (a       *)
(*            block pin), "clock" once a real frontier was.                *)
(*                                                                         *)
(*  replayRequested[l] a bounded read slice has an activation/timer/GC     *)
(*            trigger; a foreground acknowledgement does not supply one.  *)
(*  faults    environment faults spent so far.                             *)
(***************************************************************************)
VARIABLES next, inflight, occ, tail, acked, orphans, hidden, resyncing, ct, curFresh, prevFresh,
          up, cache, rp, stCp, durCp, anchor, clk, cov, snapCov, snapRows, stale, replayRequested,
          pinOff, pinHlc, hadSnap, row, purgeRec, cleared, deleted, purged, faults

walVars  == <<next, inflight, occ, tail, acked, orphans, hidden, resyncing, ct, curFresh, prevFresh>>
tailRowVars == <<ct, curFresh, prevFresh>>
leafVars == <<up, cache, rp, stCp, durCp, anchor, clk, cov, snapCov, snapRows, stale, replayRequested>>
pinVars  == <<pinOff, pinHlc, hadSnap, row, purgeRec, cleared, deleted, purged>>
vars == <<next, inflight, occ, tail, acked, orphans, hidden, resyncing, ct, curFresh, prevFresh,
          up, cache, rp, stCp, durCp, anchor, clk, cov, snapCov, snapRows, stale, replayRequested,
          pinOff, pinHlc, hadSnap, row, purgeRec, cleared, deleted, purged, faults>>

Pos == -1..(MaxOff - 1)

\* The occupied offsets. A batch's start row is create-only, so its first
\* occupant keeps it until trim. An offset inside a batch is not: a batch
\* with another start can still write it, which "dup" records (issue
\* #5810). Naming the occupant is enough to see a collision (issue #5799).
durable == {o \in Offs : occ[o] # "none"}

TypeOK ==
   /\ next \in 0..MaxOff
   /\ inflight \subseteq Offs
   /\ occ \in [Offs -> {"none", "acked", "ackedMid", "ackedPrev", "late", "latePrev", "dup"}]
   /\ tail \in 0..MaxOff
   /\ acked \subseteq Offs
   /\ orphans \subseteq Offs
   /\ hidden \subseteq orphans
   /\ resyncing \in {"no", "resync", "recover"}
   /\ ct \in -1..(MaxOff - 1)
   /\ curFresh \in BOOLEAN
   /\ prevFresh \in BOOLEAN
   /\ up \in [Leaves -> BOOLEAN]
   /\ cache \in [Leaves -> SUBSET Offs]
   /\ rp \in [Leaves -> Pos]
   /\ stCp \in [Leaves -> Pos]
   /\ durCp \in [Leaves -> Pos]
   /\ anchor \in [Leaves -> Pos \cup {Discarded}]
   /\ clk \in [Leaves -> BOOLEAN]
   /\ cov \in [Leaves -> Pos \cup {NoSnap}]
   /\ snapCov \in [Leaves -> Pos \cup {NoSnap}]
   /\ snapRows \in [Leaves -> SUBSET Offs]
   /\ stale \in [Leaves -> BOOLEAN]
   /\ replayRequested \in [Leaves -> BOOLEAN]
   /\ pinOff \in [Leaves -> Pos]
   /\ pinHlc \in [Leaves -> {"zero", "clock", "gone"}]
   /\ hadSnap \in [Leaves -> BOOLEAN]
   /\ row \in [Leaves -> BOOLEAN]
   /\ purgeRec \in [Leaves -> BOOLEAN]
   /\ cleared \in [Leaves -> BOOLEAN]
   /\ deleted \subseteq Offs
   /\ purged \in BOOLEAN
   /\ faults \in 0..MaxFaults

(***************************************************************************)
(* Derived views.                                                          *)
(*                                                                         *)
(* Readable: what a reader of the stream can still get. Watermark: the     *)
(* durable-contiguous tail a cursor-advancing reader may be shown - the     *)
(* oldest in-flight offset, or the next offset when nothing is in flight   *)
(* (WalShippingWatermark). Owned(l): the acknowledged writes l owns. Cur:  *)
(* the checkpoint the leaf reports as current, the higher of its persisted *)
(* belief and its pending read position (GetCurrentCheckpointForPartition) *)
(* - a cold activation's read position restarts below the persisted slot,  *)
(* which it leaves untouched, so the two differ for a whole cold replay.   *)
(***************************************************************************)
Readable == {o \in durable : o >= tail}

\* One past the highest stored entry, never below the tail: what a recovering
\* allocator hands out next (WalOffsetAllocationCore.RecoveredNextOffset).
\* Cross-silo, recovery reads the TAIL row and only the TAIL row
\* (AzureTableWalStorageProvider.GetHighestOffsetAsync); with one silo that row
\* is exactly the highest stored offset.
RecoveredNext == IF WithCrossSiloMove THEN Max({tail, ct + 1})
                 ELSE Max({tail} \cup {o + 1 : o \in durable})

\* A reader is shown only offsets below every unsettled append (in flight or
\* abandoned) and below the offset a recovering allocator would hand out next
\* (one past the highest stored entry): a trailing hole is never exposed, so no
\* reader passes an offset a recovered allocator can reissue (issue #4621).
Watermark == Min({next, RecoveredNext} \cup inflight \cup (orphans \ hidden))

Owned(l) == {o \in acked : Owner[o] = l}

Cur(l) == IF rp[l] > stCp[l] THEN rp[l] ELSE stCp[l]

\* The leaf's activation lives on after a rebuild has emptied its projection
\* (issue #6961): its rows prove nothing about the log.
RebuildOpen(l) == up[l] /\ anchor[l] = Discarded

\* What a recovery of l from durable state alone rebuilds: the snapshot's
\* rows, then the readable WAL past the snapshot's coverage (or the whole
\* readable WAL when there is no snapshot).
Recoverable(l, o) ==
    IF snapCov[l] # NoSnap
    THEN o \in snapRows[l] \/ (o > snapCov[l] /\ o \in Readable)
    ELSE o \in Readable

\* Merge a published pin into the durable pin store (WalMaterialiserPinGrain:
\* offset and frontier both by monotone max, so nothing published can be
\* taken back).
MergePin(l, hlc, off) ==
    /\ pinOff' = [pinOff EXCEPT ![l] = IF off > @ THEN off ELSE @]
    /\ pinHlc' = [pinHlc EXCEPT ![l] = IF hlc = "clock" THEN "clock" ELSE IF @ = "gone" THEN "zero" ELSE @]

\* The GC's view of the pin store. A pin that has never left Zero with no
\* offset is a block pin and stops every trim; a real frontier with no
\* offset abstains from the offset floor; any offset joins the floor.
Blocking(l) == pinOff[l] < 0 /\ pinHlc[l] = "zero"
Floor == Min({pinOff[l] : l \in {k \in Leaves : pinOff[k] >= 0}} \cup {MaxOff})

Init ==
    /\ next = 0
    /\ inflight = {}
    /\ occ = [o \in Offs |-> "none"]
    /\ tail = 0
    /\ acked = {}
    /\ orphans = {}
    /\ hidden = {}
    /\ resyncing = "no"
    \* The store's TAIL row, and whether each provider instance's view of it
    \* is current (its cached ETag matches). Cross-silo only: with one silo the
    \* TAIL row is the highest stored offset and is not tracked separately.
    /\ ct = -1
    /\ curFresh = TRUE
    /\ prevFresh = FALSE
    /\ up = [l \in Leaves |-> TRUE]
    /\ cache = [l \in Leaves |-> {}]
    /\ rp = [l \in Leaves |-> -1]
    /\ stCp = [l \in Leaves |-> -1]
    /\ durCp = [l \in Leaves |-> -1]
    /\ anchor = [l \in Leaves |-> -1]
    /\ clk = [l \in Leaves |-> FALSE]
    /\ cov = [l \in Leaves |-> NoSnap]
    /\ snapCov = [l \in Leaves |-> NoSnap]
    /\ snapRows = [l \in Leaves |-> {}]
    /\ stale = [l \in Leaves |-> FALSE]
    \* Born, active leaves have completed replay of the initially empty WAL.
    /\ replayRequested = [l \in Leaves |-> FALSE]
    \* Every leaf is born holding a durably seeded Zero block pin
    \* (SeedDurableMaterialiserBlockPinAsync), before any write reaches it.
    /\ pinOff = [l \in Leaves |-> -1]
    /\ pinHlc = [l \in Leaves |-> "zero"]
    /\ hadSnap = [l \in Leaves |-> FALSE]
    \* Every modelled leaf was created through an explicit create path, which
    \* wrote its row before the leaf became routable (issue #4654).
    /\ row = [l \in Leaves |-> TRUE]
    /\ purgeRec = [l \in Leaves |-> FALSE]
    /\ cleared = [l \in Leaves |-> FALSE]
    /\ deleted = {}
    /\ purged = FALSE
    /\ faults = 0

(***************************************************************************)
(* Append: the allocator hands the next offset to a new write              *)
(* (WalOffsetAllocationCore.Assign). The write is in flight until its      *)
(* flush completes.                                                        *)
(***************************************************************************)
Append ==
    /\ resyncing = "no"
    /\ next < MaxOff
    /\ inflight' = inflight \cup {next}
    /\ next' = next + 1
    /\ UNCHANGED <<occ, tail, acked, resyncing>>
    /\ UNCHANGED leafVars
    /\ UNCHANGED pinVars
    /\ UNCHANGED faults
    /\ UNCHANGED <<orphans, hidden>>
    /\ UNCHANGED tailRowVars

(***************************************************************************)
(* FlushAck(o): one in-flight append's flush completes - flushes complete  *)
(* in any order - and the write is acknowledged. The owning leaf handles   *)
(* its own write, so when it is active it folds the write into its         *)
(* projection (the foreground apply); that never advances its read         *)
(* position. When the owner is not active the write is acknowledged        *)
(* without the apply, which over-approximates production (a write reaches  *)
(* an active leaf) and leaves the owner to replay it. The store's entry    *)
(* rows are create-only: a flush finding its offset already occupied - by  *)
(* an abandoned call that landed first under an allocator rewound beneath  *)
(* it - is refused; it is unacknowledged and fails the shard into its     *)
(* resync.                                                                 *)
(***************************************************************************)
\* Batch shape, cross-silo only. Entry rows are create-only per batch: keyed
\* by the batch's start offset, not per offset. A write may continue a batch
\* only after an offset this activation acknowledged.
MidOk(o) == WithCrossSiloMove /\ o > 0 /\ occ[o - 1] \in {"acked", "ackedMid", "dup"}

FlushAck(o) ==
    /\ o \in inflight
    /\ inflight' = inflight \ {o}
    /\ \E kind \in IF MidOk(o) THEN {"acked", "ackedMid"} ELSE {"acked"} :
       IF /\ ~WithCrossSiloMove \/ curFresh
          /\ occ[o] = "none" \/ (kind = "ackedMid" /\ occ[o] = "latePrev")
       THEN /\ occ' = [occ EXCEPT ![o] = IF occ[o] = "none" THEN kind ELSE "dup"]
            /\ acked' = acked \cup {o}
            \* The commit's TAIL write is conditional on the ETag this instance
            \* last saw, so it lands only over a TAIL no other writer has moved,
            \* and moves every other instance's view out of date.
            /\ ct' = IF WithCrossSiloMove THEN Max({ct, o}) ELSE ct
            /\ UNCHANGED curFresh
            /\ prevFresh' = FALSE
            /\ cache' = IF up[Owner[o]] /\ ~stale[Owner[o]]
                        THEN [cache EXCEPT ![Owner[o]] = @ \cup {o}]
                        ELSE cache
            /\ UNCHANGED resyncing
       ELSE /\ resyncing' = "resync"
            /\ UNCHANGED <<occ, acked, cache>>
            /\ UNCHANGED tailRowVars
    /\ UNCHANGED <<next, tail>>
    /\ UNCHANGED <<up, rp, stCp, durCp, anchor, clk, cov, snapCov, snapRows, stale, replayRequested>>
    /\ UNCHANGED pinVars
    /\ UNCHANGED faults
    /\ UNCHANGED <<orphans, hidden>>

(***************************************************************************)
(* ShardCrash: the WAL shard's activation is lost at any step. Every       *)
(* unflushed append is lost (none was acknowledged) and the allocator      *)
(* recovers from what the store holds: one past the highest stored offset, *)
(* never below the tail.                                                   *)
(***************************************************************************)
ShardCrash ==
    /\ faults < MaxFaults
    /\ inflight' = {}
    /\ next' = RecoveredNext
    /\ resyncing' = "no"
    /\ faults' = faults + 1
    /\ UNCHANGED <<occ, tail, acked>>
    \* The next activation's recovery reads and re-stamps TAIL, as ShardRecover.
    /\ UNCHANGED ct
    /\ curFresh' = TRUE
    /\ prevFresh' = FALSE
    /\ UNCHANGED leafVars
    /\ UNCHANGED pinVars
    \* This process's abandoned calls die with it (in-memory and file
    \* providers), or are rolled forward in order or back by the next
    \* activation's ReconcileAsync (Azure Table). A call a predecessor abandoned
    \* on another silo runs in a process this crash does not kill, so it stays
    \* in motion, still hidden.
    /\ orphans' = hidden
    /\ UNCHANGED hidden

(***************************************************************************)
(* ActivationLoss: the WAL shard's grain activation is lost on a silo that *)
(* keeps running - a deactivation, or a reactivation elsewhere. Unlike a   *)
(* process crash, every provider call it started keeps running: each      *)
(* in-flight flush loses its acknowledgement and becomes an abandoned call *)
(* in motion, with the abandoned calls already in motion. A new activation *)
(* on the same silo sees them all (WalAbandonedFlushRegistry is per        *)
(* process); one on another silo sees none of them, so they become hidden. *)
(* The new activation recovers the allocator (ShardRecover) before it      *)
(* hands out an offset (issue #5799).                                      *)
(***************************************************************************)
ActivationLoss ==
    /\ WithActivationLoss
    /\ faults < MaxFaults
    /\ inflight' = {}
    /\ orphans' = orphans \cup inflight
    /\ \E otherSilo \in IF WithCrossSiloMove THEN BOOLEAN ELSE {FALSE} :
         /\ hidden' = IF otherSilo THEN orphans \cup inflight ELSE hidden
         \* The predecessor's rows, written through its own silo's provider.
         /\ occ' = IF otherSilo
                   THEN [o \in Offs |-> CASE occ[o] \in {"acked", "ackedMid"} -> "ackedPrev"
                                          [] occ[o] = "late" -> "latePrev"
                                          [] OTHER -> occ[o]]
                   ELSE occ
         \* The predecessor's provider instance keeps its view of TAIL; the
         \* successor's instance reads TAIL when it recovers.
         /\ prevFresh' = IF otherSilo THEN curFresh ELSE prevFresh
    /\ UNCHANGED <<ct, curFresh>>
    /\ resyncing' = "recover"
    /\ faults' = faults + 1
    /\ UNCHANGED <<next, tail, acked>>
    /\ UNCHANGED leafVars
    /\ UNCHANGED pinVars

(***************************************************************************)
(* Re-seeding the allocator (issue #5799). Resync: the post-failure resync *)
(* (WalShardGrain.HandleFlushFailureAsync) waits for the later slots'      *)
(* flushes, then re-seeds the next offset from the store. ShardRecover: a  *)
(* new activation's recovery (OnActivateAsync) does the same. Neither     *)
(* waits for an abandoned call still in motion: each re-seeds to at least *)
(* the end of every one (ReseedNext), so no offset is handed out beneath  *)
(* work in motion. A call that never lands leaves a hole readers settle   *)
(* past (#4621). A hidden call (a predecessor's on another silo) cannot  *)
(* be seen, so its offset may be reissued. The TAIL commit fence then    *)
(* keeps the reissue and the call from both landing: whichever commits   *)
(* second finds TAIL moved and is refused (issue #5810).                 *)
(* Resync does not wait for a flush still in flight either: a predecessor  *)
(* of the failed batch is not awaited (its own failure handler would await *)
(* this one), and may land after the tail read or still be writing when   *)
(* the allocator is re-seeded. The re-seed starts above every in-flight    *)
(* offset too (InFlightPredecessorEndLocked, issue #6342). Cross-silo, the *)
(* re-seed still waits for the in-flight flushes: the fence's generation  *)
(* moves on at the tail read, and the flag abstraction cannot tell a flush *)
(* claimed before the read from one claimed after it.                     *)
(***************************************************************************)
ReseedNext == Max({RecoveredNext} \cup {o + 1 : o \in orphans \ hidden})

Resync ==
    /\ resyncing = "resync"
    /\ WithCrossSiloMove => inflight = {}
    /\ next' = Max({ReseedNext} \cup {o + 1 : o \in inflight})
    /\ resyncing' = "no"
    /\ UNCHANGED <<inflight, occ, tail, acked, orphans, hidden>>
    \* The re-seed's reconcile reads TAIL with its ETag (a refused conditional
    \* write's detection: the instance's fence generation moves on, so nothing
    \* it claimed before the read is ever committed) and re-stamps it, as
    \* ShardRecover does (issue #5825).
    /\ UNCHANGED ct
    /\ curFresh' = TRUE
    /\ prevFresh' = FALSE
    /\ UNCHANGED leafVars
    /\ UNCHANGED pinVars
    /\ UNCHANGED faults

ShardRecover ==
    /\ resyncing = "recover"
    /\ next' = ReseedNext
    /\ resyncing' = "no"
    /\ UNCHANGED <<inflight, occ, tail, acked, orphans, hidden>>
    \* The new activation reads TAIL with its ETag and, before it serves a
    \* read, re-stamps it: a conditional write of the same value under that
    \* ETag, retried after a re-read when it is refused. The new ETag puts
    \* every other instance's view out of date, so a predecessor's late
    \* commit is refused by the fence (issue #5825).
    /\ UNCHANGED ct
    /\ curFresh' = TRUE
    /\ prevFresh' = FALSE
    /\ UNCHANGED leafVars
    /\ UNCHANGED pinVars
    /\ UNCHANGED faults

(***************************************************************************)
(* Abandon(o): an append's flush misses its deadline, or the drain budget  *)
(* expires under it. Its acknowledgement is faulted, but the provider call *)
(* is still running and may yet land (issue #4621). The abandoned offset   *)
(* bounds the watermark until the call settles: WalAbandonedFlushRegistry. *)
(* The failed flush fails the shard into its resync.                       *)
(* LateLand(o): the abandoned call lands. A provider refuses a write at an *)
(* occupied offset (insert-only entry and manifest rows, whichever silo   *)
(* wrote the occupant) or at or below its trim watermark, so the entry     *)
(* appears only in a gap no reader has passed. SettleHole(o): the call    *)
(* settles without landing; the offset is a permanent hole, which         *)
(* readers then pass and the trim watermark distinguishes from a trim.     *)
(***************************************************************************)
Abandon(o) ==
    /\ WithAbandonedFlush
    /\ o \in inflight
    /\ faults < MaxFaults
    /\ inflight' = inflight \ {o}
    /\ orphans' = orphans \cup {o}
    /\ UNCHANGED hidden
    /\ resyncing' = IF resyncing = "no" THEN "resync" ELSE resyncing
    /\ faults' = faults + 1
    /\ UNCHANGED <<next, occ, tail, acked>>
    /\ UNCHANGED tailRowVars
    /\ UNCHANGED leafVars
    /\ UNCHANGED pinVars

LateLand(o) ==
    /\ o \in orphans
    /\ orphans' = orphans \ {o}
    /\ hidden' = hidden \ {o}
    \* A hidden call is the predecessor's: its instance commits phase 2 in
    \* arrival order, not offset order, so it may land below a row of its own
    \* (issue #5825). Its batch's start is create-only; an offset the
    \* successor wrote mid-batch is not. Either
    \* writer's commit lands only while its view of TAIL is current; otherwise
    \* the conditional TAIL write is refused and the call settles unlanded.
    /\ IF o \in hidden
       THEN IF /\ o >= tail
               /\ prevFresh
               /\ occ[o] \in {"none", "ackedMid"}
            THEN /\ occ' = [occ EXCEPT ![o] = IF occ[o] = "none" THEN "latePrev" ELSE "dup"]
                 /\ ct' = Max({ct, o})
                 /\ curFresh' = FALSE
                 /\ UNCHANGED prevFresh
            ELSE UNCHANGED <<occ, ct, curFresh, prevFresh>>
       ELSE IF /\ o >= tail
               /\ ~WithCrossSiloMove \/ curFresh
               /\ occ[o] = "none"
            THEN /\ occ' = [occ EXCEPT ![o] = "late"]
                 /\ ct' = IF WithCrossSiloMove THEN Max({ct, o}) ELSE ct
                 /\ prevFresh' = FALSE
                 /\ UNCHANGED curFresh
            ELSE UNCHANGED <<occ, ct, curFresh, prevFresh>>
    /\ UNCHANGED <<next, inflight, tail, acked, resyncing>>
    /\ UNCHANGED leafVars
    /\ UNCHANGED pinVars
    /\ UNCHANGED faults

SettleHole(o) ==
    /\ o \in orphans
    /\ orphans' = orphans \ {o}
    /\ hidden' = hidden \ {o}
    /\ UNCHANGED <<next, inflight, occ, tail, acked, resyncing>>
    /\ UNCHANGED tailRowVars
    /\ UNCHANGED leafVars
    /\ UNCHANGED pinVars
    /\ UNCHANGED faults
(***************************************************************************)
(* ReadStep(l): an active leaf reads the next entry of the shared stream   *)
(* past its read position (activation replay and the starvation drive      *)
(* both). It is shown only offsets below the watermark. A read starting    *)
(* below the tail returns the surviving suffix, so the step lands on the   *)
(* tail. The entry is folded into the projection only if l owns it, but    *)
(* the read position advances over it either way: a checkpoint is a READ  *)
(* position in a shared stream (#2270, #2692).                             *)
(***************************************************************************)
ReadFrom(l) == IF rp[l] + 1 < tail THEN tail ELSE rp[l] + 1

\* Scheduling is separate from reading. Foreground FlushAck does not arm it.
\* A resident leaf holding rows is driven by its coverage-lag timer, including
\* the never-checkpointed case; an empty floor holder is driven by the GC.
\* Finite stall thresholds and admission backoff are abstracted as delay.
\* Fairness assumes eventual admission and successful bounded slices, NOT a
\* timer that holds a permit forever or storage that never answers.
ScheduleReplay(l) ==
    /\ up[l]
    /\ ~stale[l]
    /\ ~replayRequested[l]
    /\ ReadFrom(l) < next
    /\ cache[l] # {} \/ (cache[l] = {} /\ pinOff[l] < MaxOff - 1)
    /\ replayRequested' = [replayRequested EXCEPT ![l] = TRUE]
    /\ UNCHANGED walVars
    /\ UNCHANGED <<up, cache, rp, stCp, durCp, anchor, clk, cov, snapCov, snapRows, stale>>
    /\ UNCHANGED pinVars
    /\ UNCHANGED faults

ReadStep(l) ==
    /\ up[l]
    /\ ~stale[l]
    /\ replayRequested[l]
    \* A new WAL shard activation serves no read until its recovery completes
    \* (WalShardGrain.OnActivateAsync).
    /\ resyncing # "recover"
    /\ ReadFrom(l) < Watermark
    /\ LET o == ReadFrom(l)
       IN /\ rp' = [rp EXCEPT ![l] = o]
          /\ cache' = IF o \in durable /\ Owner[o] = l
                      THEN [cache EXCEPT ![l] = @ \cup {o}]
                      ELSE cache
    \* One bounded slice per request. More work needs another trigger; a warm
    \* activation does not inherit a perpetual right to read future appends.
    /\ replayRequested' = [replayRequested EXCEPT ![l] = FALSE]
    /\ UNCHANGED walVars
    /\ UNCHANGED <<up, stCp, durCp, anchor, clk, cov, snapCov, snapRows, stale>>
    /\ UNCHANGED pinVars
    /\ UNCHANGED faults

(***************************************************************************)
(* PersistCheckpoint(l) / PersistFail(l): the leaf persists its pending    *)
(* read position. On success storage and the activation's belief both move. *)
(* On failure the commit is rolled back: the activation's belief stays at  *)
(* the last durably written checkpoint and the advance stays pending       *)
(* (#4017).                                                                *)
(***************************************************************************)
PersistCheckpoint(l) ==
    /\ up[l]
    /\ ~stale[l]
    /\ rp[l] > stCp[l]
    /\ durCp' = [durCp EXCEPT ![l] = rp[l]]
    /\ stCp' = [stCp EXCEPT ![l] = rp[l]]
    /\ clk' = [clk EXCEPT ![l] = @ \/ cache[l] # {}]
    /\ UNCHANGED walVars
    /\ UNCHANGED <<up, cache, rp, anchor, cov, snapCov, snapRows, stale, replayRequested>>
    /\ UNCHANGED pinVars
    /\ UNCHANGED faults

PersistFail(l) ==
    /\ up[l]
    /\ ~stale[l]
    /\ rp[l] > stCp[l]
    /\ faults < MaxFaults
    /\ stCp' = stCp
    /\ faults' = faults + 1
    /\ UNCHANGED walVars
    /\ UNCHANGED <<up, cache, rp, durCp, anchor, clk, cov, snapCov, snapRows, stale, replayRequested>>
    /\ UNCHANGED pinVars

(***************************************************************************)
(* Capture(l) / CaptureFail(l): the leaf captures a durable snapshot of    *)
(* its projection. Production proceeds once any partition is proven        *)
(* checkpointed (Cur >= 0) and declines a claim that covers nothing        *)
(* (#2725). The claim is the leaf's read position - what the projection     *)
(* actually holds - and the store keeps only a claim that does not regress *)
(* the coverage it already holds. Coverage is recorded in memory only from *)
(* a kept capture (#3440): a failed or declined capture records nothing.   *)
(* Production matches it since #4451 was fixed: an unanchored cache claims *)
(* only what its cold rebuild has re-read (BuildUnanchoredCoverage), and   *)
(* an anchored one its checkpoint. An activation a rebuild has emptied     *)
(* captures nothing (issue #6961): a drive may have taken its read         *)
(* position to the head of the log, but it re-read only what a trimmed log *)
(* still holds, and the snapshot it would replace may hold the rest.       *)
(***************************************************************************)
Capture(l) ==
    /\ up[l]
    /\ ~stale[l]
    /\ ~RebuildOpen(l)
    /\ Cur(l) >= 0
    /\ rp[l] >= 0
    /\ rp[l] >= snapCov[l]
    /\ snapCov' = [snapCov EXCEPT ![l] = rp[l]]
    /\ snapRows' = [snapRows EXCEPT ![l] = cache[l]]
    /\ cov' = [cov EXCEPT ![l] = rp[l]]
    /\ UNCHANGED walVars
    /\ UNCHANGED <<up, cache, rp, stCp, durCp, anchor, clk, stale, replayRequested>>
    /\ UNCHANGED pinVars
    /\ UNCHANGED faults

CaptureFail(l) ==
    /\ up[l]
    /\ ~stale[l]
    /\ Cur(l) >= 0
    /\ faults < MaxFaults
    /\ cov' = cov
    /\ faults' = faults + 1
    /\ UNCHANGED walVars
    /\ UNCHANGED <<up, cache, rp, stCp, durCp, anchor, clk, snapCov, snapRows, stale, replayRequested>>
    /\ UNCHANGED pinVars

(***************************************************************************)
(* PublishPin(l): the leaf resolves and publishes its durable materialiser *)
(* pin (LeafDurablePinCore.Resolve), which the pin store merges by          *)
(* monotone max.                                                           *)
(*                                                                         *)
(* A leaf whose clock is past Zero: an empty leaf with no checkpoint        *)
(* releases its block; otherwise the pin may authorise trimming only up to *)
(* min(persisted checkpoint, covered) - the PERSISTED checkpoint, never    *)
(* the pending one (#3476) - and a pin with nothing durably recoverable is *)
(* the Zero block pin.                                                     *)
(*                                                                         *)
(* A leaf whose clock is still Zero has never applied a write. The cursor  *)
(* mirror publishes nothing for it, but the flush paths (the starvation    *)
(* drive and the deactivation barrier) release its block once it has       *)
(* scanned through a persisted checkpoint holding no row (#3453), so a     *)
(* leaf that owns nothing cannot hold its seeded block pin forever. The    *)
(* release is bounded by the snapshot coverage the leaf holds, and with no *)
(* snapshot it does not fire at all: the block stands until a capture -    *)
(* which a checkpointed never-written leaf always reaches - records        *)
(* coverage. A release with nothing durable behind it cannot be lowered,   *)
(* and a later cold-rebuild capture can land below it; the GC then trims   *)
(* past that snapshot and the leaf latches stale on its next activation    *)
(* (#4523). Bounded this way, every published offset is at or below the    *)
(* leaf's durable coverage, which only grows (ReleaseBackedBySnapshot).    *)
(* Production matches it since #4523 was fixed (LeafDurablePinCore).       *)
(***************************************************************************)
ClockLive(l) == clk[l] \/ cache[l] # {}

\* Whether an empty projection shows that the leaf owns no row: no rebuild has
\* emptied it (issue #6961), and the log has never been given an offset. Having
\* read as far as a reader is shown is not enough. An append in flight holds that
\* point down, and an acknowledged write may lie above it (issue #6979).
ProvenEmpty(l) == ~RebuildOpen(l) /\ next = 0

NeverWrittenRelease(l) ==
    IF cov[l] < 0 THEN -1 ELSE IF cov[l] < stCp[l] THEN cov[l] ELSE stCp[l]

PublishPin(l) ==
    /\ up[l]
    /\ ~stale[l]
    /\ ClockLive(l) \/ (cache[l] = {} /\ stCp[l] >= 0)
    \* Issue #4634: the record that the leaf holds snapshot coverage reaches the
    \* leaf row before the pin that may license a trim behind that snapshot.
    /\ hadSnap' = IF SnapshotLoss
                  THEN [hadSnap EXCEPT ![l] = @ \/ cov[l] # NoSnap]
                  ELSE hadSnap
    /\ UNCHANGED <<row, purgeRec, cleared, deleted, purged>>
    /\ LET safe == IF stCp[l] < cov[l] THEN stCp[l] ELSE cov[l]
       IN IF ~ClockLive(l)
          THEN MergePin(l, "zero", NeverWrittenRelease(l))
          ELSE IF cache[l] = {} /\ Cur(l) < 0 /\ ProvenEmpty(l)
               THEN MergePin(l, "clock", -1)
               ELSE IF safe < 0
                    THEN MergePin(l, "zero", -1)
                    ELSE MergePin(l, "clock", safe)
    /\ UNCHANGED walVars
    /\ UNCHANGED leafVars
    /\ UNCHANGED faults

(***************************************************************************)
(* GcTrim: the WAL GC trims the stream's prefix. No trim at all while any  *)
(* block pin stands; otherwise it may trim every offset at or below the     *)
(* minimum published offset (the durable offset floor). A leaf abstaining *)
(* from the floor does not constrain it, which over-approximates the trim *)
(* production performs (production additionally bounds it by in-memory     *)
(* consumer cursors).                                                      *)
(***************************************************************************)
GcTrim ==
    /\ \A l \in Leaves : ~Blocking(l)
    /\ \E t \in (tail + 1)..next :
         /\ t - 1 <= Floor
         \* Never past an append still in flight. Implied while any pin holds the
         \* floor; once a purge or a row loss has retired every pin, production may
         \* trim past it, and the provider then refuses the append below its trim
         \* watermark (#4621), so it fails unacknowledged: safe, and not explored.
         /\ t <= Watermark
         /\ tail' = t
         /\ occ' = [o \in Offs |-> IF o >= t THEN occ[o] ELSE "none"]
    /\ UNCHANGED <<next, inflight, acked, resyncing>>
    /\ UNCHANGED <<orphans, hidden>>
    /\ UNCHANGED tailRowVars
    /\ UNCHANGED leafVars
    /\ UNCHANGED pinVars
    /\ UNCHANGED faults

(***************************************************************************)
(* LeafStop(l): the leaf's activation ends at any step - a crash, a silo   *)
(* restart or a deactivation. Everything in memory is lost: the projection, *)
(* the pending read position and the recorded coverage. Storage survives.   *)
(***************************************************************************)
LeafStop(l) ==
    /\ up[l]
    /\ faults < MaxFaults
    /\ up' = [up EXCEPT ![l] = FALSE]
    /\ replayRequested' = [replayRequested EXCEPT ![l] = FALSE]
    /\ cache' = [cache EXCEPT ![l] = {}]
    /\ rp' = [rp EXCEPT ![l] = -1]
    /\ stCp' = [stCp EXCEPT ![l] = durCp[l]]
    /\ cov' = [cov EXCEPT ![l] = NoSnap]
    /\ faults' = faults + 1
    /\ UNCHANGED walVars
    /\ UNCHANGED <<durCp, anchor, clk, snapCov, snapRows, stale>>
    /\ UNCHANGED pinVars

(***************************************************************************)
(* Rebuild(l) / RebuildPersisted(l) / RebuildEnded(l): the operator        *)
(* rebuilds a leaf's projection (RebuildProjectionFromWalAsync, issue      *)
(* #6961). Rebuild empties the projection and resets every checkpoint in   *)
(* memory, and keeps the snapshot, the clock and the recorded coverage.    *)
(* It then waits for its own write of the reset row (RebuildPersisted),    *)
(* and the activation ends whether that write lands or fails               *)
(* (RebuildEnded). Between the two the activation is alive: writes reach   *)
(* it, a starvation drive reads the log for it and persists a checkpoint,  *)
(* and it publishes pins. No read does, because a leaf's reads never       *)
(* interleave with a rebuild. The leaf's writes to its row are serialised, *)
(* so the reset lands before any checkpoint a drive persists after it. The *)
(* clock is counted as persisted from the first step: it is in the row     *)
(* that is being written, and counting it early only lets the leaf publish *)
(* more. An operator action, not a fault, enabled only under WithRebuild.  *)
(***************************************************************************)
Rebuild(l) ==
    /\ WithRebuild
    /\ up[l]
    /\ ~stale[l]
    /\ ~RebuildOpen(l)
    /\ cache' = [cache EXCEPT ![l] = {}]
    /\ rp' = [rp EXCEPT ![l] = -1]
    /\ stCp' = [stCp EXCEPT ![l] = -1]
    /\ anchor' = [anchor EXCEPT ![l] = Discarded]
    /\ clk' = [clk EXCEPT ![l] = ClockLive(l)]
    /\ UNCHANGED walVars
    /\ UNCHANGED <<up, durCp, cov, snapCov, snapRows, stale, replayRequested>>
    /\ UNCHANGED pinVars
    /\ UNCHANGED faults

RebuildPersisted(l) ==
    /\ RebuildOpen(l)
    /\ stCp[l] = -1
    /\ durCp' = [durCp EXCEPT ![l] = -1]
    /\ UNCHANGED walVars
    /\ UNCHANGED <<up, cache, rp, stCp, anchor, clk, cov, snapCov, snapRows, stale, replayRequested>>
    /\ UNCHANGED pinVars
    /\ UNCHANGED faults

RebuildEnded(l) ==
    /\ RebuildOpen(l)
    /\ up' = [up EXCEPT ![l] = FALSE]
    /\ replayRequested' = [replayRequested EXCEPT ![l] = FALSE]
    /\ cache' = [cache EXCEPT ![l] = {}]
    /\ rp' = [rp EXCEPT ![l] = -1]
    /\ stCp' = [stCp EXCEPT ![l] = durCp[l]]
    /\ anchor' = [anchor EXCEPT ![l] = -1]
    /\ cov' = [cov EXCEPT ![l] = NoSnap]
    /\ UNCHANGED walVars
    /\ UNCHANGED <<durCp, clk, snapCov, snapRows, stale>>
    /\ UNCHANGED pinVars
    /\ UNCHANGED faults

(***************************************************************************)
(* Activate(l): a stopped leaf activates. If it has a durable snapshot it   *)
(* rehydrates from it, records its coverage and resumes reading past the   *)
(* coverage; the fall-off detector latches the leaf stale when the WAL has *)
(* been trimmed past the first offset it still needs. Without a snapshot it *)
(* starts cold, reading the whole readable WAL, and the cold-replay guard  *)
(* latches it stale when the WAL has been trimmed past its durable          *)
(* checkpoint. Both trim tests are WalFallOffCore.IsPrefixLost.            *)
(***************************************************************************)
FallsOff(cp) == cp >= 0 /\ tail > cp + 1

\* Issue #4634: a leaf whose snapshot existed and is now gone fails closed
\* (ActivateLoadFail) instead of starting cold, whatever the persisted
\* checkpoint and whatever the WAL's tail reads. The tail is not enough: the pin
\* store keeps the trim entitlement the vanished snapshot licensed and cannot
\* lower it, so a cold rebuild that starts while the tail is still 0 can have
\* its prefix trimmed under it before it reads it.
SnapshotVanished(l) == snapCov[l] = NoSnap /\ hadSnap[l]

\* Issue #4654: a leaf whose row is gone activates only with an explicit
\* new-leaf intent from a create path, and otherwise fails closed
\* (ActivateRowless): the row carries the checkpoint and the snapshot record, so
\* a rowless cold start cannot tell a trimmed prefix from an empty one. The
\* create paths that pass the intent - tree bootstrap, a split's sibling, a
\* bulk-load seed, an append graft - each name a leaf that does not exist yet,
\* so none reaches a modelled leaf, which already exists. The one path that
\* re-creates an existing leaf is recovery after a purge, which is Recover: it
\* re-creates only a leaf carrying its own purge marker (issue #4700). The #1744
\* write-path self-heal never passes an intent. Evidence from the pin store
\* cannot stand in for the intent: the GC retires a rowless leaf's pin
\* (PinRetire), after which the leaf reads exactly like one never created.
CreateIntent(l) == FALSE

Activate(l) ==
    /\ ~up[l]
    /\ ~stale[l]
    /\ ~SnapshotVanished(l)
    /\ row[l] \/ CreateIntent(l)
    /\ replayRequested' = [replayRequested EXCEPT ![l] = TRUE]
    /\ IF snapCov[l] # NoSnap
       THEN /\ cache' = [cache EXCEPT ![l] = snapRows[l]]
            /\ rp' = [rp EXCEPT ![l] = snapCov[l]]
            /\ stCp' = [stCp EXCEPT ![l] = snapCov[l]]
            /\ anchor' = [anchor EXCEPT ![l] = snapCov[l]]
            /\ cov' = [cov EXCEPT ![l] = snapCov[l]]
            /\ IF FallsOff(snapCov[l])
               THEN /\ stale' = [stale EXCEPT ![l] = TRUE]
                    /\ up' = up
               ELSE /\ up' = [up EXCEPT ![l] = TRUE]
                    /\ stale' = stale
       ELSE /\ cache' = [cache EXCEPT ![l] = {}]
            /\ rp' = [rp EXCEPT ![l] = -1]
            /\ stCp' = [stCp EXCEPT ![l] = durCp[l]]
            /\ anchor' = [anchor EXCEPT ![l] = durCp[l]]
            /\ cov' = cov
            /\ IF FallsOff(durCp[l])
               THEN /\ stale' = [stale EXCEPT ![l] = TRUE]
                    /\ up' = up
               ELSE /\ up' = [up EXCEPT ![l] = TRUE]
                    /\ stale' = stale
    /\ UNCHANGED walVars
    /\ UNCHANGED <<durCp, clk, snapCov, snapRows>>
    \* The create path writes the row before the leaf takes a write.
    /\ row' = [row EXCEPT ![l] = TRUE]
    /\ UNCHANGED <<pinOff, pinHlc, hadSnap, purgeRec, cleared, deleted, purged>>
    /\ UNCHANGED faults

(***************************************************************************)
(* ActivateLoadFail(l): a leaf that has a durable snapshot fails to load it *)
(* (a storage fault, a cancelled load, an unreadable payload or segment).  *)
(* A failed load is not the same as no snapshot: the snapshot may be the   *)
(* only durable copy of a prefix the GC trimmed under its coverage, and    *)
(* the leaf's pin - resolved against that snapshot and never lowerable -   *)
(* keeps the GC entitled to trim that prefix for as long as a cold rebuild *)
(* would run. So the activation fails closed and is retried later, however *)
(* the WAL's tail reads at the moment of the failure: nothing changes, and *)
(* the step is a stutter. It costs no fault budget because it changes no   *)
(* state; Activate's weak fairness still forces the retry to succeed.      *)
(* Production matches it since #4450 was fixed (LeafReplayStartPolicy).    *)
(***************************************************************************)
ActivateLoadFail(l) ==
    /\ ~up[l]
    /\ ~stale[l]
    /\ snapCov[l] # NoSnap \/ SnapshotVanished(l)
    /\ UNCHANGED vars

(***************************************************************************)
(* ActivateRowless(l): a leaf whose row is gone, and which no create path *)
(* claims with a new-leaf intent, fails closed (issue #4654): nothing      *)
(* changes and the step is a stutter, costing no fault budget.            *)
(***************************************************************************)
ActivateRowless(l) ==
    /\ ~up[l]
    /\ ~row[l]
    /\ ~CreateIntent(l)
    /\ UNCHANGED vars

(***************************************************************************)
(* SnapshotVanish(l): the environment destroys a leaf's durable snapshot   *)
(* (storage loss, an operator deletion; issue #4634). It costs a fault and *)
(* is enabled only under SnapshotLoss. The leaf's live coverage and its    *)
(* published pin are untouched: nothing tells the leaf.                    *)
(***************************************************************************)
SnapshotVanish(l) ==
    /\ SnapshotLoss
    /\ snapCov[l] # NoSnap
    /\ faults < MaxFaults
    /\ snapCov' = [snapCov EXCEPT ![l] = NoSnap]
    /\ snapRows' = [snapRows EXCEPT ![l] = {}]
    /\ faults' = faults + 1
    /\ UNCHANGED walVars
    /\ UNCHANGED <<up, cache, rp, stCp, durCp, anchor, clk, cov, stale, replayRequested>>
    /\ UNCHANGED pinVars

(***************************************************************************)
(* LeafRowVanish(l): the environment destroys a leaf's row (LeafNodeState: *)
(* storage loss or an operator deletion; issue #4654) while routing and the *)
(* pin store still name the leaf. The row's checkpoint, clock and snapshot *)
(* record all go, independently of the snapshot, which SnapshotVanish can  *)
(* destroy with a second fault. The loss also ends the leaf's activation:  *)
(* a live activation would rewrite its whole row from memory on its next  *)
(* write, so the dangerous interleaving is the one where it stops first,   *)
(* and folding the stop into the fault keeps that within two faults. It    *)
(* costs a fault and is enabled only under SnapshotLoss.                   *)
(***************************************************************************)
LeafRowVanish(l) ==
    /\ SnapshotLoss
    /\ row[l]
    /\ faults < MaxFaults
    /\ row' = [row EXCEPT ![l] = FALSE]
    /\ up' = [up EXCEPT ![l] = FALSE]
    /\ replayRequested' = [replayRequested EXCEPT ![l] = FALSE]
    /\ cache' = [cache EXCEPT ![l] = {}]
    /\ rp' = [rp EXCEPT ![l] = -1]
    /\ stCp' = [stCp EXCEPT ![l] = -1]
    /\ durCp' = [durCp EXCEPT ![l] = -1]
    /\ anchor' = [anchor EXCEPT ![l] = -1]
    /\ clk' = [clk EXCEPT ![l] = FALSE]
    /\ cov' = [cov EXCEPT ![l] = NoSnap]
    /\ hadSnap' = [hadSnap EXCEPT ![l] = FALSE]
    /\ faults' = faults + 1
    /\ UNCHANGED walVars
    /\ UNCHANGED <<snapCov, snapRows, stale>>
    /\ UNCHANGED <<pinOff, pinHlc, purgeRec, cleared, deleted, purged>>

(***************************************************************************)
(* PinRetire(l): the WAL GC retires the pin of a leaf whose drive reports   *)
(* no tree id, as a rowless leaf's does (LatticeWalGcScheduler, #3101), and *)
(* its orphan sweep does the same. The entry goes: it neither blocks the    *)
(* GC nor joins the offset floor, so the GC may trim past the leaf's       *)
(* coverage. Safe only because the rowless leaf never activates again      *)
(* without a create intent. Not a fault: it is the GC's own behaviour,     *)
(* reachable only after a LeafRowVanish or a purge's row clear.            *)
(***************************************************************************)
PinRetire(l) ==
    /\ ~row[l]
    /\ pinHlc[l] # "gone"
    /\ pinOff' = [pinOff EXCEPT ![l] = -1]
    /\ pinHlc' = [pinHlc EXCEPT ![l] = "gone"]
    /\ UNCHANGED walVars
    /\ UNCHANGED leafVars
    /\ UNCHANGED <<hadSnap, row, purgeRec, cleared, deleted, purged>>
    /\ UNCHANGED faults

(***************************************************************************)
(* MarkPurge(l) / PurgeClear(l) / Recover(l): the operator's purge of a     *)
(* soft-deleted tree reaches a leaf (ClearGrainStateForPurgeAsync, the     *)
(* issue #4700 fix). It first makes the leaf's purge marker durable on its *)
(* row record (MarkPurge): that is the commit point, and the writes the    *)
(* leaf owns are deleted from then on (deleted). It then clears the row and *)
(* snapshot and, last, retires the pin, keeping the marker (PurgeClear); a  *)
(* purge stopped between the row clear and the pin retirement leaves a      *)
(* rowless leaf's pin, which the GC retires (PinRetire). Retiring the pin   *)
(* before the row clear would let the GC trim past a marked leaf whose row  *)
(* survives, which recovery keeps and which then latches stale. The mark   *)
(* and the clear are separate steps, so a purge can stop between them. Recovery after the purge (RecoverBindingAsync, from the reseed of  *)
(* RecoverTreeAsync) visits every routed leaf: a marked leaf whose row      *)
(* survived is re-bound and its marker reset; a marked rowless leaf has any *)
(* remnant snapshot deleted, its row re-created empty with a fresh Zero     *)
(* block pin (SetTreeIdAsync), and only then its marker reset; an unmarked  *)
(* rowless leaf - one the purge never reached, whose row was lost to a      *)
(* fault - is refused and stays failed closed. Operator actions, not        *)
(* faults, enabled only under SnapshotLoss.                                 *)
(***************************************************************************)
MarkPurge(l) ==
    /\ SnapshotLoss
    /\ ~purgeRec[l]
    \* One purge per behaviour bounds the instance; it may mark both leaves.
    \* It is charged to the fault budget once, so it composes with one
    \* environment fault, not two.
    /\ \/ \E k \in Leaves : purgeRec[k]
       \/ ~purged /\ faults < MaxFaults
    /\ purged' = TRUE
    /\ faults' = IF purged THEN faults ELSE faults + 1
    /\ purgeRec' = [purgeRec EXCEPT ![l] = TRUE]
    /\ deleted' = deleted \cup Owned(l)
    /\ UNCHANGED walVars
    /\ UNCHANGED leafVars
    /\ UNCHANGED <<pinOff, pinHlc, hadSnap, row, cleared>>

PurgeClear(l) ==
    /\ purgeRec[l]
    /\ row[l] \/ snapCov[l] # NoSnap
    /\ cleared' = [cleared EXCEPT ![l] = TRUE]
    /\ row' = [row EXCEPT ![l] = FALSE]
    /\ up' = [up EXCEPT ![l] = FALSE]
    /\ replayRequested' = [replayRequested EXCEPT ![l] = FALSE]
    /\ cache' = [cache EXCEPT ![l] = {}]
    /\ rp' = [rp EXCEPT ![l] = -1]
    /\ stCp' = [stCp EXCEPT ![l] = -1]
    /\ durCp' = [durCp EXCEPT ![l] = -1]
    /\ anchor' = [anchor EXCEPT ![l] = -1]
    /\ clk' = [clk EXCEPT ![l] = FALSE]
    /\ cov' = [cov EXCEPT ![l] = NoSnap]
    /\ snapCov' = [snapCov EXCEPT ![l] = NoSnap]
    /\ snapRows' = [snapRows EXCEPT ![l] = {}]
    /\ hadSnap' = [hadSnap EXCEPT ![l] = FALSE]
    /\ pinOff' = [pinOff EXCEPT ![l] = -1]
    /\ pinHlc' = [pinHlc EXCEPT ![l] = "gone"]
    /\ UNCHANGED walVars
    /\ UNCHANGED stale
    /\ UNCHANGED <<purgeRec, deleted, purged>>
    /\ UNCHANGED faults

Recover(l) ==
    /\ purgeRec[l]
    /\ purgeRec' = [purgeRec EXCEPT ![l] = FALSE]
    /\ cleared' = [cleared EXCEPT ![l] = FALSE]
    /\ IF row[l]
       THEN /\ UNCHANGED leafVars
            /\ UNCHANGED <<pinOff, pinHlc, hadSnap, row>>
       ELSE /\ row' = [row EXCEPT ![l] = TRUE]
            /\ cache' = [cache EXCEPT ![l] = {}]
            /\ rp' = [rp EXCEPT ![l] = -1]
            /\ stCp' = [stCp EXCEPT ![l] = -1]
            /\ durCp' = [durCp EXCEPT ![l] = -1]
            /\ anchor' = [anchor EXCEPT ![l] = -1]
            /\ clk' = [clk EXCEPT ![l] = FALSE]
            /\ cov' = [cov EXCEPT ![l] = NoSnap]
            /\ snapCov' = [snapCov EXCEPT ![l] = NoSnap]
            /\ snapRows' = [snapRows EXCEPT ![l] = {}]
            /\ stale' = [stale EXCEPT ![l] = FALSE]
            /\ hadSnap' = [hadSnap EXCEPT ![l] = FALSE]
            /\ pinOff' = [pinOff EXCEPT ![l] = -1]
            /\ pinHlc' = [pinHlc EXCEPT ![l] = "zero"]
            /\ UNCHANGED <<up, replayRequested>>
    /\ UNCHANGED walVars
    /\ UNCHANGED <<deleted, purged>>
    /\ UNCHANGED faults

\* PurgeSettled: a modelling device. One purge per behaviour bounds the
\* instance, so a behaviour can exhaust it after recovery with nothing left to
\* do: both leaves re-created empty over a fully trimmed stream. That is
\* quiescence, not a protocol deadlock, and this stutter keeps TLC's deadlock
\* check meaningful everywhere else.
PurgeSettled ==
    /\ purged
    /\ UNCHANGED vars

\* The instance's offsets are spent and nothing is in motion: with every one a
\* settled hole there is no write above them, so no reader may pass them (a
\* trailing hole is never exposed, #4621). In production the next write lifts
\* the watermark; the bounded instance has none, so it rests here.
OffsetsExhausted ==
    /\ next = MaxOff
    /\ inflight = {}
    /\ orphans = {}
    /\ resyncing = "no"
    /\ durable = {}
    /\ UNCHANGED vars

\* The action constraint the checked configurations apply. While a purge marker
\* is outstanding the tree is deleted and refuses data operations, so only the
\* purge, the recovery, the GC, environment faults and leaf (de)activation are
\* explored; once recovery has reset every marker, the whole lifecycle resumes.
PurgeInProgress == \E l \in Leaves : purgeRec[l]

PurgeFreezesProtocol ==
    PurgeInProgress =>
        \/ GcTrim
        \/ \E l \in Leaves :
            \/ MarkPurge(l) \/ PurgeClear(l) \/ Recover(l) \/ PinRetire(l)
            \/ LeafRowVanish(l) \/ SnapshotVanish(l) \/ LeafStop(l)
            \/ Activate(l) \/ ActivateLoadFail(l) \/ ActivateRowless(l)

(***************************************************************************)
(* ReplayFaultRearm(l): an active leaf's cold rebuild faults part-way (a   *)
(* read or apply failure inside the replay barrier) and the barrier is     *)
(* re-armed within the same activation, with the partly rebuilt projection *)
(* still in memory. The re-armed replay stays cold - it resumes from what  *)
(* it has actually re-read - so the step changes nothing and is a stutter. *)
(* Production matches it since #4467 was fixed: a pending cold rebuild     *)
(* keeps the cache unanchored, so LeafReplayStartPolicy retries it cold.   *)
(***************************************************************************)
ReplayFaultRearm(l) ==
    /\ up[l]
    /\ ~stale[l]
    /\ rp[l] < anchor[l]
    /\ UNCHANGED vars

Next ==
    \/ Append
    \/ \E o \in Offs : FlushAck(o)
    \/ \E o \in Offs : Abandon(o)
    \/ \E o \in Offs : LateLand(o)
    \/ \E o \in Offs : SettleHole(o)
    \/ ShardCrash
    \/ ActivationLoss
    \/ Resync
    \/ ShardRecover
    \/ \E l \in Leaves : ScheduleReplay(l)
    \/ \E l \in Leaves : ReadStep(l)
    \/ \E l \in Leaves : PersistCheckpoint(l)
    \/ \E l \in Leaves : PersistFail(l)
    \/ \E l \in Leaves : Capture(l)
    \/ \E l \in Leaves : CaptureFail(l)
    \/ \E l \in Leaves : PublishPin(l)
    \/ GcTrim
    \/ \E l \in Leaves : LeafStop(l)
    \/ \E l \in Leaves : Rebuild(l)
    \/ \E l \in Leaves : RebuildPersisted(l)
    \/ \E l \in Leaves : RebuildEnded(l)
    \/ \E l \in Leaves : Activate(l)
    \/ \E l \in Leaves : ActivateLoadFail(l)
    \/ \E l \in Leaves : ActivateRowless(l)
    \/ \E l \in Leaves : ReplayFaultRearm(l)
    \/ \E l \in Leaves : SnapshotVanish(l)
    \/ \E l \in Leaves : LeafRowVanish(l)
    \/ \E l \in Leaves : PinRetire(l)
    \/ \E l \in Leaves : MarkPurge(l)
    \/ \E l \in Leaves : PurgeClear(l)
    \/ \E l \in Leaves : Recover(l)
    \/ PurgeSettled
    \/ OffsetsExhausted

(***************************************************************************)
(* Fairness: the protocol's own steps are weakly fair - appends complete,  *)
(* flushes land, leaves activate, schedule requested reads, persist,       *)
(* capture and publish, and                                                *)
(* the GC runs. The fault actions are environment events and deliberately *)
(* NOT fair; faults are bounded by MaxFaults, which is the assumption that *)
(* faults do not happen for ever.                                          *)
(***************************************************************************)
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(Append)
    /\ \A o \in Offs : WF_vars(FlushAck(o))
    /\ \A o \in Offs : WF_vars(LateLand(o) \/ SettleHole(o))
    /\ WF_vars(Resync)
    /\ WF_vars(ShardRecover)
    /\ WF_vars(GcTrim)
    /\ \A l \in Leaves : WF_vars(ScheduleReplay(l))
    /\ \A l \in Leaves : WF_vars(ReadStep(l))
    /\ \A l \in Leaves : WF_vars(PersistCheckpoint(l))
    /\ \A l \in Leaves : WF_vars(Capture(l))
    /\ \A l \in Leaves : WF_vars(PublishPin(l))
    /\ \A l \in Leaves : WF_vars(Activate(l))

(***************************************************************************)
(* Safety.                                                                 *)
(***************************************************************************)

\* Every acknowledged write is recoverable from durable state: a recovery of
\* its owner from the owner's snapshot and the readable WAL rebuilds it.
AckedWriteDurable ==
    \A o \in acked : Recoverable(Owner[o], o)

\* The GC never trims an acknowledged write its owner's durable snapshot does
\* not cover (#4017's invariant).
TrimCoveredBySnapshot ==
    \A o \in acked :
        o < tail => /\ o \in snapRows[Owner[o]]
                    /\ o <= snapCov[Owner[o]]

\* An active leaf's read position never passes an acknowledged write it owns
\* that its projection does not hold: a leaf never serves a projection that
\* has silently lost a write it has read past. The single carve-out is a write
\* a purge deleted (issue #4700): the leaf's own purge marker is the commit
\* point, and recovery re-creating that leaf empty is the intended outcome. A
\* leaf the purge never reached keeps every write. An activation a rebuild has
\* emptied is outside it: no read reaches one (issue #6961).
ReadPositionHonest ==
    \A l \in Leaves : \A o \in Owned(l) \ deleted :
        (up[l] /\ ~RebuildOpen(l) /\ o <= rp[l]) => o \in cache[l]

\* No entry ever becomes readable below a reader's position: every readable
\* entry a leaf owns at or below its read position is in its projection,
\* acknowledged or not. An abandoned append that lands late (issue #4621) must
\* therefore land only above every reader.
LogPrefixApplied ==
    \A l \in Leaves : \A o \in Readable :
        (up[l] /\ ~stale[l] /\ Owner[o] = l /\ o <= rp[l]) => o \in cache[l]

\* Every leaf a purge deliberately cleared keeps its own purge marker until
\* recovery has re-created it, so recovery can always name it (issue #4700); a
\* clear without the marker, or a marker dropped first, leaves a leaf no create
\* path may ever name, failing closed for ever.
ClearRecorded ==
    \A l \in Leaves : cleared[l] => purgeRec[l]

\* No reader is ever shown an offset above a still-unfilled prefix hole.
ShippingNeverSkips ==
    \A l \in Leaves : \A o \in inflight : up[l] => rp[l] < o

\* No acknowledged offset is ever handed out again, and every assigned
\* offset is below the allocator.
OffsetContiguity ==
    /\ acked \cap inflight = {}
    /\ \A o \in acked \cup inflight : o < next

\* Every acknowledged write still occupies its offset: no other write has
\* taken it - a late-landing abandoned call, or a reissue of the offset - while
\* it is stored (issue #5799). The offset-level invariants above cannot see a
\* collision; this names the occupant.
AckedOccupies ==
    \A o \in acked : occ[o] # "none" => occ[o] \in {"acked", "ackedMid", "ackedPrev", "dup"}

\* While the shard's provider instance holds a current view of TAIL and no
\* re-seed is pending, its allocator is above TAIL: every offset it can claim
\* lies above everything committed when it last read TAIL
\* (WalShardCommitFence's guard covers its fence, issue #5810).
GuardCoversFence ==
    (WithCrossSiloMove /\ curFresh /\ resyncing = "no") => ct < next

\* No offset is ever written twice: two batches with different start offsets
\* never both hold one (issue #5810).
OffsetWrittenOnce ==
    \A o \in Offs : occ[o] # "dup"

\* The allocator never hands out an offset at or below an abandoned call still
\* in motion that the shard's activation can see: every re-seed starts above
\* them (issue #5799). A predecessor's call on another silo is invisible to it,
\* and AckedOccupies and OffsetWrittenOnce then rest on the TAIL commit fence
\* (issue #5810).
AllocatorAboveOrphans ==
    \A o \in orphans \ hidden : o < next

\* Recovery never falls off the log: no leaf ever latches stale.
RecoveryNeverFallsOffLog ==
    \A l \in Leaves : ~stale[l]

\* The activation's belief about its persisted checkpoint (state.State) is
\* either what storage holds or the anchor it started from. A failed persist
\* must not leave it claiming an advance storage never recorded (#4017). A
\* rebuild resets the belief before storage follows, which claims nothing.
PersistedBeliefHonest ==
    \A l \in Leaves : up[l] =>
        \/ stCp[l] \in {durCp[l], anchor[l]}
        \/ RebuildOpen(l) /\ stCp[l] = -1

\* Every trim entitlement the pin store has published is backed by durable
\* snapshot coverage: a published offset is at or below the leaf's coverage,
\* which only grows. The root-cause form of RecoveryNeverFallsOffLog's #4523
\* violation, and reachable with no fault at all.
ReleaseBackedBySnapshot ==
    \A l \in Leaves : pinOff[l] >= 0 => snapCov[l] >= pinOff[l]

\* The store's TAIL row never regresses (issue #5810).
TailMonotone ==
    [][ ct' >= ct ]_vars

\* A re-seeded allocator never hands out an offset a committed batch holds:
\* every stored entry lies below it (issue #5810).
RecoverNeverInsideCommitted ==
    [][ (Resync \/ ShardRecover \/ ShardCrash) => \A o \in durable : o < next' ]_vars

\* Durable snapshot coverage never regresses.
SnapshotCoverageMonotonic ==
    [][ \A l \in Leaves : snapCov'[l] >= snapCov[l] ]_vars

\* A newly published pin offset never exceeds the persisted checkpoint the
\* leaf believes at that moment: a pending advance never reaches the pin
\* store, which can never take an offset back (#3476).
PublishedPinWithinPersistedBelief ==
    [][ \A l \in Leaves : pinOff'[l] > pinOff[l] => pinOff'[l] <= stCp[l] ]_vars

(***************************************************************************)
(* Liveness.                                                               *)
(***************************************************************************)

\* Every acknowledged write is eventually materialised by its owner.
EveryAckedWriteMaterialised ==
    \A o \in Offs :
        (o \in acked) ~> (up[Owner[o]] /\ o \in cache[Owner[o]])

\* Reclamation eventually advances over the whole stream once every write
\* is in and every pin can be released.
ReclamationEventuallyAdvances ==
    <>(next = MaxOff /\ inflight \cup orphans = {} /\ durable = {})

=============================================================================
