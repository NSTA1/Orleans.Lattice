--------------------------- MODULE WalBulkSwitch ---------------------------
(***************************************************************************)
(* The bulk switch of the fenced live checkpoint advance (epic #5605): how *)
(* a bulk append's leaf N is born from the old rightmost leaf O's range,   *)
(* with a birth read position (the hint) that no record it lacks lies      *)
(* below, and with every key the range already held resolved as every WAL *)
(* reader resolves it. It is module B of five focused modules promoted    *)
(* from the design model spec/wal/design/WalLiveAdvance.tla. It assumes   *)
(* nothing, and guarantees BulkHintBound and ContestedKeyAgrees to the    *)
(* core module; the switch's fence is the core module's, through the      *)
(* hand-off module (see BulkSwitchRefinement.md, "Interface").            *)
(* Epochs, claims, routing floors, arming and the live advance belong to   *)
(* the other modules and are not modelled here.                           *)
(*                                                                         *)
(* One WAL partition, one key K in the appended range (the contention     *)
(* worst case), the old leaf O that holds K's range before the switch,    *)
(* and the appended leaf N. The steps, in production's order              *)
(* (ShardRootGrain.BulkLoad.cs and ShardRootGrain.BulkSwitch.cs):          *)
(*  - Begin: in the shard root's serial turn, store the birth hint and    *)
(*    open the switch's marker token in one write. The hint is the stored *)
(*    one of an earlier attempt, else the heads of a fence that folds the *)
(*    run's completed switches, else the heads now (#6160).               *)
(*  - Create: N is created holding the bulk entry, and the graft intent is *)
(*    persisted. N reads from the log's start until Finish.               *)
(*  - Narrow: O drains the commits it admitted (#5706), narrows its bound  *)
(*    and links N in one persist (#5654), and hands back a copy of its     *)
(*    rows in the range. A drain past its deadline narrows all the same,   *)
(*    but reports no frontier (NarrowTimeout, #7149): no hint applied.     *)
(*  - Deliver, Drop: the copy is merged into N, and only then dropped from *)
(*    O (#5610: relocate, never refuse; copy, deliver, drop).             *)
(*  - Finish: N's read position becomes the hint capped at O's read      *)
(*    frontier at the narrow (#5752), only if every row was relocated. The switch stays open for the run's batched close.        *)
(*  - Close: one fence closes every completed switch, removing its hint.  *)
(* The environment: O's pre-switch write, a commit O admits and stores in *)
(* two steps, a foreign record of K's range and O's replay of it, a crash *)
(* of the shard root, and N's replay.                                      *)
(*                                                                         *)
(* The seed (#5812, member B). N's bulk entry is a WAL record N appends    *)
(* before it is published, claiming no append epoch. Under an open switch  *)
(* it carries the bulk-seed stamp class: the shard root's routing          *)
(* generation captured after the token opened (review C1), admitted only   *)
(* on a positive match with the partition's loaded generation (C2), and    *)
(* not reported in the unstamped watermark. Every close re-claims the      *)
(* generation, so a seed still in flight from an aborted attempt is        *)
(* refused once its switch has closed. WithSkip models the never-written   *)
(* shard (B2): no root at the start, no token and no hint, the seed        *)
(* unstamped and reported; a batch write may seed a root O mid-load, and   *)
(* the publish then falls back to the switched path (review Q2). The       *)
(* guarantee to the core module is SeedCovered: every seed record is       *)
(* covered by its open marker and below its close heads, or reported, so  *)
(* every leaf that can own it is gated on it (C3, C4').                   *)
(*                                                                         *)
(* See BulkSwitchRefinement.md for the mapping to production, the         *)
(* interface, and what this model does NOT cover.                         *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

(***************************************************************************)
(* Instance. WithRun: the shard holds a completed switch of an earlier     *)
(* chunk of the run, possibly begun by this activation. WithCrash: the    *)
(* shard root may die once, before or during the graft. WithTimeout: O's  *)
(* drain may miss its deadline. NeverWritten = 1 (WithSkip): the shard    *)
(* has no root when the load begins (#5812, B2); O exists only if a batch *)
(* write seeds it.                                                         *)
(***************************************************************************)
CONSTANTS WithRun, WithCrash, WithTimeout, NeverWritten

ASSUME NeverWritten \in {0, 1}

\* #5812, B2: the shard has no root when the load begins (NeverWritten = 1).
WithSkip == NeverWritten = 1

MaxOff == 4
Offs == 0..(MaxOff - 1)
Null == -1
NoAuthor == "none"
\* p: O's write before the switch (or a batch write seeding O mid-load, WithSkip);
\* c: a commit O admits; f: a foreign record; s: N's seed of its bulk entry.
Authors == {"p", "c", "f", "s"}
\* Every close and fold raises the generation; at most five happen in a behaviour.
MaxGen == 7
\* How a seed record was admitted: under its open token, reported unstamped, or neither.
SeedClasses == {"na", "open", "reported", "none"}
Phases == {"pre", "begun", "retry", "created", "narrowed", "delivered", "dropped", "finished"}

Max(S) == CHOOSE x \in S : \A y \in S : y <= x

VARIABLES
    next,       \* the WAL allocator: the next offset it assigns
    author,     \* the author of each allocated offset; every record writes K
    rowsO,      \* the rows O holds, by the offset of the record that wrote them
    rpO,        \* O's read position: the last offset it has replayed; -1 at the start
    fO,         \* the frontier the narrow reported: O's read position when it narrowed
    narrowed,   \* O's bound is narrowed below K
    cst,        \* O's commit: "none", "flight" (allocated, not stored), "stored"
    cCounted,   \* the commit is counted among O's admitted mutations
    phase,      \* the current bulk operation's step
    hint,       \* the current operation's stored hint; Null when absent
    tokOpen,    \* the current operation's switch token is open on the marker
    prevOpen,   \* the run's earlier, completed switch is open (WithRun)
    prevHint,   \* its stored hint; Null when absent
    runActive,  \* the shard root activation has begun a switch since the run closed
    bulkAt,     \* the head when the bulk entry was stamped; Null before Begin
    copied,     \* the rows the narrow handed back, in the shard root's memory
    relocOk,    \* the narrow moved every row of the range
    nUp,        \* N has been created
    heldN,      \* the rows N holds, by the offset of the record that wrote them
    rpN,        \* N's read position: the last offset it has applied; -1 at the start
    crashed,    \* the shard root has died (WithCrash)
    oUp,        \* O exists: from the start, or seeded by a batch write mid-load (WithSkip)
    midLoad,    \* O was seeded mid-load by a batch write (WithSkip)
    skip,       \* the current attempt took the never-written path: no token, no hint
    published,  \* N is published: linked (append) or swapped in as the root (load)
    seedSt,     \* N's seed call: "none", "flight" (sent, not allocated), "done"
    seedGen,    \* the generation the seed in flight carries; 0 for an unstamped seed
    gen,        \* the shard root's routing generation as the partition has loaded it
    wm,         \* the partition's unstamped watermark; Null when nothing was reported
    closeHead,  \* the head the last close of the operation's token recorded; Null before
    seedUnder,  \* how each allocated seed record was admitted
    aborted,    \* the operation has been abandoned once before publication
    leafClose,  \* #6166: the close head N's own marker records; Null before
    shardClose, \* #6166: the shard marker retains the operation's close
    compactBulk, \* #6166: the shard marker's compacted bulk heads; Null when none
    laterFenced \* #6166: a later fence of the run has folded into the compacted bulk heads

vars == <<next, author, rowsO, rpO, fO, narrowed, cst, cCounted, phase, hint, tokOpen, prevOpen,
          prevHint, runActive, bulkAt, copied, relocOk, nUp, heldN, rpN, crashed,
          oUp, midLoad, skip, published, seedSt, seedGen, gen, wm, closeHead, seedUnder, aborted,
          leafClose, shardClose, compactBulk, laterFenced>>

seedVars == <<oUp, midLoad, skip, published, seedSt, seedGen, gen, wm, closeHead, seedUnder, aborted>>

\* #6166: where the switch's close is recorded, and what the shard marker's retention folds.
fenceVars == <<leafClose, shardClose, compactBulk, laterFenced>>

Allocated == {o \in Offs : author[o] # NoAuthor}

TypeOK ==
    /\ next \in 0..MaxOff
    /\ author \in [Offs -> Authors \cup {NoAuthor}]
    /\ rowsO \subseteq Offs
    /\ rpO \in -1..(MaxOff - 1)
    /\ fO \in -1..(MaxOff - 1)
    /\ narrowed \in BOOLEAN
    /\ cst \in {"none", "flight", "stored"}
    /\ cCounted \in BOOLEAN
    /\ phase \in Phases
    /\ hint \in {Null} \cup 0..MaxOff
    /\ tokOpen \in BOOLEAN
    /\ prevOpen \in BOOLEAN
    /\ prevHint \in {Null, 0}
    /\ runActive \in BOOLEAN
    /\ bulkAt \in {Null} \cup 0..MaxOff
    /\ copied \subseteq Offs
    /\ relocOk \in BOOLEAN
    /\ nUp \in BOOLEAN
    /\ heldN \subseteq Offs
    /\ rpN \in -1..(MaxOff - 1)
    /\ crashed \in BOOLEAN
    /\ oUp \in BOOLEAN
    /\ midLoad \in BOOLEAN
    /\ skip \in BOOLEAN
    /\ published \in BOOLEAN
    /\ seedSt \in {"none", "flight", "done"}
    /\ seedGen \in 0..MaxGen
    /\ gen \in 1..MaxGen
    /\ wm \in {Null} \cup Offs
    /\ closeHead \in {Null} \cup 0..MaxOff
    /\ seedUnder \in [Offs -> SeedClasses]
    /\ aborted \in BOOLEAN
    /\ leafClose \in {Null} \cup 0..MaxOff
    /\ shardClose \in BOOLEAN
    /\ compactBulk \in {Null} \cup 0..MaxOff
    /\ laterFenced \in BOOLEAN

(* WithRun: an earlier chunk's switch is open with its stored hint (heads  *)
(* read at the run's start, 0 here), and the activation may have begun    *)
(* the run or, after a restart, not.                                       *)
Init ==
    /\ next = 0
    /\ author = [o \in Offs |-> NoAuthor]
    /\ rowsO = {}
    /\ rpO = -1
    /\ fO = -1
    /\ narrowed = FALSE
    /\ cst = "none"
    /\ cCounted = FALSE
    /\ phase = "pre"
    /\ hint = Null
    /\ tokOpen = FALSE
    /\ prevOpen = WithRun
    /\ prevHint = IF WithRun THEN 0 ELSE Null
    /\ runActive \in IF WithRun THEN BOOLEAN ELSE {FALSE}
    /\ bulkAt = Null
    /\ copied = {}
    /\ relocOk = FALSE
    /\ nUp = FALSE
    /\ heldN = {}
    /\ rpN = -1
    /\ crashed = FALSE
    /\ oUp = ~WithSkip
    /\ midLoad = FALSE
    /\ skip = FALSE
    /\ published = FALSE
    /\ seedSt = "none"
    /\ seedGen = 0
    /\ gen = 1
    /\ wm = Null
    /\ closeHead = Null
    /\ seedUnder = [o \in Offs |-> "na"]
    /\ aborted = FALSE
    /\ leafClose = Null
    /\ shardClose = FALSE
    /\ compactBulk = Null
    /\ laterFenced = FALSE

Min2(x, y) == IF x <= y THEN x ELSE y

\* The larger of two heads, either possibly Null.
MaxN(x, y) == IF x = Null THEN y ELSE IF y = Null THEN x ELSE IF x >= y THEN x ELSE y

Alloc(a) ==
    /\ next < MaxOff
    /\ next' = next + 1
    /\ author' = [author EXCEPT ![next] = a]

(***************************************************************************)
(* The environment's writes of K.                                          *)
(***************************************************************************)

(* PreWrite: before the bulk operation begins, O takes a write of K and    *)
(* stores it with its record.                                              *)
PreWrite ==
    /\ oUp
    /\ phase = "pre"
    /\ \A o \in Offs : author[o] # "p"
    /\ Alloc("p")
    /\ rowsO' = rowsO \cup {next}
    /\ UNCHANGED <<rpO, fO, narrowed, cst, cCounted, phase, hint, tokOpen, prevOpen, prevHint, runActive,
                   bulkAt, copied, relocOk, nUp, heldN, rpN, crashed>>
    /\ UNCHANGED <<seedVars, fenceVars>>

(* CommitAlloc: O admits a write of K inside its declared span, counts it  *)
(* among its admitted mutations, and its record is allocated; it is stored *)
(* on O later (CommitStore). At any time before the narrow.                *)
CommitAlloc ==
    /\ oUp
    /\ ~narrowed
    /\ cst = "none"
    /\ Alloc("c")
    /\ cst' = "flight"
    /\ cCounted' = TRUE
    /\ UNCHANGED <<rowsO, rpO, fO, narrowed, phase, hint, tokOpen, prevOpen, prevHint, runActive,
                   bulkAt, copied, relocOk, nUp, heldN, rpN, crashed>>
    /\ UNCHANGED <<seedVars, fenceVars>>

(* CommitStore: the admitted commit is stored, and answered. After a       *)
(* narrow O does not declare K any more and stores the row on N, which     *)
(* does (#7047).                                                           *)
CommitStore ==
    /\ cst = "flight"
    /\ cst' = "stored"
    /\ LET c == CHOOSE o \in Offs : author[o] = "c"
       IN /\ rowsO' = IF narrowed THEN rowsO ELSE rowsO \cup {c}
          /\ heldN' = IF narrowed THEN heldN \cup {c} ELSE heldN
    /\ UNCHANGED <<next, author, rpO, fO, narrowed, cCounted, phase, hint, tokOpen, prevOpen, prevHint,
                   runActive, bulkAt, copied, relocOk, nUp, rpN, crashed>>
    /\ UNCHANGED <<seedVars, fenceVars>>

(* ReplayO: O replays the next record. While it declares K's range it    *)
(* holds it if another author wrote it (its own records it already        *)
(* holds); after the narrow its replay filters K out, so it passes the    *)
(* record without holding it.                                             *)
ReplayO ==
    /\ oUp
    /\ rpO + 1 < next
    /\ rpO' = rpO + 1
    /\ rowsO' = IF author[rpO + 1] \in {"f", "s"} /\ ~narrowed THEN rowsO \cup {rpO + 1} ELSE rowsO
    /\ UNCHANGED <<next, author, fO, narrowed, cst, cCounted, phase, hint, tokOpen, prevOpen, prevHint,
                   runActive, bulkAt, copied, relocOk, nUp, heldN, rpN, crashed>>
    /\ UNCHANGED <<seedVars, fenceVars>>

(* ForeignAlloc: a record of K's range by another author (a hand-off      *)
(* initiator), held only by replay: before the narrow O reaches it by its  *)
(* own replay (ReplayO), after it only N's replay does.                    *)
ForeignAlloc ==
    /\ \A o \in Offs : author[o] # "f"
    /\ Alloc("f")
    /\ UNCHANGED <<rowsO, rpO, fO, narrowed, cst, cCounted, phase, hint, tokOpen, prevOpen, prevHint, runActive,
                   bulkAt, copied, relocOk, nUp, heldN, rpN, crashed>>
    /\ UNCHANGED <<seedVars, fenceVars>>

(***************************************************************************)
(* The switch.                                                             *)
(***************************************************************************)

(* Begin (ShardRootGrain.BeginBulkSwitchAsync). The run's completed switch *)
(* is folded by one fence when the cadence is reached (any time, here) or  *)
(* when the activation holds no stored hint and has begun no run; the     *)
(* fence's heads are then the hint. The hint and the open token are one   *)
(* write.                                                                 *)
Begin ==
    /\ phase \in {"pre", "retry"}
    /\ IF WithSkip /\ ~oUp /\ ~tokOpen
       THEN \* #5812, B2: a never-written shard opens no token and stores no hint.
            /\ skip' = TRUE
            /\ UNCHANGED <<hint, tokOpen, runActive, prevOpen, prevHint, gen, closeHead>>
       ELSE /\ skip' = FALSE
            /\ \E cadence \in BOOLEAN :
                LET fold == prevOpen /\ (cadence \/ (hint = Null /\ ~runActive))
                    \* #6160: no earlier chunk's hint is reused; the fold's fence
                    \* heads and a fresh head read are both the head now.
                    h == IF hint # Null THEN hint ELSE next
                IN /\ hint' = h
                   /\ tokOpen' = TRUE
                   /\ runActive' = TRUE
                   /\ prevOpen' = (prevOpen /\ ~fold)
                   /\ prevHint' = IF fold THEN Null ELSE prevHint
                   \* The fold's fence re-claims the generation at every partition.
                   /\ gen' = IF fold /\ gen < MaxGen THEN gen + 1 ELSE gen
            /\ UNCHANGED closeHead
    /\ phase' = "begun"
    /\ bulkAt' = IF bulkAt = Null THEN next ELSE bulkAt
    /\ UNCHANGED <<next, author, rowsO, rpO, fO, narrowed, cst, cCounted, copied, relocOk, nUp, heldN, rpN,
                   crashed, oUp, midLoad, published, seedSt, seedGen, wm, seedUnder, aborted>>
    /\ UNCHANGED fenceVars

(* Create: N is created holding the bulk entry, reading from the log's     *)
(* start, and the graft intent is persisted.                               *)
Create ==
    /\ phase = "begun"
    /\ seedSt # "flight"
    /\ phase' = "created"
    /\ nUp' = TRUE
    /\ seedSt' = "flight"
    \* #5812: stamped with the generation read after the token opened (C1); the
    \* never-written path seeds unstamped.
    /\ seedGen' = IF tokOpen THEN gen ELSE 0
    /\ UNCHANGED <<next, author, rowsO, rpO, fO, narrowed, cst, cCounted, hint, tokOpen, prevOpen, prevHint,
                   runActive, bulkAt, copied, relocOk, heldN, rpN, crashed, oUp, midLoad, skip, published, gen, wm,
                   closeHead, seedUnder, aborted>>
    /\ UNCHANGED fenceVars

(* SeedAlloc (BPlusLeafGrain.MergeBulkSeedAsync, WalShardGrain's bulk-seed *)
(* admission): N's seed record is allocated, and N holds it. An unstamped  *)
(* seed is admitted and reported; a stamped one only on a positive match   *)
(* with the loaded generation (C2), and is not reported. A seed call that  *)
(* outran its caller may land here after the operation was abandoned.     *)
SeedAlloc ==
    /\ seedSt = "flight"
    /\ seedGen = 0 \/ seedGen = gen
    /\ Alloc("s")
    /\ heldN' = heldN \cup {next}
    /\ wm' = IF seedGen = 0 THEN next ELSE wm
    /\ seedUnder' = [seedUnder EXCEPT ![next] =
                        IF seedGen = 0 THEN "reported" ELSE IF tokOpen THEN "open" ELSE "none"]
    /\ seedSt' = "done"
    /\ UNCHANGED <<rowsO, rpO, fO, narrowed, cst, cCounted, phase, hint, tokOpen, prevOpen, prevHint, runActive,
                   bulkAt, copied, relocOk, nUp, rpN, crashed, oUp, midLoad, skip, published, seedGen, gen,
                   closeHead, aborted>>
    /\ UNCHANGED fenceVars

(* SeedRefused: a stamped seed whose generation a close has re-claimed     *)
(* above is refused as stale; nothing is allocated.                        *)
SeedRefused ==
    /\ seedSt = "flight"
    /\ seedGen # 0
    /\ seedGen < gen
    /\ seedSt' = "none"
    /\ UNCHANGED <<next, author, rowsO, rpO, fO, narrowed, cst, cCounted, phase, hint, tokOpen, prevOpen,
                   prevHint, runActive, bulkAt, copied, relocOk, nUp, heldN, rpN, crashed, oUp, midLoad, skip,
                   published, seedGen, gen, wm, closeHead, seedUnder, aborted>>
    /\ UNCHANGED fenceVars

(* BatchMidLoad (WithSkip; ShardRootGrain.EnsureRootSlowAsync under a      *)
(* batch write): before the load publishes, a batch write seeds a root O   *)
(* on the rootless shard and stores a write of K on it.                    *)
BatchMidLoad ==
    /\ WithSkip
    /\ ~oUp
    /\ ~published
    /\ phase \in {"begun", "created", "retry"}
    /\ Alloc("p")
    /\ oUp' = TRUE
    /\ midLoad' = TRUE
    /\ rowsO' = {next}
    /\ UNCHANGED <<rpO, fO, narrowed, cst, cCounted, phase, hint, tokOpen, prevOpen, prevHint, runActive,
                   bulkAt, copied, relocOk, nUp, heldN, rpN, crashed, skip, published, seedSt, seedGen, gen, wm,
                   closeHead, seedUnder, aborted>>
    /\ UNCHANGED fenceVars

(* Publish (ShardRootGrain.TryPublishNeverWrittenAsync, review Q2): on the *)
(* never-written path, once the seed is in, the check that the shard has   *)
(* no root and the swap are one step under the root-seed gate. If a batch  *)
(* write seeded O first, the load falls back to the switched path: the     *)
(* token opens now, with no hint, and the relocation follows (Narrow).     *)
Publish ==
    /\ phase = "created"
    /\ skip
    /\ seedSt = "done"
    /\ IF ~oUp
       THEN /\ published' = TRUE
            /\ phase' = "finished"
            /\ UNCHANGED <<tokOpen, skip>>
       ELSE /\ tokOpen' = TRUE
            /\ skip' = FALSE
            /\ UNCHANGED <<published, phase>>
    /\ UNCHANGED <<next, author, rowsO, rpO, fO, narrowed, cst, cCounted, hint, prevOpen, prevHint, runActive,
                   bulkAt, copied, relocOk, nUp, heldN, rpN, crashed, oUp, midLoad, seedSt, seedGen, gen, wm,
                   closeHead, seedUnder, aborted>>
    /\ UNCHANGED fenceVars

(* Abort: the operation's call fails before publication (a seed outran     *)
(* the response timeout, say) and its caller retries it from Begin. The    *)
(* seed may still be in flight; the token stays open until a close.        *)
Abort ==
    /\ ~aborted
    /\ phase \in {"begun", "created"}
    /\ aborted' = TRUE
    /\ phase' = "retry"
    /\ UNCHANGED <<next, author, rowsO, rpO, fO, narrowed, cst, cCounted, hint, tokOpen, prevOpen, prevHint,
                   runActive, bulkAt, copied, relocOk, nUp, heldN, rpN, crashed, oUp, midLoad, skip, published,
                   seedSt, seedGen, gen, wm, closeHead, seedUnder>>
    /\ UNCHANGED fenceVars

(* Narrow (BPlusLeafGrain.NarrowHighKeyAsync): drain the counted commits   *)
(* (only when it would narrow), narrow and link, and hand back a copy of   *)
(* the rows in the range, with its read frontier, read in the same turn.  *)
(* A resumed narrow of a narrowed leaf drains nothing, copies what it      *)
(* still holds, and reports no frontier: its replay may have passed a     *)
(* record of the range since, unheld. With no frontier, no hint is applied. *)
Narrow ==
    /\ phase = "created"
    /\ oUp
    /\ ~skip
    /\ seedSt = "done"
    /\ narrowed \/ ~(cst = "flight" /\ cCounted)
    /\ narrowed' = TRUE
    /\ copied' = rowsO
    /\ relocOk' = ~narrowed
    /\ fO' = rpO
    /\ phase' = "narrowed"
    /\ UNCHANGED <<next, author, rowsO, rpO, cst, cCounted, hint, tokOpen, prevOpen, prevHint, runActive,
                   bulkAt, nUp, heldN, rpN, crashed>>
    /\ published' = TRUE
    /\ UNCHANGED <<oUp, midLoad, skip, seedSt, seedGen, gen, wm, closeHead, seedUnder, aborted>>
    /\ UNCHANGED fenceVars

(* NarrowTimeout: the drain misses its deadline. O narrows and hands its    *)
(* rows back all the same, but reports no frontier, so no hint is applied:  *)
(* N reads the commit in flight from the log's start if O dies before it    *)
(* stores it. Until #7149 it narrowed nothing, and N lacked O's rows        *)
(* without knowing it.                                                     *)
NarrowTimeout ==
    /\ WithTimeout
    /\ phase = "created"
    /\ ~skip
    /\ ~midLoad
    /\ seedSt = "done"
    /\ ~narrowed
    /\ cst = "flight" /\ cCounted
    /\ narrowed' = TRUE
    /\ copied' = rowsO
    /\ relocOk' = FALSE
    /\ phase' = "narrowed"
    /\ UNCHANGED <<next, author, rowsO, rpO, fO, cst, cCounted, hint, tokOpen, prevOpen, prevHint,
                   runActive, bulkAt, nUp, heldN, rpN, crashed>>
    /\ published' = TRUE
    /\ UNCHANGED <<oUp, midLoad, skip, seedSt, seedGen, gen, wm, closeHead, seedUnder, aborted>>
    /\ UNCHANGED fenceVars

(* Deliver (ShardRootGrain.RelocateIntoGraftedLeavesAsync): the copy is    *)
(* merged into N with its stamps.                                          *)
Deliver ==
    /\ phase = "narrowed"
    /\ heldN' = heldN \cup copied
    /\ phase' = "delivered"
    /\ UNCHANGED <<next, author, rowsO, rpO, fO, narrowed, cst, cCounted, hint, tokOpen, prevOpen, prevHint,
                   runActive, bulkAt, copied, relocOk, nUp, rpN, crashed>>
    /\ UNCHANGED <<seedVars, fenceVars>>

(* Drop (BPlusLeafGrain.DropRelocatedRowsAsync): only once delivered, O    *)
(* drops exactly the rows it handed back.                                  *)
Drop ==
    /\ phase = "delivered"
    /\ rowsO' = rowsO \ copied
    /\ phase' = "dropped"
    /\ UNCHANGED <<next, author, rpO, fO, narrowed, cst, cCounted, hint, tokOpen, prevOpen, prevHint,
                   runActive, bulkAt, copied, relocOk, nUp, heldN, rpN, crashed>>
    /\ UNCHANGED <<seedVars, fenceVars>>

(* Finish (ShardRootGrain.FinishBulkSwitchAsync): N's read position        *)
(* becomes the stored hint only when every row was relocated, capped at   *)
(* the frontier the narrow reported (ShardRootGrain.CapAtReadFrontier,     *)
(* #5752): a record of the range O never applied is then above it, and N  *)
(* replays it. The switch stays open for the run's fence.                  *)
Finish ==
    /\ phase = "dropped"
    /\ phase' = "finished"
    /\ rpN' = IF relocOk /\ hint # Null THEN Min2(hint - 1, fO) ELSE rpN
    /\ UNCHANGED <<next, author, rowsO, rpO, fO, narrowed, cst, cCounted, hint, tokOpen, prevOpen, prevHint,
                   runActive, bulkAt, copied, relocOk, nUp, heldN, crashed>>
    /\ UNCHANGED <<seedVars, fenceVars>>

(* Close (ShardRootGrain.CloseBulkSwitchesAsync): one fence closes every   *)
(* completed switch, every open token but a pending graft's (an abandoned  *)
(* one included), and removes their hints in the same write. Ends the run. *)
Pending == phase \in {"begun", "created", "narrowed", "delivered", "dropped"}
Close ==
    /\ prevOpen \/ (tokOpen /\ ~Pending)
    /\ prevOpen' = FALSE
    /\ prevHint' = Null
    /\ tokOpen' = (tokOpen /\ Pending)
    /\ hint' = IF Pending THEN hint ELSE Null
    /\ runActive' = FALSE
    /\ UNCHANGED <<next, author, rowsO, rpO, fO, narrowed, cst, cCounted, phase, bulkAt, copied, relocOk,
                   nUp, heldN, rpN, crashed>>
    \* Every close re-claims the generation at every partition (C1), refusing a
    \* later seed of the closed switch, and records its heads.
    /\ gen' = IF gen < MaxGen THEN gen + 1 ELSE gen
    /\ closeHead' = IF tokOpen /\ ~Pending THEN next ELSE closeHead
    /\ UNCHANGED <<oUp, midLoad, skip, published, seedSt, seedGen, wm, seedUnder, aborted>>
    \* #6166 (ShardRootGrain.RecordBulkBirthClosesAsync): the fence records the
    \* operation's close on the marker of every leaf it creates - their count was
    \* stored when the switch began, so a leaf created after the close finds it
    \* there - before the shard marker's close, max-merged with a close an earlier
    \* attempt left there; the shard marker retains the close until its retention
    \* folds it. A close of the run's earlier switch only is no close of N's. The
    \* never-written load (WithSkip) stores no count.
    /\ leafClose' = IF closeHead' # closeHead /\ ~WithSkip THEN MaxN(leafClose, closeHead') ELSE leafClose
    /\ shardClose' = (shardClose \/ closeHead' # closeHead)
    /\ UNCHANGED <<compactBulk, laterFenced>>

(* Evict (HandOffMarkerCore.EvictOldestClose): the shard marker's retention *)
(* folds the operation's close into its compacted bulk heads.               *)
Evict ==
    /\ shardClose
    /\ shardClose' = FALSE
    /\ compactBulk' = MaxN(compactBulk, closeHead)
    /\ UNCHANGED <<next, author, rowsO, rpO, fO, narrowed, cst, cCounted, phase, hint, tokOpen, prevOpen,
                   prevHint, runActive, bulkAt, copied, relocOk, nUp, heldN, rpN, crashed,
                   leafClose, laterFenced>>
    /\ UNCHANGED seedVars

(* LaterFence: a later fence of the run closes switches whose ranges lie    *)
(* to the right of N's, at the head now, and the retention folds that close *)
(* into the same compacted bulk heads (#6166: the fold that held every old  *)
(* leaf of a long seed to the run's newest folded fence).                  *)
LaterFence ==
    /\ ~laterFenced
    /\ closeHead # Null
    /\ laterFenced' = TRUE
    /\ compactBulk' = MaxN(compactBulk, next)
    /\ UNCHANGED <<next, author, rowsO, rpO, fO, narrowed, cst, cCounted, phase, hint, tokOpen, prevOpen,
                   prevHint, runActive, bulkAt, copied, relocOk, nUp, heldN, rpN, crashed,
                   shardClose>>
    /\ leafClose' = leafClose
    /\ UNCHANGED seedVars

(* Crash (WithCrash): the shard root dies once. Its memory goes (the run   *)
(* run, the copy). Before the graft intent the client retries the         *)
(* operation from Begin; after it the graft resumes from the narrow.       *)
Crash ==
    /\ WithCrash
    /\ ~crashed
    /\ phase \in {"begun", "narrowed", "delivered", "dropped"}
    /\ crashed' = TRUE
    /\ runActive' = FALSE
    /\ copied' = {}
    /\ phase' = IF phase = "begun" THEN "retry" ELSE "created"
    /\ UNCHANGED <<next, author, rowsO, rpO, fO, narrowed, cst, cCounted, hint, tokOpen, prevOpen, prevHint,
                   bulkAt, relocOk, nUp, heldN, rpN>>
    /\ UNCHANGED <<seedVars, fenceVars>>

(* Replay: once its switch is finished, N applies the next record.         *)
Replay ==
    /\ phase = "finished"
    /\ rpN + 1 < next
    /\ rpN' = rpN + 1
    /\ heldN' = heldN \cup {rpN + 1}
    /\ UNCHANGED <<next, author, rowsO, rpO, fO, narrowed, cst, cCounted, phase, hint, tokOpen, prevOpen,
                   prevHint, runActive, bulkAt, copied, relocOk, nUp, crashed>>
    /\ UNCHANGED <<seedVars, fenceVars>>

(* A behaviour may stop anywhere: this is a safety model.                  *)
Stutter == UNCHANGED vars

Next ==
    \/ PreWrite
    \/ CommitAlloc
    \/ CommitStore
    \/ ForeignAlloc
    \/ ReplayO
    \/ Begin
    \/ Create
    \/ SeedAlloc
    \/ SeedRefused
    \/ BatchMidLoad
    \/ Publish
    \/ Abort
    \/ Narrow
    \/ NarrowTimeout
    \/ Deliver
    \/ Drop
    \/ Finish
    \/ Close
    \/ Crash
    \/ Replay
    \/ Evict
    \/ LaterFence
    \/ Stutter

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* The guarantees.                                                         *)
(***************************************************************************)

(* N's read position is at or below every record of its range it does not *)
(* hold: from its birth, when the read position becomes the hint and the  *)
(* relocated rows are held, through its replay.                           *)
BulkHintBound == nUp => \A o \in Allocated : o <= rpN => o \in heldN

(* #7149: once the switch is finished, N holds every row of its range that  *)
(* O held, and every write that was answered. BulkHintBound alone lets N    *)
(* lack one above its read position. N reads it from the log some day, but  *)
(* a delete or a create-only write that comes first decides without it.     *)
ConfirmedRowsReachN ==
    phase = "finished" =>
        /\ rowsO \subseteq heldN
        /\ \A o \in Allocated : (author[o] = "p" \/ (author[o] = "c" /\ cst = "stored")) => o \in heldN

(* The contested key (#5610). The entry at offset o has version Ver(o).    *)
(* The bulk entry is stamped on the shard root's clock when its chunk is   *)
(* appended, so its order against a concurrent write is arbitrary; the     *)
(* model fixes it between the records allocated before Begin and those     *)
(* after. N and every WAL reader hold the bulk entry, and each resolves K  *)
(* last-writer-wins by version up to N's read position: N over the rows it *)
(* holds, a reader over every record. Top is the winning offset, -1 the    *)
(* bulk value.                                                             *)
Ver(o) == 2 * o + 2
BulkVer == 2 * bulkAt + 1
Top(S) == IF S = {} \/ BulkVer > Ver(Max(S)) THEN -1 ELSE Max(S)
OwnerRank == Top({o \in heldN : o <= rpN /\ author[o] # "s"})
ReaderRank == Top({o \in Allocated : o <= rpN /\ author[o] # "s"})

(* The owner resolves the contested key to the value every WAL reader     *)
(* resolves: last writer wins by version, the later-stamped write wins.   *)
ContestedKeyAgrees == nUp => OwnerRank = ReaderRank

(* A stored hint belongs to an open switch: the hint and the token are     *)
(* stored in one write and removed in one write, so no closed switch       *)
(* leaves a hint a resume could adopt.                                     *)
HintOnlyWhileOpen ==
    /\ hint # Null => tokOpen
    /\ prevHint # Null => prevOpen

(* #5812, the guarantee to the core module (C1, C3, C4'): every seed       *)
(* record is admitted under its switch's open token and lies below the     *)
(* heads its close records, or is reported in the unstamped watermark. A  *)
(* leaf that can own a seeded row, the old root's included, is held on the *)
(* marker until it reads to those heads, or reads past every reported      *)
(* offset before it arms, so no live advance passes a seed it has not read. *)
SeedCovered ==
    \A o \in Allocated : author[o] = "s" =>
        \/ seedUnder[o] = "reported" /\ wm # Null /\ o <= wm
        \/ seedUnder[o] = "open" /\ (tokOpen \/ (closeHead # Null /\ o < closeHead))

(* #5812, review Q2: a load published over a root a batch write seeded     *)
(* while it ran has relocated that root: the root was narrowed (its rows    *)
(* copied, its admissions drained) under the switch, never overwritten.    *)
ReplacedRootRelocated == published /\ midLoad => narrowed

(* #5833, the guarantee to the core module under the lazy arm: a switch's *)
(* close records the allocator head at its re-claim, so its head is above *)
(* every record allocated before the close, the range's earlier records    *)
(* and the seeds alike. The core's bulk-born leaf, which no longer replays *)
(* to a claim head, relies on it for the records it does not hold.        *)
SwitchCloseCoversPriorAllocations ==
    [][closeHead' # closeHead => \A o \in Allocated : o < closeHead']_vars

(* #6166: the head N must have read to before it may pass, without reading, *)
(* a record it does not hold. A leaf whose own marker holds its birth close *)
(* reads that close and none of the shard's bulk-switch closes; any other    *)
(* reads the shard's retained close and its compacted bulk heads.           *)
ShardRequired == MaxN(IF shardClose THEN closeHead ELSE Null, compactBulk)
RequiredN == IF leafClose # Null THEN leafClose ELSE ShardRequired

(* #6166, the guarantee to the core module: N is never held below the head  *)
(* its switch's close recorded, wherever that close is recorded and however *)
(* the shard marker's retention folds it.                                   *)
BirthCloseHeld == (nUp /\ closeHead # Null) => (RequiredN # Null /\ RequiredN >= closeHead)

(* #6166, the cost the separation buys: a later fence of the run, folded by *)
(* the shard marker's retention, never holds N past the head its own        *)
(* switch's close recorded. Its mutation is the pre-#6166 behaviour, in     *)
(* which every leaf read the shard's compacted heads and an old leaf of a   *)
(* long seed replayed to the run's newest folded fence.                     *)
EvictionSparesBirthClose == leafClose # Null => RequiredN <= closeHead
=============================================================================
