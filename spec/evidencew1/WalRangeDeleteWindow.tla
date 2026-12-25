------------------------ MODULE WalRangeDeleteWindow ------------------------
(***************************************************************************)
(* One range-delete token per burst, refined by the fence's own row        *)
(* (#6941). HandOffFenceCopy checks one owner's marker; this module checks  *)
(* the marker a leaf is shown when it is a union of two rows:              *)
(*  - the shard's marker row, where a burst of range deletes opens one     *)
(*    ordinary token over the whole key range, the window's;               *)
(*  - the tree's range-delete fence row, whose window field names that     *)
(*    token and holds the deletes open under it, each with its range, and  *)
(*    their closes, each with its range and heads.                         *)
(* A shard root refines the token by the window when, and only when, the   *)
(* fence's row names it. Any other token over the whole range holds every  *)
(* leaf.                                                                   *)
(*                                                                         *)
(* The tree has two shards, the second of which may join while a window is *)
(* open. The fence may be taken over by a build that predates the window:  *)
(* it sees the window's token as a plain intent, drops the window field on *)
(* its next write, and does not know the deletes under it.                 *)
(*                                                                         *)
(* HandOffBound is HandOffFenceCopy's own, instantiated once per shard and  *)
(* key range over the projected view.                                      *)
(*                                                                         *)
(* See RangeDeleteWindowRefinement.md for the mapping to production and    *)
(* what this model does NOT cover.                                         *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

(***************************************************************************)
(* Instance. Grows lets the second shard join; SameRange gives both        *)
(* deletes one range; MaxTakeovers bounds the fence's activations after    *)
(* the first; WithOldFence lets one of them predate the window; WithReader *)
(* adds a leaf's two-row view read.                                        *)
(***************************************************************************)
CONSTANTS Grows, SameRange, MaxTakeovers, WithOldFence, WithReader

Shards == {1, 2}
Deletes == {1, 2}
Ranges == {1, 2}
Wins == {11, 12}
Tokens == Deletes \cup Wins
NoWin == 0
Rng(d) == IF SameRange THEN 1 ELSE d
MaxOff == 3
Offs == 0..(MaxOff - 1)
MaxGen == 9

VARIABLES
    next,    \* the WAL partition's allocator: the next offset it assigns
    author,  \* the delete whose stamped record each offset holds, else 0
    entry,   \* the WAL shard's durable entry for the range-delete initiator
    map,     \* the tree's shards
    (* The fence's durable row. *)
    gen,     \* the range-delete generation
    int,     \* each intent: "none", "open", "closing", "claimed" (its close's
             \* heads are read, in memory only)
    ishard,  \* the shards each intent names
    win,     \* the token the window field names, or NoWin
    wdel,    \* the deletes open under the window, those closing included
    wcl,     \* those of them whose close is under way
    whead,   \* per range, the highest head a close under the window recorded
    wend,    \* the window is closing
    (* The fence's activation. *)
    ver,     \* "new", or "old": a build that predates the window
    conf,    \* the shards it has itself seen the window's token open on
    ihead,   \* the head a claimed plain intent's close records
    takes,   \* takeovers so far
    (* Each shard's marker row. *)
    tok,     \* the open tokens
    shut,    \* the tokens recorded closed; one is never opened again
    shead,   \* per range, the highest head a close recorded
    (* The deletes and their walks. *)
    dst,     \* "idle", "asked" (recorded in the row), "handed" (given a generation)
    list,    \* the shards the delete fans out to
    wst,     \* its walk's append: "idle", "pend", "rejected", "done"
    stamp,   \* the generation that append carries
    (* A leaf's view read: the shard's row, then the fence's. *)
    rst,     \* "idle" or "shard": the shard's row has been read
    rd,      \* what it held for the leaf
    rbad     \* ghost: a finished read let a leaf past a record it must replay

fenceRow == <<gen, int, ishard, win, wdel, wcl, whead, wend>>
act == <<ver, conf, ihead, takes>>
markers == <<tok, shut, shead>>
walks == <<dst, list, wst, stamp>>
reader == <<rst, rd, rbad>>
wal == <<next, author, entry>>
vars == <<wal, map, fenceRow, act, markers, walks, reader>>

Max2(x, y) == IF x >= y THEN x ELSE y
Covers(t, r) == t \in Wins \/ Rng(t) = r
NoRead == [s |-> 1, r |-> 1, upTo |-> 0, wins |-> {}, held |-> FALSE, head |-> 0]

TypeOK ==
    /\ next \in 0..MaxOff
    /\ author \in [Offs -> {0} \cup Deletes]
    /\ entry \in 0..MaxGen
    /\ map \in {{1}, {1, 2}}
    /\ gen \in 1..MaxGen
    /\ int \in [Tokens -> {"none", "open", "closing", "claimed"}]
    /\ ishard \in [Tokens -> SUBSET Shards]
    /\ win \in Wins \cup {NoWin}
    /\ wdel \in SUBSET Deletes
    /\ wcl \in SUBSET wdel
    /\ whead \in [Ranges -> 0..MaxOff]
    /\ wend \in BOOLEAN
    /\ ver \in {"new", "old"}
    /\ conf \in SUBSET Shards
    /\ ihead \in [Tokens -> 0..MaxOff]
    /\ takes \in 0..MaxTakeovers
    /\ tok \in [Shards -> SUBSET Tokens]
    /\ shut \in [Shards -> SUBSET Tokens]
    /\ shead \in [Shards -> [Ranges -> 0..MaxOff]]
    /\ dst \in [Deletes -> {"idle", "asked", "handed"}]
    /\ list \in [Deletes -> SUBSET Shards]
    /\ wst \in [Deletes -> {"idle", "pend", "rejected", "done"}]
    /\ stamp \in [Deletes -> 0..MaxGen]
    /\ rst \in {"idle", "shard"}
    /\ rd \in [s : Shards, r : Ranges, upTo : 0..MaxOff, wins : SUBSET Wins,
               held : BOOLEAN, head : 0..MaxOff]
    /\ rbad \in BOOLEAN

(***************************************************************************)
(* The view a leaf owning range r on shard s is shown: the window's token  *)
(* is replaced by the window's open deletes and closes when the fence's    *)
(* row names it, and otherwise stands as it is.                            *)
(***************************************************************************)
TokenHolds(t, r) ==
    IF t \in Wins
    THEN IF t = win THEN \E d \in wdel : Rng(d) = r ELSE TRUE
    ELSE Rng(t) = r
Held(s, r) == \E t \in tok[s] : TokenHolds(t, r)
Head(s, r) == Max2(shead[s][r], IF win \in tok[s] THEN whead[r] ELSE 0)

\* The stamped records a leaf owning range r on shard s must replay.
MustReplay(s, r, o) == author[o] # 0 /\ Rng(author[o]) = r /\ s \in list[author[o]]

View(s, r) == INSTANCE HandOffFenceCopy WITH
    hoOpen <- Held(s, r),
    hoClosedAt <- Head(s, r),
    author <- [o \in Offs |-> IF MustReplay(s, r, o) THEN "g" ELSE "none"],
    mInit <- TRUE, pend <- FALSE, next <- next,
    WithBatch <- FALSE, MaxWindows <- 1, WithRestart <- FALSE, WithTreeWalk <- TRUE,
    WithLegacyHandOff <- FALSE, WithPreArm <- FALSE, WithStaleDonor <- FALSE,
    WithRearmRace <- FALSE, WithDeferredClose <- FALSE, WithDonorFence <- FALSE,
    windows <- 0, fAdmit <- FALSE, fpend <- FALSE, fkind <- "point", fstamp <- 0,
    fEpoch <- 1, fFence <- 1, restarted <- FALSE, gst <- "idle", gstamp <- 0,
    closing <- FALSE, gate <- TRUE, hfly <- FALSE, resumed <- FALSE,
    eRow <- 0, liveArmed <- TRUE, sNarrowed <- FALSE, dst <- "idle", dEpoch <- 0,
    dpend <- FALSE, dstamp <- 0, bst <- "idle", bRead <- 0, dRetried <- FALSE,
    lpend <- FALSE, lstamp <- 0, lUsed <- FALSE, relEpoch <- 0, lEpoch <- 0,
    lCached <- 0, lClaim <- 0, lAllow <- FALSE, lStamped <- FALSE, lDead <- FALSE,
    lStuck <- FALSE, dupRaised <- FALSE, lBumped <- FALSE, lStaleLeaf <- FALSE,
    lProbeFailed <- FALSE, dfStage <- "none", pendGen <- 0

Init ==
    /\ next = 0
    /\ author = [o \in Offs |-> 0]
    /\ entry = 1
    /\ map = {1}
    /\ gen = 1
    /\ int = [t \in Tokens |-> "none"]
    /\ ishard = [t \in Tokens |-> {}]
    /\ win = NoWin
    /\ wdel = {}
    /\ wcl = {}
    /\ whead = [r \in Ranges |-> 0]
    /\ wend = FALSE
    /\ ver = "new"
    /\ conf = {}
    /\ ihead = [t \in Tokens |-> 0]
    /\ takes = 0
    /\ tok = [s \in Shards |-> {}]
    /\ shut = [s \in Shards |-> {}]
    /\ shead = [s \in Shards |-> [r \in Ranges |-> 0]]
    /\ dst = [d \in Deletes |-> "idle"]
    /\ list = [d \in Deletes |-> {}]
    /\ wst = [d \in Deletes |-> "idle"]
    /\ stamp = [d \in Deletes |-> 0]
    /\ rst = "idle"
    /\ rd = NoRead
    /\ rbad = FALSE

(* The second shard joins the map: an adaptive split or a reshard.         *)
MapGrows ==
    /\ Grows
    /\ map = {1}
    /\ map' = {1, 2}
    /\ UNCHANGED <<wal, fenceRow, act, markers, walks, reader>>

(***************************************************************************)
(* The current fence.                                                      *)
(***************************************************************************)

(* RecordDelete: one row write records the delete, its shards, and - for   *)
(* the first delete of a burst - a new window and its token's intent. The  *)
(* token's intent always names every shard the window is opened on, so a   *)
(* fence that knows only the intent closes it everywhere. A closing window *)
(* takes no delete.                                                        *)
FreshWins == {w \in Wins : int[w] = "none" /\ \A s \in Shards : w \notin shut[s]}

RecordDelete(d) ==
    /\ ver = "new"
    /\ dst[d] = "idle"
    /\ ~wend
    /\ win # NoWin \/ FreshWins # {}
    /\ LET w == IF win # NoWin THEN win ELSE CHOOSE f \in FreshWins : \A g \in FreshWins : f <= g IN
        /\ win' = w
        /\ int' = [int EXCEPT ![w] = "open"]
        /\ ishard' = [ishard EXCEPT ![w] = @ \cup map]
    /\ wdel' = wdel \cup {d}
    /\ dst' = [dst EXCEPT ![d] = "asked"]
    /\ list' = [list EXCEPT ![d] = map]
    /\ UNCHANGED <<gen, wcl, whead, wend, wst, stamp>>
    /\ UNCHANGED <<wal, map, act, markers, reader>>

\* A shard root opens a token unless it has recorded that token closed.
OpenOn(s, t) == tok' = [tok EXCEPT ![s] = IF t \in shut[s] THEN @ ELSE @ \cup {t}]

(* OpenWindowOn: the fence opens the window's token on a shard this        *)
(* activation has not confirmed.                                           *)
OpenWindowOn(s) ==
    /\ ver = "new"
    /\ win # NoWin
    /\ ~wend
    /\ s \in ishard[win]
    /\ s \notin conf
    /\ OpenOn(s, win)
    /\ conf' = conf \cup {s}
    /\ UNCHANGED <<ver, ihead, takes, shut, shead>>
    /\ UNCHANGED <<wal, map, fenceRow, walks, reader>>

(* LateOpen: an open that was sent again arrives after the token was       *)
(* closed. The shard has it recorded, and nothing changes.                 *)
LateOpen(s, t) ==
    /\ t \in shut[s]
    /\ OpenOn(s, t)
    /\ UNCHANGED <<shut, shead, act>>
    /\ UNCHANGED <<wal, map, fenceRow, walks, reader>>

(* HandOut: only then is the delete given the current generation, and its  *)
(* walk admitted under it.                                                 *)
HandOut(d) ==
    /\ ver = "new"
    /\ dst[d] = "asked"
    /\ d \in wdel \ wcl
    /\ list[d] \subseteq conf
    /\ dst' = [dst EXCEPT ![d] = "handed"]
    /\ wst' = [wst EXCEPT ![d] = "pend"]
    /\ stamp' = [stamp EXCEPT ![d] = gen]
    /\ UNCHANGED list
    /\ UNCHANGED <<wal, map, fenceRow, act, markers, reader>>

(* CloseDeletes / RecordCloses: a coalesced close (#6940) of any deletes   *)
(* open under the window, at any time. It raises the generation and marks  *)
(* them closing in one write, then claims it, which raises the WAL shard's *)
(* entry and reads a head above every stamped record in one step, and      *)
(* records that head for their ranges in the window. No shard is called.   *)
CloseDeletes ==
    /\ ver = "new"
    /\ win # NoWin
    /\ wcl = {}
    /\ \E ds \in SUBSET wdel \ {{}} : wcl' = ds
    /\ gen' = gen + 1
    /\ UNCHANGED <<int, ishard, win, wdel, whead, wend>>
    /\ UNCHANGED <<wal, map, act, markers, walks, reader>>

\* The weakest head a claim allows is just above every stamped record, and only
\* stamped records are allocated here, so it is the allocator's head.
ClaimHead == next

RecordCloses ==
    /\ ver = "new"
    /\ wcl # {}
    /\ entry' = Max2(entry, gen)
    /\ whead' = [r \in Ranges |->
        IF \E d \in wcl : Rng(d) = r THEN Max2(whead[r], ClaimHead) ELSE whead[r]]
    /\ wdel' = wdel \ wcl
    /\ wcl' = {}
    /\ UNCHANGED <<gen, int, ishard, win, wend, next, author>>
    /\ UNCHANGED <<map, act, markers, walks, reader>>

(* EndWindow / HandOver / ForgetWindow: an idle window is marked closing,  *)
(* its ranged closes are handed to one shard's row at a time in the write  *)
(* that removes the token there, and the row forgets it once every shard   *)
(* has them.                                                               *)
EndWindow ==
    /\ ver = "new"
    /\ win # NoWin
    /\ wdel = {}
    /\ ~wend
    /\ wend' = TRUE
    /\ UNCHANGED <<gen, int, ishard, win, wdel, wcl, whead>>
    /\ UNCHANGED <<wal, map, act, markers, walks, reader>>

HandOver(s) ==
    /\ ver = "new"
    /\ wend
    /\ win \notin shut[s]
    /\ s \in ishard[win]
    /\ tok' = [tok EXCEPT ![s] = @ \ {win}]
    /\ shut' = [shut EXCEPT ![s] = @ \cup {win}]
    /\ shead' = [shead EXCEPT ![s] = [r \in Ranges |-> Max2(shead[s][r], whead[r])]]
    /\ UNCHANGED <<wal, map, fenceRow, act, walks, reader>>

ForgetWindow ==
    /\ ver = "new"
    /\ wend
    /\ \A s \in ishard[win] : win \in shut[s]
    /\ int' = [int EXCEPT ![win] = "none"]
    /\ ishard' = [ishard EXCEPT ![win] = {}]
    /\ win' = NoWin
    /\ whead' = [r \in Ranges |-> 0]
    /\ wend' = FALSE
    /\ conf' = {}
    /\ UNCHANGED <<gen, wdel, wcl, ver, ihead, takes>>
    /\ UNCHANGED <<wal, map, markers, walks, reader>>

(***************************************************************************)
(* A fence that predates the window, and the plain intents either build    *)
(* closes: the older fence's own deletes, and a window's token whose       *)
(* window field was dropped.                                               *)
(***************************************************************************)

\* An older fence's row write keeps every field it knows and drops the window.
DropsWindow ==
    IF ver = "old"
    THEN /\ win' = NoWin
         /\ wdel' = {}
         /\ wcl' = {}
         /\ whead' = [r \in Ranges |-> 0]
         /\ wend' = FALSE
    ELSE UNCHANGED <<win, wdel, wcl, whead, wend>>

(* OldOpen: the older fence records a delete as its own intent, including  *)
(* one whose caller asked the previous activation and retries. A delete's  *)
(* id is opened once.                                                      *)
OldOpen(d) ==
    /\ ver = "old"
    /\ dst[d] \in {"idle", "asked"}
    /\ int[d] = "none"
    /\ \A s \in Shards : d \notin shut[s]
    /\ int' = [int EXCEPT ![d] = "open"]
    /\ ishard' = [ishard EXCEPT ![d] = map]
    /\ dst' = [dst EXCEPT ![d] = "asked"]
    /\ list' = [list EXCEPT ![d] = map]
    /\ DropsWindow
    /\ UNCHANGED <<gen, wst, stamp>>
    /\ UNCHANGED <<wal, map, act, markers, reader>>

OldOpenOn(d, s) ==
    /\ ver = "old"
    /\ int[d] = "open"
    /\ s \in ishard[d]
    /\ d \notin tok[s]
    /\ OpenOn(s, d)
    /\ UNCHANGED <<shut, shead>>
    /\ UNCHANGED <<wal, map, fenceRow, act, walks, reader>>

OldHandOut(d) ==
    /\ ver = "old"
    /\ int[d] = "open"
    /\ dst[d] = "asked"
    /\ \A s \in list[d] : d \in tok[s]
    /\ dst' = [dst EXCEPT ![d] = "handed"]
    /\ wst' = [wst EXCEPT ![d] = "pend"]
    /\ stamp' = [stamp EXCEPT ![d] = gen]
    /\ UNCHANGED list
    /\ UNCHANGED <<wal, map, fenceRow, act, markers, reader>>

(* PlainClose / PlainClaim / PlainCloseOn / PlainForget: an intent no      *)
(* window names is closed at its deadline or its caller's request, as      *)
(* before the window: mark it closing with the generation raised, claim,   *)
(* close its token shard by shard with the claim's head, forget it.        *)
PlainClose(t) ==
    /\ int[t] = "open"
    /\ ver = "old" \/ t # win
    /\ int' = [int EXCEPT ![t] = "closing"]
    /\ gen' = gen + 1
    /\ DropsWindow
    /\ UNCHANGED ishard
    /\ UNCHANGED <<wal, map, act, markers, walks, reader>>

PlainClaim(t) ==
    /\ int[t] = "closing"
    /\ int' = [int EXCEPT ![t] = "claimed"]
    /\ entry' = Max2(entry, gen)
    /\ ihead' = [ihead EXCEPT ![t] = ClaimHead]
    /\ DropsWindow
    /\ UNCHANGED <<gen, ishard, next, author, ver, conf, takes>>
    /\ UNCHANGED <<map, markers, walks, reader>>

PlainCloseOn(t, s) ==
    /\ int[t] = "claimed"
    /\ s \in ishard[t]
    /\ t \notin shut[s]
    /\ tok' = [tok EXCEPT ![s] = @ \ {t}]
    /\ shut' = [shut EXCEPT ![s] = @ \cup {t}]
    /\ shead' = [shead EXCEPT ![s] =
        [r \in Ranges |-> IF Covers(t, r) THEN Max2(shead[s][r], ihead[t]) ELSE shead[s][r]]]
    /\ UNCHANGED <<wal, map, fenceRow, act, walks, reader>>

PlainForget(t) ==
    /\ int[t] = "claimed"
    /\ \A s \in ishard[t] : t \in shut[s]
    /\ int' = [int EXCEPT ![t] = "none"]
    /\ ishard' = [ishard EXCEPT ![t] = {}]
    /\ ihead' = [ihead EXCEPT ![t] = 0]
    /\ DropsWindow
    /\ UNCHANGED <<gen, ver, conf, takes>>
    /\ UNCHANGED <<wal, map, markers, walks, reader>>

(* TakeOver: another activation of the fence, of either build, takes over. *)
(* Everything in memory is gone: what it has confirmed, and the heads of a *)
(* claim whose close had not finished, which it claims again.              *)
TakeOver(v) ==
    /\ takes < MaxTakeovers
    /\ v = "old" => WithOldFence
    /\ takes' = takes + 1
    /\ ver' = v
    /\ conf' = {}
    /\ ihead' = [t \in Tokens |-> 0]
    /\ int' = [t \in Tokens |-> IF int[t] = "claimed" THEN "closing" ELSE int[t]]
    /\ UNCHANGED <<gen, ishard, win, wdel, wcl, whead, wend>>
    /\ UNCHANGED <<wal, map, markers, walks, reader>>

(***************************************************************************)
(* The walks. A walk stands for every shard's walk of its delete: all of   *)
(* them carry one generation, and every shard's leaves replay its record.  *)
(***************************************************************************)
WalkAllocates(d) ==
    /\ wst[d] = "pend"
    /\ stamp[d] >= entry
    /\ next < MaxOff
    /\ wst' = [wst EXCEPT ![d] = "done"]
    /\ author' = [author EXCEPT ![next] = d]
    /\ next' = next + 1
    /\ stamp' = [stamp EXCEPT ![d] = 0]
    /\ UNCHANGED <<entry, dst, list>>
    /\ UNCHANGED <<map, fenceRow, act, markers, reader>>

WalkRejected(d) ==
    /\ wst[d] = "pend"
    /\ stamp[d] < entry
    /\ wst' = [wst EXCEPT ![d] = "rejected"]
    /\ stamp' = [stamp EXCEPT ![d] = 0]
    /\ UNCHANGED <<dst, list>>
    /\ UNCHANGED <<wal, map, fenceRow, act, markers, reader>>

\* The fence's open check, by delete id: an older fence knows only intents.
IsOpen(d) == int[d] = "open" \/ (ver = "new" /\ d \in wdel \ wcl)

(* WalkRestamps / WalkUnstamped: a rejected walk asks the fence whether its *)
(* own delete is still open. If so it goes on under the current            *)
(* generation, and otherwise unstamped, which is admitted and reported     *)
(* and which the offsets here leave out.                                   *)
WalkRestamps(d) ==
    /\ wst[d] = "rejected"
    /\ IsOpen(d)
    /\ wst' = [wst EXCEPT ![d] = "pend"]
    /\ stamp' = [stamp EXCEPT ![d] = gen]
    /\ UNCHANGED <<dst, list>>
    /\ UNCHANGED <<wal, map, fenceRow, act, markers, reader>>

WalkUnstamped(d) ==
    /\ wst[d] = "rejected"
    /\ ~IsOpen(d)
    /\ wst' = [wst EXCEPT ![d] = "done"]
    /\ UNCHANGED <<dst, list, stamp>>
    /\ UNCHANGED <<wal, map, fenceRow, act, markers, reader>>

(***************************************************************************)
(* A leaf's view read (WithReader): the shard's row first, then the        *)
(* fence's, in a read that starts after it. A finished read must hold the  *)
(* leaf, or give it a head above every stamped record it must replay that  *)
(* was allocated before the read began.                                    *)
(***************************************************************************)
ReadShardRow(s, r) ==
    /\ WithReader
    /\ rst = "idle"
    /\ s \in map
    /\ rst' = "shard"
    /\ rd' = [s |-> s, r |-> r, upTo |-> next, wins |-> tok[s] \cap Wins,
              held |-> \E t \in tok[s] \ Wins : Rng(t) = r, head |-> shead[s][r]]
    /\ UNCHANGED rbad
    /\ UNCHANGED <<wal, map, fenceRow, act, markers, walks>>

ReadFenceRow ==
    /\ rst = "shard"
    /\ LET held == rd.held \/ \E t \in rd.wins : TokenHolds(t, rd.r)
           head == Max2(rd.head, IF win \in rd.wins THEN whead[rd.r] ELSE 0)
       IN rbad' = (rbad \/ (~held /\ \E o \in Offs :
                /\ o < rd.upTo
                /\ MustReplay(rd.s, rd.r, o)
                /\ o >= head))
    /\ rst' = "idle"
    /\ rd' = NoRead
    /\ UNCHANGED <<wal, map, fenceRow, act, markers, walks>>

(* A behaviour may stop anywhere: this is a safety model.                  *)
Stutter == UNCHANGED vars

Next ==
    \/ MapGrows
    \/ \E d \in Deletes : RecordDelete(d)
    \/ \E s \in Shards : OpenWindowOn(s)
    \/ \E s \in Shards, t \in Tokens : LateOpen(s, t)
    \/ \E d \in Deletes : HandOut(d)
    \/ CloseDeletes
    \/ RecordCloses
    \/ EndWindow
    \/ \E s \in Shards : HandOver(s)
    \/ ForgetWindow
    \/ \E d \in Deletes : OldOpen(d)
    \/ \E d \in Deletes, s \in Shards : OldOpenOn(d, s)
    \/ \E d \in Deletes : OldHandOut(d)
    \/ \E t \in Tokens : PlainClose(t)
    \/ \E t \in Tokens : PlainClaim(t)
    \/ \E t \in Tokens, s \in Shards : PlainCloseOn(t, s)
    \/ \E t \in Tokens : PlainForget(t)
    \/ \E v \in {"new", "old"} : TakeOver(v)
    \/ \E d \in Deletes : WalkAllocates(d)
    \/ \E d \in Deletes : WalkRejected(d)
    \/ \E d \in Deletes : WalkRestamps(d)
    \/ \E d \in Deletes : WalkUnstamped(d)
    \/ \E s \in Shards, r \in Ranges : ReadShardRow(s, r)
    \/ ReadFenceRow
    \/ Stutter

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* The guarantees.                                                         *)
(***************************************************************************)

(* HandOffFenceCopy's bound, for every shard and range: whenever the view   *)
(* reads closed, every stamped record the leaf must replay lies below the  *)
(* head it is given.                                                       *)
HandOffBound == \A s \in Shards, r \in Ranges : View(s, r)!HandOffBound

(* Every shard a delete fans out to is held before a stamped record of it  *)
(* can be allocated, a shard that joined during the window included.       *)
MarkerVisibleBeforeForeignAppend ==
    \A d \in Deletes : (wst[d] = "pend" /\ stamp[d] >= entry) =>
        \A s \in list[d] : Held(s, Rng(d))

(* Every open token is an intent of the fence's row that names the shard,  *)
(* so a fence of either build closes it: no leaf is held for ever.         *)
OpenTokenIsRecorded ==
    \A s \in Shards : \A t \in tok[s] : int[t] # "none" /\ s \in ishard[t]

(* A view read is honest though its two rows are not read together.        *)
ViewReadHonest == ~rbad
=============================================================================
