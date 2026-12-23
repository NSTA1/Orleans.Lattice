---- MODULE DivisionTurns ----
EXTENDS Naturals, FiniteSets

\* Root-driven leaf divisions against the shard root's serial turns (#6942, #6958).
\*
\* A write that leaves its leaf over capacity may offer the division to its shard
\* root. The root registers a run for the leaf - counted against serial turns, or
\* parked while one is active - or declines, and the write divides inline. A write
\* may also divide inline without asking: a batch write does unless its tree has
\* turned AsyncBatchLeafSplitCompletion on. Three rules bound what that costs:
\*   Yield. A counted run that has divided once parks before it divides again
\*          while a serial turn waits, and never between a division and its link.
\*   Cap. The root holds at most MaxRuns runs, counted or parked.
\*   Backpressure. A write that leaves its leaf at High (twice its capacity) or
\*          over tries to divide it inline whatever is outstanding at the root.
\*
\* A serial turn is a read or it is not. A read runs beside a root-driven division:
\* what it may see there is DivisionReads (#6951). Every other turn waits until no
\* run is counted. Nothing here covers what a turn sees of a write's inline
\* division, which no turn waits for.
\*
\* An attempt never waits for the leaf's split gate: a write that finds the gate
\* held returns. The gate's holder first drains the writes admitted before it
\* (#5706), so waiting would be a cycle. A leaf is therefore not bounded while a
\* division prepares, and its size saturates here just above High.
CONSTANTS LeafCount, WriterCount, MaxRuns,
    Neighbours \* whether other leaves' runs may fill the shard root

Leaves == 1..LeafCount
Writers == (LeafCount + 1)..(LeafCount + WriterCount)
NoLeaf == 0
Cap == 2
High == 2 * Cap
MaxSize == High + 1

VARIABLES
    size,     \* rows on each leaf, in units, saturating at MaxSize; a division
              \* halves them
    req,      \* the leaf has a request outstanding at the shard root
    refused,  \* the root had no room when the leaf's watchdog last repeated it
    run,      \* the root's run for the leaf
    mark,     \* a completed division not yet linked, and who ran it, or "left" once
              \* its link was lost
    wst,      \* each batch write's progress
    wleaf,    \* the leaf it writes
    drain,    \* the writes the leaf's gate holder is waiting for
    turn,     \* the serial turn the runtime has admitted
    kind,     \* whether it is a read
    oldW,     \* the batch writes the turn's drain waits for
    oldD,     \* ghost: divisions in flight when that drain began, by owner
    owed,     \* ghost: divisions of each leaf's run the waiting turn waits for
    declined, \* environment budget: one division gave up on its drain
    lost,     \* environment budget: one run or one link was lost
    full      \* other leaves' runs hold every slot of the shard root

wVars == <<wst, wleaf>>
rVars == <<req, refused, run>>
turnVars == <<turn, kind, oldW, oldD, owed>>
budget == <<declined, lost, full>>
vars == <<size, rVars, mark, wVars, drain, turnVars, budget>>

RunStates == {"none", "parked", "fresh", "preparing", "moving", "linking", "echo", "between"}
WriteStates == {"idle", "admitted", "applied", "preparing", "moving", "linking", "echo"}
\* "echo" links a division that someone else has linked meanwhile, to no effect.
Dividing == {"preparing", "moving", "linking", "echo"}

GateHeld(l) ==
    \/ run[l] \in {"preparing", "moving"}
    \/ \E w \in Writers : wleaf[w] = l /\ wst[w] \in {"preparing", "moving"}
Moving(l) ==
    \/ run[l] = "moving"
    \/ \E w \in Writers : wleaf[w] = l /\ wst[w] = "moving"
Runs == {l \in Leaves : run[l] # "none"}
Counted == {l \in Leaves : run[l] \notin {"none", "parked"}}
\* The leaf's admitted writes that have not returned, its gate holder excepted.
Admitted(l) == {w \in Writers : wleaf[w] = l /\ wst[w] \in {"admitted", "applied"}}
TurnActive == turn # "none"
TurnRunning == turn \in {"running", "draining", "drained"}
Room == Cardinality(Runs) < MaxRuns /\ ~full
HasWork(l) == size[l] > Cap \/ mark[l] # "none"
Halved(n) == n - (n \div 2)

TypeOK ==
    /\ size \in [Leaves -> Cap..MaxSize]
    /\ req \in [Leaves -> BOOLEAN]
    /\ refused \in [Leaves -> BOOLEAN]
    /\ run \in [Leaves -> RunStates]
    /\ mark \in [Leaves -> {"none", "run", "write", "left"}]
    /\ wst \in [Writers -> WriteStates]
    /\ wleaf \in [Writers -> Leaves \cup {NoLeaf}]
    /\ drain \in [Leaves -> SUBSET Writers]
    /\ turn \in {"none", "waiting", "running", "draining", "drained"}
    /\ kind \in {"none", "read", "other"}
    /\ oldW \in SUBSET Writers
    /\ oldD \in SUBSET (Leaves \cup Writers)
    /\ owed \in [Leaves -> 0..2]
    /\ declined \in BOOLEAN
    /\ lost \in BOOLEAN
    /\ full \in BOOLEAN

\* Only a read runs between a root-driven division's start and its link.
OnlyReadsRunBesideRootDivision ==
    TurnRunning /\ kind # "read" => \A l \in Leaves : run[l] \notin Dividing /\ mark[l] # "run"

\* A run that has divided yields to every turn, a read too, before it divides again.
RunYieldsToEveryTurn == [][\A l \in Leaves :
    run[l] = "between" /\ run'[l] \in Dividing => ~TurnActive]_vars

\* A run never parks holding a division it has not linked.
CompletedDivisionNeverParked ==
    \A l \in Leaves : run[l] = "parked" => mark[l] # "run"

\* A write whose rows leave its leaf at High or over returns only after trying to
\* divide the leaf itself, or because a division held the split gate. A request
\* outstanding at the root, its run perhaps parked, never lets it return.
OverTwiceMeansDividing == [][\A w \in Writers :
    (/\ wst[w] = "applied" /\ wst'[w] # "applied"
     /\ size[wleaf[w]] >= High)
    => GateHeld(wleaf[w]) \/ wst'[w] \in {"preparing", "linking"}]_vars

\* Once a serial turn has drained the batch writes admitted before it, no
\* division that started before the drain is in flight, root-driven or inline.
TopologyTurnSeesNoOldRouteDivision == turn = "drained" => oldD = {}

\* A waiting turn that is not a read waits for at most one division of each run.
TurnWaitsForOneDivisionPerRun == \A l \in Leaves : owed[l] <= 1

\* The root holds at most MaxRuns runs, counted or parked.
RunsCapped == Cardinality(Runs) <= MaxRuns

SerialTurnEventuallyRuns == turn = "waiting" ~> turn = "running"

\* A division the root has taken is completed, by its run or by a write, unless
\* the leaf comes back within its capacity first; and a completed one is linked,
\* unless its link is lost. A lost link is made again while a request is
\* outstanding; with none, it waits for the leaf's next write.
DivisionEventuallyCompletes ==
    /\ \A l \in Leaves : req[l] ~> (size[l] <= Cap \/ mark[l] # "none")
    /\ \A l \in Leaves : mark[l] \in {"run", "write"} ~> mark[l] \in {"none", "left"}
    /\ \A l \in Leaves : (mark[l] = "left" /\ req[l]) ~> mark[l] = "none"

\* Once writes stop, a leaf with a request outstanding comes back within its
\* capacity, however far over it is.
QuietLeafComesBackUnder ==
    <>[](\A w \in Writers : wst[w] = "idle")
        => \A l \in Leaves : req[l] ~> size[l] <= Cap

Init ==
    /\ size = [l \in Leaves |-> Cap]
    /\ req = [l \in Leaves |-> FALSE]
    /\ refused = [l \in Leaves |-> FALSE]
    /\ run = [l \in Leaves |-> "none"]
    /\ mark = [l \in Leaves |-> "none"]
    /\ wst = [w \in Writers |-> "idle"]
    /\ wleaf = [w \in Writers |-> NoLeaf]
    /\ drain = [l \in Leaves |-> {}]
    /\ turn = "none"
    /\ kind = "none"
    /\ oldW = {}
    /\ oldD = {}
    /\ owed = [l \in Leaves |-> 0]
    /\ declined = FALSE
    /\ lost = FALSE
    /\ full = FALSE

---------------------------------------------------------------------------
\* Batch writes.

\* The write leaves the leaf and the root: every drain stops waiting for it.
Leave(w) ==
    /\ wst' = [wst EXCEPT ![w] = "idle"]
    /\ wleaf' = [wleaf EXCEPT ![w] = NoLeaf]
    /\ drain' = [l \in Leaves |-> drain[l] \ {w}]
    /\ oldW' = oldW \ {w}

\* A batch write is admitted. A leaf whose division has recorded its intent holds
\* every write back until it completes.
Admit(w, l) ==
    /\ wst[w] = "idle"
    /\ ~Moving(l)
    /\ wst' = [wst EXCEPT ![w] = "admitted"]
    /\ wleaf' = [wleaf EXCEPT ![w] = l]
    /\ UNCHANGED <<size, rVars, mark, drain, turnVars, budget>>

\* The write's rows are durable and land on the leaf.
Apply(w) ==
    LET l == wleaf[w] IN
    /\ wst[w] = "admitted"
    /\ wst' = [wst EXCEPT ![w] = "applied"]
    /\ size' = [size EXCEPT ![l] = IF @ < MaxSize THEN @ + 1 ELSE @]
    /\ UNCHANGED <<rVars, mark, wleaf, drain, turnVars, budget>>

\* The offers the root takes: for a leaf it already holds a run for, or for a new
\* one while no serial turn is active and it has room.
CanOffer(l) == run[l] # "none" \/ (~TurnActive /\ Room)

\* The write must try to divide the leaf itself: the leaf is at High or over, or
\* it is over capacity and the root declines its offer.
MustTry(l) == size[l] >= High \/ (size[l] > Cap /\ ~req[l] /\ ~CanOffer(l))

\* The write returns with nothing to divide, with the leaf's request already
\* outstanding, or having tried to divide and found the split gate held.
WriteReturns(w) ==
    LET l == wleaf[w] IN
    /\ wst[w] = "applied"
    /\ \/ size[l] <= Cap
       \/ ~MustTry(l) /\ req[l]
       \/ size[l] > Cap /\ GateHeld(l)
    /\ Leave(w)
    /\ UNCHANGED <<size, rVars, mark, turn, kind, oldD, owed, budget>>

\* The root takes the division and the write returns.
Offer(w) ==
    LET l == wleaf[w] IN
    /\ wst[w] = "applied"
    /\ size[l] > Cap
    /\ ~MustTry(l)
    /\ ~req[l]
    /\ req' = [req EXCEPT ![l] = TRUE]
    /\ run' = [run EXCEPT ![l] = IF @ = "none" THEN "fresh" ELSE @]
    /\ Leave(w)
    /\ UNCHANGED <<size, refused, mark, turn, kind, oldD, owed, budget>>

\* A write short of High finds a completed, unlinked division that nothing at the
\* root will link: there is no request, or the root refused it. The write hands it
\* back for its own shard-root turn to link, besides offering its own work.
HandBack(w) ==
    LET l == wleaf[w] IN
    /\ wst[w] = "applied"
    /\ mark[l] # "none"
    /\ ~MustTry(l)
    /\ ~req[l] \/ refused[l]
    /\ ~GateHeld(l)
    /\ wst' = [wst EXCEPT ![w] = "linking"]
    /\ drain' = [drain EXCEPT ![l] = @ \ {w}]
    /\ IF size[l] > Cap /\ ~req[l]
       THEN /\ req' = [req EXCEPT ![l] = TRUE]
            /\ run' = [run EXCEPT ![l] = IF @ = "none" THEN "fresh" ELSE @]
       ELSE UNCHANGED <<req, run>>
    /\ UNCHANGED <<size, refused, mark, wleaf, turnVars, budget>>

\* The write takes the free gate to divide inline, because it must or because it does
\* not offer, even with a request outstanding. A completed, unlinked division
\* is handed to it instead, for its shard-root turn to link.
DivideInline(w) ==
    LET l == wleaf[w] IN
    /\ wst[w] = "applied"
    /\ size[l] > Cap
    /\ ~GateHeld(l)
    /\ wst' = [wst EXCEPT ![w] = IF mark[l] # "none" THEN "linking" ELSE "preparing"]
    /\ drain' = [drain EXCEPT ![l] = IF mark[l] # "none" THEN @ \ {w} ELSE Admitted(l) \ {w}]
    /\ UNCHANGED <<size, rVars, mark, wleaf, turnVars, budget>>

\* The writes admitted before the gate was taken have returned: the division
\* records its intent.
WriteIntent(w) ==
    /\ wst[w] = "preparing"
    /\ drain[wleaf[w]] = {}
    /\ wst' = [wst EXCEPT ![w] = "moving"]
    /\ UNCHANGED <<size, rVars, mark, wleaf, drain, turnVars, budget>>

WriteDivides(w) ==
    LET l == wleaf[w] IN
    /\ wst[w] = "moving"
    /\ wst' = [wst EXCEPT ![w] = "linking"]
    /\ size' = [size EXCEPT ![l] = Halved(@)]
    /\ mark' = [mark EXCEPT ![l] = "write"]
    /\ UNCHANGED <<rVars, wleaf, drain, turnVars, budget>>

\* The write's shard-root turn links the division it returned, and the write ends.
\* Anyone else linking the same division finds it linked.
WriteLinks(w) ==
    LET l == wleaf[w]
        first == wst[w] = "linking"
    IN
    /\ wst[w] \in {"linking", "echo"}
    /\ mark' = [mark EXCEPT ![l] = IF first THEN "none" ELSE @]
    /\ wst' = [v \in Writers |->
                   IF v = w THEN "idle"
                   ELSE IF first /\ wleaf[v] = l /\ wst[v] = "linking" THEN "echo" ELSE wst[v]]
    /\ run' = [run EXCEPT ![l] = IF first /\ @ = "linking" THEN "echo" ELSE @]
    /\ wleaf' = [wleaf EXCEPT ![w] = NoLeaf]
    /\ drain' = [m \in Leaves |-> drain[m] \ {w}]
    /\ oldW' = oldW \ {w}
    /\ oldD' = oldD \ {w}
    /\ UNCHANGED <<size, req, refused, turn, kind, owed, budget>>

\* The write's link faults. Its division stays on the leaf, unlinked.
WriteLinkLost(w) ==
    /\ ~lost
    /\ wst[w] = "linking"
    /\ lost' = TRUE
    /\ mark' = [mark EXCEPT ![wleaf[w]] = "left"]
    /\ oldD' = oldD \ {w}
    /\ Leave(w)
    /\ UNCHANGED <<size, rVars, turn, kind, owed, declined, full>>

---------------------------------------------------------------------------
\* The root's runs. Every state but "none" and "parked" is counted.

\* No serial turn is active: the parked run is counted.
Resume(l) ==
    /\ run[l] = "parked"
    /\ ~TurnActive
    /\ run' = [run EXCEPT ![l] = "fresh"]
    /\ UNCHANGED <<size, req, refused, mark, wVars, drain, turnVars, budget>>

\* A counted run may ask its leaf to divide: always the first time, and again
\* only while no serial turn waits.
MayDivide(l) ==
    \/ run[l] = "fresh"
    \/ run[l] = "between" /\ ~TurnActive

\* The leaf takes its free gate for the run's division, or hands back a
\* completed, unlinked one.
RunBegins(l) ==
    /\ MayDivide(l)
    /\ ~GateHeld(l)
    /\ HasWork(l)
    /\ run' = [run EXCEPT ![l] = IF mark[l] # "none" THEN "linking" ELSE "preparing"]
    /\ drain' = [drain EXCEPT ![l] = IF mark[l] # "none" THEN @ ELSE Admitted(l)]
    /\ owed' = [owed EXCEPT ![l] = IF turn = "waiting" /\ kind = "other" /\ @ < 2 THEN @ + 1 ELSE @]
    /\ UNCHANGED <<size, req, refused, mark, wVars, turn, kind, oldW, oldD, budget>>

\* The writes admitted before the gate was taken have returned: the division
\* records its intent.
RunIntent(l) ==
    /\ run[l] = "preparing"
    /\ drain[l] = {}
    /\ run' = [run EXCEPT ![l] = "moving"]
    /\ UNCHANGED <<size, req, refused, mark, wVars, drain, turnVars, budget>>

RunDivides(l) ==
    /\ run[l] = "moving"
    /\ run' = [run EXCEPT ![l] = "linking"]
    /\ size' = [size EXCEPT ![l] = Halved(@)]
    /\ mark' = [mark EXCEPT ![l] = "run"]
    /\ UNCHANGED <<req, refused, wVars, drain, turnVars, budget>>

RunLinks(l) ==
    LET first == run[l] = "linking" IN
    /\ run[l] \in {"linking", "echo"}
    /\ run' = [run EXCEPT ![l] = "between"]
    /\ mark' = [mark EXCEPT ![l] = IF first THEN "none" ELSE @]
    /\ wst' = [v \in Writers |->
                   IF first /\ wleaf[v] = l /\ wst[v] = "linking" THEN "echo" ELSE wst[v]]
    /\ oldD' = oldD \ {l}
    /\ UNCHANGED <<size, req, refused, wleaf, drain, turn, kind, oldW, owed, budget>>

\* A run that has divided yields to a waiting serial turn.
Park(l) ==
    /\ run[l] = "between"
    /\ TurnActive
    /\ run' = [run EXCEPT ![l] = "parked"]
    /\ UNCHANGED <<size, req, refused, mark, wVars, drain, turnVars, budget>>

\* The leaf has nothing to divide or link: the request is retired.
RunFindsNothing(l) ==
    /\ MayDivide(l)
    /\ ~GateHeld(l)
    /\ ~HasWork(l)
    /\ run' = [run EXCEPT ![l] = "none"]
    /\ req' = [req EXCEPT ![l] = FALSE]
    /\ UNCHANGED <<size, refused, mark, wVars, drain, turnVars, budget>>

\* A write is dividing the leaf: the run ends and the request is kept.
RunContended(l) ==
    /\ MayDivide(l)
    /\ GateHeld(l)
    /\ run' = [run EXCEPT ![l] = "none"]
    /\ UNCHANGED <<size, req, refused, mark, wVars, drain, turnVars, budget>>

\* A run ends after a bounded number of divisions and the request is kept, so
\* one busy leaf cannot keep a slot for ever.
RunReachesCeiling(l) ==
    /\ run[l] = "between"
    /\ run' = [run EXCEPT ![l] = "none"]
    /\ UNCHANGED <<size, req, refused, mark, wVars, drain, turnVars, budget>>

\* The leaf's watchdog re-requests a division no run holds.
WatchdogRequests(l) ==
    /\ req[l]
    /\ run[l] = "none"
    /\ HasWork(l)
    /\ Room
    /\ run' = [run EXCEPT ![l] = IF TurnActive THEN "parked" ELSE "fresh"]
    /\ refused' = [refused EXCEPT ![l] = FALSE]
    /\ UNCHANGED <<size, req, mark, wVars, drain, turnVars, budget>>

\* The root has no room for it: the request stands, to be made again later.
WatchdogRefused(l) ==
    /\ req[l]
    /\ ~refused[l]
    /\ run[l] = "none"
    /\ HasWork(l)
    /\ ~Room
    /\ refused' = [refused EXCEPT ![l] = TRUE]
    /\ UNCHANGED <<size, req, run, mark, wVars, drain, turnVars, budget>>

\* The watchdog retires a request with nothing left to divide.
WatchdogRetires(l) ==
    /\ req[l]
    /\ run[l] \in {"none", "parked"}
    /\ ~HasWork(l)
    /\ ~Moving(l)
    /\ req' = [req EXCEPT ![l] = FALSE]
    /\ refused' = [refused EXCEPT ![l] = FALSE]
    /\ UNCHANGED <<size, run, mark, wVars, drain, turnVars, budget>>

\* Other leaves' runs take the root's last slot, or one of them ends.
RootOccupancyChanges ==
    /\ Neighbours
    /\ full \/ Cardinality(Runs) < MaxRuns
    /\ full' = ~full
    /\ UNCHANGED <<size, rVars, mark, wVars, drain, turnVars, declined, lost>>

---------------------------------------------------------------------------
\* The serial turn and the environment.

\* The runtime admits a serial turn, one at a time.
TurnArrives(k) ==
    /\ turn = "none"
    /\ turn' = "waiting"
    /\ kind' = k
    /\ owed' = [l \in Leaves |-> IF k = "other" /\ run[l] \in Dividing THEN 1 ELSE 0]
    /\ UNCHANGED <<size, rVars, mark, wVars, drain, oldW, oldD, budget>>

\* A read runs at once, every other turn once no run is counted.
TurnRuns ==
    /\ turn = "waiting"
    /\ kind = "read" \/ Counted = {}
    /\ turn' = "running"
    /\ UNCHANGED kind
    /\ owed' = [l \in Leaves |-> 0]
    /\ UNCHANGED <<size, rVars, mark, wVars, drain, oldW, oldD, budget>>

\* A topology turn has changed the routing and drains the batch writes admitted
\* before the change.
TurnDrains ==
    /\ turn = "running"
    /\ kind = "other"
    /\ turn' = "draining"
    /\ UNCHANGED kind
    /\ oldW' = {w \in Writers : wst[w] # "idle"}
    /\ oldD' = {l \in Leaves : run[l] \in Dividing}
                \cup {w \in Writers : wst[w] \in Dividing}
    /\ UNCHANGED <<size, rVars, mark, wVars, drain, owed, budget>>

TurnDrained ==
    /\ turn = "draining"
    /\ oldW = {}
    /\ turn' = "drained"
    /\ UNCHANGED kind
    /\ UNCHANGED <<size, rVars, mark, wVars, drain, oldW, oldD, owed, budget>>

TurnEnds ==
    /\ turn \in {"running", "drained"}
    /\ turn' = "none"
    /\ kind' = "none"
    /\ oldD' = {}
    /\ UNCHANGED <<size, rVars, mark, wVars, drain, oldW, owed, budget>>

\* A run is lost: its call faulted. The request is kept, and a division it had not
\* linked stays on the leaf.
RunLost(l) ==
    /\ ~lost
    /\ run[l] \in {"parked", "fresh", "linking", "between"}
    /\ lost' = TRUE
    /\ run' = [run EXCEPT ![l] = "none"]
    /\ mark' = [mark EXCEPT ![l] = IF run[l] = "linking" THEN "left" ELSE @]
    /\ oldD' = oldD \ {l}
    /\ UNCHANGED <<size, req, refused, wVars, drain, turn, kind, oldW, owed, declined, full>>

\* The drain's deadline passes and the division declines, leaving the leaf over
\* capacity (#5706). A write that ran it returns; a run ends and keeps its request.
DrainExpires(l) ==
    /\ ~declined
    /\ drain[l] # {}
    /\ declined' = TRUE
    /\ drain' = [drain EXCEPT ![l] = {}]
    /\ \/ /\ run[l] = "preparing"
          /\ run' = [run EXCEPT ![l] = "none"]
          /\ oldD' = oldD \ {l}
          /\ UNCHANGED <<wVars, oldW>>
       \/ \E w \in Writers :
          /\ wleaf[w] = l
          /\ wst[w] = "preparing"
          /\ wst' = [wst EXCEPT ![w] = "idle"]
          /\ wleaf' = [wleaf EXCEPT ![w] = NoLeaf]
          /\ oldW' = oldW \ {w}
          /\ oldD' = oldD \ {w}
          /\ UNCHANGED run
    /\ UNCHANGED <<size, req, refused, mark, turn, kind, owed, lost, full>>

Stutter == UNCHANGED vars

Next ==
    \/ \E w \in Writers, l \in Leaves : Admit(w, l)
    \/ \E w \in Writers : Apply(w)
    \/ \E w \in Writers : WriteReturns(w)
    \/ \E w \in Writers : Offer(w)
    \/ \E w \in Writers : HandBack(w)
    \/ \E w \in Writers : DivideInline(w)
    \/ \E w \in Writers : WriteIntent(w)
    \/ \E w \in Writers : WriteDivides(w)
    \/ \E w \in Writers : WriteLinks(w)
    \/ \E w \in Writers : WriteLinkLost(w)
    \/ \E l \in Leaves : Resume(l)
    \/ \E l \in Leaves : RunBegins(l)
    \/ \E l \in Leaves : RunIntent(l)
    \/ \E l \in Leaves : RunDivides(l)
    \/ \E l \in Leaves : RunLinks(l)
    \/ \E l \in Leaves : Park(l)
    \/ \E l \in Leaves : RunFindsNothing(l)
    \/ \E l \in Leaves : RunContended(l)
    \/ \E l \in Leaves : RunReachesCeiling(l)
    \/ \E l \in Leaves : WatchdogRequests(l)
    \/ \E l \in Leaves : WatchdogRefused(l)
    \/ \E l \in Leaves : WatchdogRetires(l)
    \/ RootOccupancyChanges
    \/ \E k \in {"read", "other"} : TurnArrives(k)
    \/ TurnRuns
    \/ TurnDrains
    \/ TurnDrained
    \/ TurnEnds
    \/ \E l \in Leaves : RunLost(l)
    \/ \E l \in Leaves : DrainExpires(l)
    \/ Stutter

WriteStep(w) ==
    \/ Apply(w) \/ WriteReturns(w) \/ Offer(w) \/ HandBack(w) \/ DivideInline(w)
    \/ WriteIntent(w) \/ WriteDivides(w) \/ WriteLinks(w)
RunStep(l) ==
    \/ RunBegins(l) \/ RunIntent(l) \/ RunDivides(l) \/ RunLinks(l)
    \/ Park(l) \/ RunFindsNothing(l) \/ RunContended(l)

\* An admitted write, a counted run and an admitted serial turn each keep taking
\* steps. Arriving writes and turns, a lost run or link and an expired drain are not
\* fair. A parked run is resumed before the runtime admits the next serial turn,
\* because the ending turn queues its continuation first, so its resumption is
\* strongly fair; so are the run's division ceiling, which is a count, and the
\* watchdog, which retries. Other leaves' runs end, so the root has room again.
Fairness ==
    /\ \A w \in Writers : WF_vars(WriteStep(w))
    /\ \A l \in Leaves :
        /\ WF_vars(RunStep(l))
        /\ SF_vars(Resume(l))
        /\ SF_vars(RunReachesCeiling(l))
        /\ SF_vars(WatchdogRequests(l))
        /\ WF_vars(WatchdogRetires(l))
    /\ WF_vars(full /\ RootOccupancyChanges)
    /\ WF_vars(TurnRuns \/ TurnDrained \/ TurnEnds)

Spec == Init /\ [][Next]_vars /\ Fairness
====