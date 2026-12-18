---- MODULE WalDispatchMerge ----
EXTENDS Naturals, FiniteSets

\* A silo's batch dispatches to one WAL partition. A dispatch that finds a free
\* admission slot takes it alone; one that finds every slot in use boards the
\* partition's open carrier, which waits for one slot on behalf of everyone aboard
\* and carries their grain calls in waves, at most one call in flight.
CONSTANTS Members, Carriers, Cap
VARIABLES free, mstate, seat, part, direct, settled,
          cstate, boarding, calls, launched, grace
vars == <<free, mstate, seat, part, direct, settled,
          cstate, boarding, calls, launched, grace>>

NoCarrier == 0
Crew(c) == {m \in Members : seat[m] = c /\ mstate[m] \in {"admitted", "done"}}
Aboard(c) == {m \in Members : seat[m] = c /\ mstate[m] = "aboard"}
AllSettled(c) == \A m \in Crew(c) : settled[m]
Held == {c \in Carriers : cstate[c] = "admitted"}
DirectCalls(c) == {m \in Members :
    seat[m] = c /\ mstate[m] = "admitted" /\ direct[m] /\ part[m] = "sent"}
LoneCalls == {m \in Members : mstate[m] = "lone" /\ part[m] = "sent"}
WaveCalls == UNION {{<<c, w>> : w \in 1..calls[c]} : c \in Held}

TypeOK ==
    /\ free \in 0..Cap
    /\ mstate \in [Members -> {"new", "loneWait", "lone", "aboard", "admitted", "done", "refused"}]
    /\ seat \in [Members -> Carriers \cup {NoCarrier}]
    /\ part \in [Members -> {"none", "queued", "sent", "answered"}]
    /\ direct \in [Members -> BOOLEAN]
    /\ settled \in [Members -> BOOLEAN]
    /\ cstate \in [Carriers -> {"free", "open", "admitted", "released", "abandoned"}]
    /\ boarding \in Carriers \cup {NoCarrier}
    /\ calls \in [Carriers -> 0..Cardinality(Members)]
    /\ launched \in [Carriers -> BOOLEAN]
    /\ grace \in [Carriers -> BOOLEAN]

\* A slot is free, held by a lone dispatch, or held by an admitted carrier.
SlotAccounting ==
    free + Cardinality({m \in Members : mstate[m] = "lone"}) + Cardinality(Held) = Cap
\* Grain calls in flight on behalf of slot holders never exceed the cap.
CallsWithinCap ==
    Cardinality(LoneCalls) + Cardinality(WaveCalls)
        + Cardinality(UNION {DirectCalls(c) : c \in Held}) <= Cap
\* A carrier makes one grain call at a time, whoever's parts it carries.
OneCallPerCarrier == \A c \in Carriers : calls[c] + Cardinality(DirectCalls(c)) <= 1
\* No member runs its dispatch unless its carrier holds a slot.
AdmittedOnlyUnderSlot == \A m \in Members :
    mstate[m] = "admitted" => cstate[seat[m]] = "admitted"
\* A member waits for admission only aboard a carrier still waiting for a slot.
NoBoardClosed == \A m \in Members :
    mstate[m] = "aboard" => cstate[seat[m]] = "open"
\* A part waits to leave only on a carrier that still holds its slot.
QueuedOnlyWhileHeld == \A m \in Members :
    part[m] = "queued" => cstate[seat[m]] = "admitted"
\* The first wave leaves once every member has settled or the grace has elapsed.
FirstWaveWaits == [][\A c \in Carriers :
    (~launched[c] /\ launched'[c]) => (AllSettled(c) \/ grace[c])]_vars
\* A queued part eventually leaves, even if a member never settles.
QueuedPartLeaves == \A m \in Members : part[m] = "queued" ~> part[m] # "queued"

Init ==
    /\ free = Cap
    /\ mstate = [m \in Members |-> "new"]
    /\ seat = [m \in Members |-> NoCarrier]
    /\ part = [m \in Members |-> "none"]
    /\ direct = [m \in Members |-> FALSE]
    /\ settled = [m \in Members |-> FALSE]
    /\ cstate = [c \in Carriers |-> "free"]
    /\ boarding = NoCarrier
    /\ calls = [c \in Carriers |-> 0]
    /\ launched = [c \in Carriers |-> FALSE]
    /\ grace = [c \in Carriers |-> FALSE]

\* No carrier is waiting and a slot is free: the dispatch takes a slot alone.
ArriveLone(m) ==
    /\ mstate[m] = "new" /\ boarding = NoCarrier /\ free > 0
    /\ mstate' = [mstate EXCEPT ![m] = "loneWait"]
    /\ UNCHANGED <<free, seat, part, direct, settled, cstate, boarding, calls, launched, grace>>

\* The lone dispatch acquires a slot and calls the grain itself.
LoneAdmit(m) ==
    /\ mstate[m] = "loneWait" /\ free > 0
    /\ free' = free - 1
    /\ mstate' = [mstate EXCEPT ![m] = "lone"]
    /\ part' = [part EXCEPT ![m] = "sent"]
    /\ direct' = [direct EXCEPT ![m] = TRUE]
    /\ UNCHANGED <<seat, settled, cstate, boarding, calls, launched, grace>>

\* The lone call returns and the dispatch returns its slot.
LoneFinish(m) ==
    /\ mstate[m] = "lone"
    /\ free' = free + 1
    /\ mstate' = [mstate EXCEPT ![m] = "done"]
    /\ part' = [part EXCEPT ![m] = "answered"]
    /\ UNCHANGED <<seat, direct, settled, cstate, boarding, calls, launched, grace>>

\* A carrier is waiting for a slot: the dispatch boards it.
ArriveJoin(m, c) ==
    /\ mstate[m] = "new" /\ boarding = c
    /\ mstate' = [mstate EXCEPT ![m] = "aboard"]
    /\ seat' = [seat EXCEPT ![m] = c]
    /\ UNCHANGED <<free, part, direct, settled, cstate, boarding, calls, launched, grace>>

\* Every slot is in use and no carrier is waiting: the dispatch starts one.
ArriveOpen(m, c) ==
    /\ mstate[m] = "new" /\ boarding = NoCarrier /\ free = 0 /\ cstate[c] = "free"
    /\ cstate' = [cstate EXCEPT ![c] = "open"]
    /\ boarding' = c
    /\ mstate' = [mstate EXCEPT ![m] = "aboard"]
    /\ seat' = [seat EXCEPT ![m] = c]
    /\ UNCHANGED <<free, part, direct, settled, calls, launched, grace>>

\* The carrier acquires a slot: boarding closes and everyone aboard is admitted.
CarrierAdmit(c) ==
    /\ cstate[c] = "open" /\ free > 0 /\ Aboard(c) # {}
    /\ free' = free - 1
    /\ cstate' = [cstate EXCEPT ![c] = "admitted"]
    /\ boarding' = IF boarding = c THEN NoCarrier ELSE boarding
    /\ mstate' = [m \in Members |-> IF m \in Aboard(c) THEN "admitted" ELSE mstate[m]]
    /\ UNCHANGED <<seat, part, direct, settled, calls, launched, grace>>

\* A member's admission deadline passes before the carrier gets a slot; the last
\* member to leave abandons the wait.
Expire(m) ==
    /\ mstate[m] = "aboard"
    /\ LET c == seat[m]
           last == Aboard(c) = {m}
       IN /\ mstate' = [mstate EXCEPT ![m] = "refused"]
          /\ cstate' = [cstate EXCEPT ![c] = IF last THEN "abandoned" ELSE @]
          /\ boarding' = IF last /\ boarding = c THEN NoCarrier ELSE boarding
    /\ UNCHANGED <<free, seat, part, direct, settled, calls, launched, grace>>

\* A member sharing its carrier hands its grain call over as a part.
Submit(m) ==
    /\ mstate[m] = "admitted" /\ part[m] = "none" /\ Crew(seat[m]) # {m}
    /\ part' = [part EXCEPT ![m] = "queued"]
    /\ settled' = [settled EXCEPT ![m] = TRUE]
    /\ UNCHANGED <<free, mstate, seat, direct, cstate, boarding, calls, launched, grace>>

\* A member alone on its carrier calls the grain itself.
SoloCall(m) ==
    /\ mstate[m] = "admitted" /\ part[m] = "none" /\ Crew(seat[m]) = {m}
    /\ part' = [part EXCEPT ![m] = "sent"]
    /\ direct' = [direct EXCEPT ![m] = TRUE]
    /\ settled' = [settled EXCEPT ![m] = TRUE]
    /\ UNCHANGED <<free, mstate, seat, cstate, boarding, calls, launched, grace>>

\* The queued parts leave together as one merged call.
Launch(c) ==
    /\ cstate[c] = "admitted" /\ calls[c] = 0
    /\ \E m \in Members : seat[m] = c /\ part[m] = "queued"
    /\ launched[c] \/ AllSettled(c) \/ grace[c]
    /\ part' = [m \in Members |-> IF seat[m] = c /\ part[m] = "queued" THEN "sent" ELSE part[m]]
    /\ calls' = [calls EXCEPT ![c] = @ + 1]
    /\ launched' = [launched EXCEPT ![c] = TRUE]
    /\ UNCHANGED <<free, mstate, seat, direct, settled, cstate, boarding, grace>>

\* The departure grace elapses on an admitted carrier.
Grace(c) ==
    /\ cstate[c] = "admitted" /\ ~grace[c]
    /\ grace' = [grace EXCEPT ![c] = TRUE]
    /\ UNCHANGED <<free, mstate, seat, part, direct, settled, cstate, boarding, calls, launched>>

\* The merged call returns every part's own outcome.
Answer(c) ==
    /\ calls[c] > 0
    /\ calls' = [calls EXCEPT ![c] = @ - 1]
    /\ part' = [m \in Members |->
        IF seat[m] = c /\ part[m] = "sent" /\ ~direct[m] THEN "answered" ELSE part[m]]
    /\ UNCHANGED <<free, mstate, seat, direct, settled, cstate, boarding, launched, grace>>

\* A member's dispatch ends with its outcome, or without a call; the last member
\* to finish returns the slot.
Finish(m) ==
    /\ mstate[m] = "admitted"
    /\ \/ part[m] \in {"none", "answered"}
       \/ part[m] = "sent" /\ direct[m]
    /\ LET c == seat[m]
           last == Crew(c) \ {m} \subseteq {k \in Members : mstate[k] = "done"}
       IN /\ mstate' = [mstate EXCEPT ![m] = "done"]
          /\ part' = [k \in Members |->
                IF k = m /\ part[m] = "sent" THEN "answered"
                ELSE IF last /\ seat[k] = c /\ part[k] = "queued" THEN "none"
                ELSE part[k]]
          /\ settled' = [settled EXCEPT ![m] = TRUE]
          /\ cstate' = [cstate EXCEPT ![c] = IF last THEN "released" ELSE @]
          /\ free' = IF last THEN free + 1 ELSE free
    /\ UNCHANGED <<seat, direct, boarding, calls, launched, grace>>

\* A member's dispatch deadline passes while its part is queued or in flight; it
\* gives up, and the last member to finish returns the slot, dropping what is queued.
Abandon(m) ==
    /\ mstate[m] = "admitted" /\ part[m] \in {"queued", "sent"}
    /\ LET c == seat[m]
           last == Crew(c) \ {m} \subseteq {k \in Members : mstate[k] = "done"}
       IN /\ mstate' = [mstate EXCEPT ![m] = "done"]
          /\ part' = [k \in Members |->
                IF last /\ seat[k] = c /\ part[k] = "queued" THEN "none" ELSE part[k]]
          /\ cstate' = [cstate EXCEPT ![c] = IF last THEN "released" ELSE @]
          /\ free' = IF last THEN free + 1 ELSE free
    /\ UNCHANGED <<seat, direct, settled, boarding, calls, launched, grace>>

Stutter == UNCHANGED vars
Next ==
    \/ \E m \in Members : ArriveLone(m)
    \/ \E m \in Members : LoneAdmit(m)
    \/ \E m \in Members : LoneFinish(m)
    \/ \E m \in Members, c \in Carriers : ArriveJoin(m, c)
    \/ \E m \in Members, c \in Carriers : ArriveOpen(m, c)
    \/ \E c \in Carriers : CarrierAdmit(c)
    \/ \E m \in Members : Expire(m)
    \/ \E m \in Members : Submit(m)
    \/ \E m \in Members : SoloCall(m)
    \/ \E c \in Carriers : Launch(c)
    \/ \E c \in Carriers : Grace(c)
    \/ \E c \in Carriers : Answer(c)
    \/ \E m \in Members : Finish(m)
    \/ \E m \in Members : Abandon(m)
    \/ Stutter

\* The carrier's own steps are fair; the members' are not, so a member that never
\* settles is a behaviour the model keeps.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A c \in Carriers : WF_vars(Launch(c)) /\ WF_vars(Grace(c)) /\ WF_vars(Answer(c))
====
