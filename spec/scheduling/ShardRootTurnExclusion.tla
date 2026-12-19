---- MODULE ShardRootTurnExclusion ----
EXTENDS Naturals, FiniteSets

\* One shard root activation's quiesce guard. Point writes and a saga's
\* resolution calls (its split-forward closure read, original-prepare-stamp
\* read-back and terminal) interleave with one another. Serial turns - split,
\* fold and resize transitions and the forced deactivation - are admitted by the
\* runtime one at a time, hold back new point writes and resolutions, and run only
\* once those already in flight have drained. A requested deactivation refuses new
\* point writes, never a resolution, and is issued once the point writes and the
\* resolutions admitted before it have drained; an issued activation serves no
\* new call.
CONSTANTS Points, Resolutions, Serials
VARIABLES st, holds, requested, issued
vars == <<st, holds, requested, issued>>

Guarded == Points \cup Resolutions
Calls == Guarded \cup Serials
Running(S) == {c \in S : st[c] = "running"}
SerialActive == {s \in Serials : st[s] \in {"draining", "running"}}
Holding == {r \in Running(Resolutions) : holds[r]}
\* The deferred deactivation's condition: no point write and no resolution
\* admitted before the request is still in flight.
Drained(s) ==
    /\ {p \in Points : s[p] = "running"} = {}
    /\ {r \in Resolutions : s[r] = "running" /\ holds[r]} = {}

TypeOK ==
    /\ st \in [Calls -> {"idle", "waiting", "draining", "running", "done", "refused", "forwarded"}]
    /\ holds \in [Resolutions -> BOOLEAN]
    /\ requested \in BOOLEAN
    /\ issued \in BOOLEAN

\* No serial turn runs while a point write or a resolution is in flight, so a
\* split, fold or resize transition is atomic against every terminal and read-back.
SerialExclusive == Running(Serials) # {} => Running(Guarded) = {}
\* A resolution is never refused: its callers do not retry a deactivation refusal.
ResolutionNeverRefused == \A r \in Resolutions : st[r] # "refused"
\* The issued deactivation never strands an admitted point write.
IssuedOnlyWhenDrained == issued => Running(Points) = {} /\ Holding = {}
\* A requested deactivation is held only by point writes and resolutions admitted
\* before it, so a stream of later resolutions cannot hold it off.
DeactivationNotHeldLate ==
    (requested /\ ~issued) =>
        \/ Running(Points) # {}
        \/ \E r \in Resolutions : st[r] = "running" /\ holds[r]
\* No point write is admitted once the deactivation is requested.
NoPointAdmittedAfterRequest == [][\A p \in Points :
    (st[p] # "running" /\ st'[p] = "running") => ~requested]_vars
\* A serial turn waiting for the drain eventually runs.
SerialEventuallyRuns == \A s \in Serials : st[s] = "draining" ~> st[s] = "running"
\* A call held back by a serial turn is eventually admitted or refused.
WaitingEventuallyAdmitted == \A c \in Guarded :
    st[c] = "waiting" ~> st[c] \in {"running", "refused"}
\* A requested deactivation is eventually issued.
DeactivationEventuallyIssued == requested ~> issued

Init ==
    /\ st = [c \in Calls |-> "idle"]
    /\ holds = [r \in Resolutions |-> FALSE]
    /\ requested = FALSE
    /\ issued = FALSE

\* A point write arrives: refused once deactivation is requested, held back by an
\* active serial turn, otherwise admitted and counted.
ArrivePoint(p) ==
    /\ st[p] = "idle" /\ ~issued
    /\ st' = [st EXCEPT ![p] =
        IF requested THEN "refused"
        ELSE IF SerialActive # {} THEN "waiting"
        ELSE "running"]
    /\ UNCHANGED <<holds, requested, issued>>

\* A resolution arrives: held back by an active serial turn, otherwise admitted
\* and counted, holding the deactivation only if none is requested yet.
ArriveResolution(r) ==
    /\ st[r] = "idle" /\ ~issued
    /\ IF SerialActive # {}
       THEN /\ st' = [st EXCEPT ![r] = "waiting"]
            /\ UNCHANGED holds
       ELSE /\ st' = [st EXCEPT ![r] = "running"]
            /\ holds' = [holds EXCEPT ![r] = ~requested]
    /\ UNCHANGED <<requested, issued>>

\* The runtime admits a non-reentrant request while no other one runs; it marks
\* itself active, holding back new point writes and resolutions.
ArriveSerial(s) ==
    /\ st[s] = "idle" /\ ~issued /\ SerialActive = {}
    /\ st' = [st EXCEPT ![s] = "draining"]
    /\ UNCHANGED <<holds, requested, issued>>

\* The serial turns are released: a held-back point write is refused if the
\* deactivation was requested meanwhile, otherwise admitted.
AdmitPoint(p) ==
    /\ st[p] = "waiting" /\ SerialActive = {}
    /\ st' = [st EXCEPT ![p] = IF requested THEN "refused" ELSE "running"]
    /\ UNCHANGED <<holds, requested, issued>>

\* The serial turns are released: a held-back resolution is admitted.
AdmitResolution(r) ==
    /\ st[r] = "waiting" /\ SerialActive = {}
    /\ st' = [st EXCEPT ![r] = "running"]
    /\ holds' = [holds EXCEPT ![r] = ~requested]
    /\ UNCHANGED <<requested, issued>>

\* The admitted point writes and resolutions have drained: the serial turn runs.
RunSerial(s) ==
    /\ st[s] = "draining" /\ Running(Guarded) = {}
    /\ st' = [st EXCEPT ![s] = "running"]
    /\ UNCHANGED <<holds, requested, issued>>

\* A point write or resolution finishes; the last one holding a requested
\* deactivation issues it.
FinishGuarded(c) ==
    /\ c \in Guarded /\ st[c] = "running"
    /\ st' = [st EXCEPT ![c] = "done"]
    /\ issued' = (issued \/ (requested /\ Drained(st')))
    /\ UNCHANGED <<holds, requested>>

\* A serial turn finishes, releasing the calls it held back.
FinishSerial(s) ==
    /\ st[s] = "running"
    /\ st' = [st EXCEPT ![s] = "done"]
    /\ UNCHANGED <<holds, requested, issued>>

\* The activation requests its own deactivation, issued at once if drained.
RequestDeactivation ==
    /\ ~requested
    /\ requested' = TRUE
    /\ issued' = Drained(st)
    /\ UNCHANGED <<st, holds>>

\* An issued activation serves no new call; the runtime re-routes it.
Forward(c) ==
    /\ st[c] = "idle" /\ issued
    /\ st' = [st EXCEPT ![c] = "forwarded"]
    /\ UNCHANGED <<holds, requested, issued>>

Stutter == UNCHANGED vars
Next ==
    \/ \E p \in Points : ArrivePoint(p)
    \/ \E r \in Resolutions : ArriveResolution(r)
    \/ \E s \in Serials : ArriveSerial(s)
    \/ \E p \in Points : AdmitPoint(p)
    \/ \E r \in Resolutions : AdmitResolution(r)
    \/ \E s \in Serials : RunSerial(s)
    \/ \E c \in Guarded : FinishGuarded(c)
    \/ \E s \in Serials : FinishSerial(s)
    \/ RequestDeactivation
    \/ \E c \in Calls : Forward(c)
    \/ Stutter

\* Admission, the drain and every call's completion are fair; arrivals, the
\* deactivation request and re-routing are the environment's.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A p \in Points : WF_vars(AdmitPoint(p))
    /\ \A r \in Resolutions : WF_vars(AdmitResolution(r))
    /\ \A s \in Serials : WF_vars(RunSerial(s)) /\ WF_vars(FinishSerial(s))
    /\ \A c \in Guarded : WF_vars(FinishGuarded(c))
====
