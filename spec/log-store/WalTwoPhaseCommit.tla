---- MODULE WalTwoPhaseCommit ----
EXTENDS Integers, FiniteSets

\* When the Azure Table log store may tell a caller that a batch is stored (#7016),
\* and when it may delete what it has stored (#7017).
\*
\* A batch is written in two phases. Phase 1 stores its rows, each batch in a place of its own,
\* many side by side. Phase 2 adds the batch to the manifest and moves TAIL, one shard after
\* another. Readers see a batch only through the manifest. After a failure the shard resyncs:
\* it adds the batches that it finds above TAIL, and deletes what it cannot add.
\*
\* The rule. A batch is confirmed when its own phase 2 is stored. The store used to confirm it
\* once its rows were stored and the phase 2 of the batch before it: the one that had reached
\* phase 2 before it, not the one with the next lower offset. A confirmed batch could then be
\* deleted, or never become visible.
\*
\* Two silos may believe that they own the shard. Each commits only while it has the latest
\* view of TAIL. That stops a commit. It does not stop a confirmation, which asks nobody.
\*
\* A silo that was replaced may not know it. The new one can have left a free place below TAIL, where
\* a batch failed, and once it has resynced its readers pass that place. So a silo without a view of
\* TAIL starts nothing at or below it (#7107).
\*
\* A packed batch has no phase 1. Its manifest line carries its rows, so phase 2 stores and commits it at
\* once, or not at all. Each batch has one of the two forms, and a log holds both. Which one a batch gets is
\* free here: silos that can read both forms may disagree about it, and it stays as it was given while the
\* batch waits. None is packed while a silo of an older build is there, because that one cannot read it.
\*
\* The other models of the log take a confirmed record for a stored one. ConfirmedIsVisible is
\* that assumption. See Refinement.md.
CONSTANTS
    NumWrites, MaxOff, MaxFaults,
    OldSilos    \* the silos of an older build, which still confirm by the old rule

Writes == 1..NumWrites
Offs == 0..(MaxOff - 1)
Silos == {1, 2}
None == 0
NoTail == -1  \* TAIL has never been written

VARIABLES
    start, len, silo, \* each batch: its first offset, its length, and who writes it
    ph,       \* "new"; "writing", its rows are under way; "queued", they are stored and it
              \* waits for phase 2; "committed"; "refused", its phase 2 failed; "norows",
              \* its rows failed; "late", they failed for the silo and may still be stored;
              \* "clearing", only in a broken version: it is about to delete a leftover
    before,   \* the batch of the same silo that reached phase 2 just before it
    fresh,    \* the batches claimed under their silo's current view of TAIL
    packed,   \* the batches whose rows lie in their manifest line
    conf,     \* the batches whose caller was told: stored
    told,     \* the batches whose caller was told: failed, or perhaps stored
    rows,     \* the store: the batch whose rows start at an offset
    mani,     \* the store: the batch the manifest names at an offset
    tail,     \* the store: TAIL
    owns,     \* the silos that believe to own the shard
    passed,   \* how far readers can have come: TAIL, as the last resync wrote it
    nxt,      \* the next offset each would assign
    last,     \* the batch of each that reached phase 2 last
    known,    \* whether each holds a view of TAIL
    current,  \* and whether TAIL has not moved since
    failed,   \* the offsets of the batches each knows to have failed
    sick,     \* whether each has to resync before it takes another write
    doomed,   \* the places whose rows each still has to delete before its resync is over
    faults    \* environment faults spent

batches == <<start, len, silo, packed, ph, before, fresh>>
answers == <<conf, told>>
store == <<rows, mani, tail>>
views == <<owns, passed, nxt, last, known, current, failed, sick, doomed>>
vars == <<batches, answers, store, views, faults>>

Max(x, y) == IF x > y THEN x ELSE y
End(w) == start[w] + len[w] - 1
Of(i) == {w \in Writes : ph[w] # "new" /\ silo[w] = i}
Queued(i) == {w \in Of(i) : ph[w] = "queued"}
Moving(i) == {w \in Of(i) : ph[w] \in {"writing", "queued", "clearing"}}
Lowest(S) == CHOOSE w \in S : \A v \in S : start[w] <= start[v]
Stored(w) == IF w \in packed THEN mani[start[w]] = w ELSE rows[start[w]] = w
Visible(w) == mani[start[w]] = w /\ Stored(w)
\* Where the batches of S that have rows of their own keep them.
RowPlaces(S) == {start[w] : w \in S \ packed}
Committed == {w \in Writes : ph[w] # "new" /\ mani[start[w]] = w}

TypeOK ==
    /\ start \in [Writes -> Offs]
    /\ len \in [Writes -> 1..2]
    /\ silo \in [Writes -> Silos]
    /\ ph \in [Writes -> {"new", "writing", "queued", "committed", "refused", "norows", "late", "clearing"}]
    /\ before \in [Writes -> Writes \cup {None}]
    /\ fresh \subseteq Writes
    /\ packed \subseteq Writes
    /\ conf \subseteq Writes
    /\ told \subseteq Writes
    /\ rows \in [Offs -> Writes \cup {None}]
    /\ mani \in [Offs -> Writes \cup {None}]
    /\ tail \in NoTail..(MaxOff - 1)
    /\ owns \subseteq Silos
    /\ passed \in NoTail..(MaxOff - 1)
    /\ nxt \in [Silos -> 0..MaxOff]
    /\ last \in [Silos -> Writes \cup {None}]
    /\ known \in [Silos -> BOOLEAN]
    /\ current \in [Silos -> BOOLEAN]
    /\ failed \in [Silos -> SUBSET Offs]
    /\ sick \in [Silos -> BOOLEAN]
    /\ doomed \in [Silos -> SUBSET Offs]
    /\ faults \in 0..MaxFaults

---------------------------------------------------------------------------
\* The properties.

\* What a silo of an older build has confirmed is not promised here.
Promised == {w \in conf : silo[w] \notin OldSilos}

\* The rows of a confirmed batch are never deleted.
ConfirmedKept == \A w \in Promised : Stored(w)

\* The manifest names every confirmed batch, not another one in its place.
ConfirmedIsListed == \A w \in Promised : mani[start[w]] = w

\* A confirmed batch is visible from the moment it is confirmed.
ConfirmedIsVisible == \A w \in Promised : Visible(w)

\* Once nothing is under way and no silo has to resync, every confirmed batch is visible.
AtRest == \A i \in Silos : Moving(i) = {} /\ ~sick[i] /\ doomed[i] = {}
ConfirmedVisibleAtRest == AtRest => \A w \in Promised : Visible(w)

\* No offset is stored twice, and TAIL is never below a visible batch.
OffsetsOnce == \A v, w \in Committed : v # w => (End(v) < start[w] \/ End(w) < start[v])
TailCoversVisible == \A w \in Committed : End(w) <= tail

\* No caller is told both.
OneAnswer == conf \cap told = {}

\* What readers can see stays, also a batch whose caller was told that it failed: its commit
\* may have been stored and the answer lost. The caller's retry is a batch of its own.
VisibleStays == [][\A w \in Writes : Visible(w) => Visible(w)']_vars

\* Readers skip a free place once a silo has resynced past it. No batch becomes visible there later. A
\* silo's own batches may still become visible in any order while it has not resynced.
NoBatchAppearsBelowReaders ==
    [][\A w \in Writes : Visible(w)' /\ ~Visible(w) => start[w] > passed]_vars

\* Every caller gets an answer.
EveryWriteAnswered == \A w \in Writes : (ph[w] # "new") ~> (w \in conf \cup told)

\* A leftover costs one failed batch and one resync: the place of the next batch is free after it.
Free(i) == nxt'[i] < MaxOff => rows'[nxt'[i]] = None
ResyncFreesTheNextPlace == [][/\ \A i \in Silos : sick[i] /\ ~sick'[i] => Free(i)
                             /\ owns' # owns => Free(2)]_vars

Init ==
    /\ start = [w \in Writes |-> 0]
    /\ len = [w \in Writes |-> 1]
    /\ silo = [w \in Writes |-> 1]
    /\ ph = [w \in Writes |-> "new"]
    /\ before = [w \in Writes |-> None]
    /\ fresh = {}
    /\ packed = {}
    /\ conf = {}
    /\ told = {}
    /\ rows = [o \in Offs |-> None]
    /\ mani = [o \in Offs |-> None]
    /\ tail = NoTail
    /\ owns = {1}
    /\ passed = NoTail
    /\ nxt = [i \in Silos |-> 0]
    /\ last = [i \in Silos |-> None]
    /\ known = [i \in Silos |-> FALSE]
    /\ current = [i \in Silos |-> FALSE]
    /\ failed = [i \in Silos |-> {}]
    /\ sick = [i \in Silos |-> FALSE]
    /\ doomed = [i \in Silos |-> {}]
    /\ faults = 0

---------------------------------------------------------------------------
\* A batch.

\* A silo that holds no view of TAIL reads it first, and starts nothing at or below it. A packed
\* batch waits for phase 2 at once. It leaves `before` and `last` alone: only the old rule reads
\* them, and a silo that confirms by it packs nothing.
Next1 == CHOOSE w \in Writes : ph[w] = "new" /\ \A v \in Writes : ph[v] = "new" => w <= v
Start(i, l, pack) ==
    /\ pack => OldSilos = {}
    /\ i \in owns
    /\ ~sick[i]
    /\ doomed[i] = {}
    /\ \E w \in Writes : ph[w] = "new"
    /\ nxt[i] + l <= MaxOff
    /\ known[i] \/ nxt[i] > tail
    /\ LET w == Next1
       IN /\ start' = [start EXCEPT ![w] = nxt[i]]
          /\ len' = [len EXCEPT ![w] = l]
          /\ silo' = [silo EXCEPT ![w] = i]
          /\ ph' = [ph EXCEPT ![w] = IF pack THEN "queued" ELSE "writing"]
          /\ packed' = IF pack THEN packed \cup {w} ELSE packed
          /\ fresh' = fresh \cup {w}
    /\ nxt' = [nxt EXCEPT ![i] = @ + l]
    /\ known' = [known EXCEPT ![i] = TRUE]
    /\ current' = [current EXCEPT ![i] = IF known[i] THEN @ ELSE TRUE]
    /\ UNCHANGED <<before, answers, store, owns, passed, last, failed, sick, doomed, faults>>

\* A silo without a view that finds TAIL at or past its next offset has to resync.
StartsTooLow(i) ==
    /\ i \in owns
    /\ ~sick[i]
    /\ ~known[i]
    /\ nxt[i] <= tail
    /\ sick' = [sick EXCEPT ![i] = TRUE]
    /\ UNCHANGED <<batches, answers, store, owns, passed, nxt, last, known, current, failed, doomed, faults>>

RowsStored(w) ==
    /\ ph[w] = "writing"
    /\ rows[start[w]] = None
    /\ rows' = [rows EXCEPT ![start[w]] = w]
    /\ ph' = [ph EXCEPT ![w] = "queued"]
    /\ before' = [before EXCEPT ![w] = last[silo[w]]]
    /\ last' = [last EXCEPT ![silo[w]] = w]
    /\ UNCHANGED <<start, len, silo, packed, fresh, answers, mani, tail, owns, passed, nxt, known, current, failed, sick, doomed, faults>>

\* The place is taken, by this silo's own leftovers or by another silo's batch. The silo cannot
\* tell them apart, so it deletes nothing here: the batch fails, and the resync decides.
MayClear(w) == FALSE
RowsCollide(w) ==
    /\ ph[w] = "writing"
    /\ rows[start[w]] # None
    /\ IF MayClear(w)
       THEN /\ rows' = [rows EXCEPT ![start[w]] = None]
            /\ UNCHANGED ph
       ELSE /\ ph' = [ph EXCEPT ![w] = "norows"]
            /\ UNCHANGED rows
    /\ UNCHANGED <<start, len, silo, packed, before, fresh, answers, mani, tail, views, faults>>

\* The write of the rows fails, or its answer is lost: then they may still be stored, at once or
\* after the resync.
RowsFail(w, late) ==
    /\ ph[w] = "writing"
    /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ ph' = [ph EXCEPT ![w] = IF late THEN "late" ELSE "norows"]
    /\ failed' = [failed EXCEPT ![silo[w]] = @ \cup {start[w]}]
    /\ UNCHANGED <<start, len, silo, packed, before, fresh, answers, store, owns, passed, nxt, last, known, current, sick, doomed>>

RowsStoredLate(w) ==
    /\ ph[w] = "late"
    /\ rows[start[w]] = None
    /\ rows' = [rows EXCEPT ![start[w]] = w]
    /\ ph' = [ph EXCEPT ![w] = "norows"]
    /\ UNCHANGED <<start, len, silo, packed, before, fresh, answers, mani, tail, views, faults>>

---------------------------------------------------------------------------
\* Phase 2. One worker per silo, lowest offset first among those that have arrived.

LosesView(i) ==
    /\ known' = [known EXCEPT ![i] = FALSE]
    /\ fresh' = fresh \ Of(i)

MayCommit(w) == TRUE

AddToManifest(w) ==
    /\ mani' = [mani EXCEPT ![start[w]] = w]
    /\ tail' = Max(tail, End(w))

CommitStored(i) ==
    /\ Queued(i) # {}
    /\ LET w == Lowest(Queued(i))
       IN /\ w \in fresh
          /\ MayCommit(w)
          /\ current[i]
          /\ AddToManifest(w)
          /\ ph' = [ph EXCEPT ![w] = "committed"]
    /\ current' = [j \in Silos |-> j = i]
    /\ UNCHANGED <<start, len, silo, packed, before, fresh, answers, rows, owns, passed, nxt, last, known, failed, sick, doomed, faults>>

\* A failure takes every batch that waits with it. Its own outcome may be unknown: stored,
\* and reported as failed.
CommitFails(i, stored) ==
    /\ Queued(i) # {}
    /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ LET w == Lowest(Queued(i))
       IN /\ w \in fresh
          /\ current[i]
          /\ IF stored
             THEN /\ AddToManifest(w)
                  /\ current' = [j \in Silos |-> FALSE]
             ELSE /\ UNCHANGED <<mani, tail>>
                  /\ current' = [current EXCEPT ![i] = FALSE]
    /\ ph' = [w \in Writes |-> IF w \in Queued(i) THEN "refused" ELSE ph[w]]
    /\ failed' = [failed EXCEPT ![i] = @ \cup RowPlaces(Queued(i))]
    /\ LosesView(i)
    /\ UNCHANGED <<start, len, silo, packed, before, answers, rows, owns, passed, nxt, last, sick, doomed>>

\* The phase 2 of a packed batch whose silo has given it up is stored after all. A resync rewrites TAIL,
\* which keeps such a one out, but it has nothing to rewrite in an empty log, and it finds no rows of a
\* packed batch. A batch with rows is found and added by the resync, and TAIL exists from then on.
PackedStoredLate(w) ==
    /\ w \in packed
    /\ ph[w] = "refused"
    /\ tail = NoTail
    /\ AddToManifest(w)
    /\ current' = [j \in Silos |-> FALSE]
    /\ UNCHANGED <<batches, answers, rows, owns, passed, nxt, last, known, failed, sick, doomed, faults>>

\* TAIL has moved since the silo read it. The store refuses the commit. The silo then looks
\* whether its own first try was stored and only the answer was lost: a batch of the same length
\* that the manifest names at the same place counts as its own. A packed batch compares the rows
\* themselves, and the two forms never count as one another: their manifest lines have different keys.
FoundStored(w) ==
    LET there == mani[start[w]]
    IN /\ there # None
       /\ IF w \in packed THEN there = w ELSE there \notin packed /\ len[there] = len[w]
CommitRefused(i) ==
    /\ Queued(i) # {}
    /\ Lowest(Queued(i)) \in fresh
    /\ ~current[i]
    /\ LET w == Lowest(Queued(i))
       IN IF FoundStored(w)
          THEN /\ ph' = [ph EXCEPT ![w] = "committed"]
               /\ UNCHANGED failed
          ELSE /\ ph' = [v \in Writes |-> IF v \in Queued(i) THEN "refused" ELSE ph[v]]
               /\ failed' = [failed EXCEPT ![i] = @ \cup RowPlaces(Queued(i))]
    /\ LosesView(i)
    /\ UNCHANGED <<start, len, silo, packed, before, answers, store, owns, passed, nxt, last, current, sick, doomed, faults>>

\* A batch claimed under an older view is refused without asking the store, and alone.
CommitOutdated(i) ==
    /\ Queued(i) # {}
    /\ LET w == Lowest(Queued(i))
       IN /\ w \notin fresh \/ ~MayCommit(w)
          /\ ph' = [ph EXCEPT ![w] = "refused"]
          /\ failed' = [failed EXCEPT ![i] = @ \cup RowPlaces({w})]
    /\ UNCHANGED <<start, len, silo, packed, before, fresh, answers, store, owns, passed, nxt, last, known, current, sick, doomed, faults>>

---------------------------------------------------------------------------
\* The answer to the caller.

Unanswered(w) == ph[w] # "new" /\ w \notin conf \cup told

\* The old rule: the batch's rows, and the phase 2 of the batch before it.
OldSaysStored(w) ==
    /\ ph[w] \in {"queued", "committed", "refused"}
    /\ IF before[w] = None THEN TRUE ELSE ph[before[w]] = "committed"
OldSaysFailed(w) ==
    ph[w] \in {"norows", "late"} \/ (before[w] # None /\ ph[IF before[w] = None THEN w ELSE before[w]] = "refused")

SaysStored(w) == IF silo[w] \in OldSilos THEN OldSaysStored(w) ELSE ph[w] = "committed"
SaysFailed(w) == IF silo[w] \in OldSilos THEN OldSaysFailed(w) ELSE ph[w] \in {"refused", "norows", "late"}

Confirm(w) ==
    /\ Unanswered(w)
    /\ SaysStored(w)
    /\ conf' = conf \cup {w}
    /\ UNCHANGED <<batches, told, store, views, faults>>

\* The shard fails the later batches with it, and takes no write until it has resynced.
Tell(w) ==
    /\ Unanswered(w)
    /\ ~SaysStored(w)
    /\ SaysFailed(w)
    /\ told' = told \cup {v \in Of(silo[w]) : Unanswered(v) /\ start[v] >= start[w]}
    /\ failed' = [failed EXCEPT ![silo[w]] = @ \cup RowPlaces({w})]
    /\ sick' = [sick EXCEPT ![silo[w]] = TRUE]
    /\ UNCHANGED <<batches, conf, store, owns, passed, nxt, last, known, current, doomed, faults>>

---------------------------------------------------------------------------
\* The resync. It reads TAIL and what lies above it, and writes TAIL and the manifest: one step,
\* because production writes TAIL conditionally and starts again if another silo wrote meanwhile.
\* It deletes what it could not keep in a later step, which nothing makes conditional.

\* It takes every batch it finds above TAIL, lowest first, also above a gap. A gap is an offset
\* that nobody was promised. Only a batch that starts inside one already taken is left.
Takes(o, end) == o > end

RECURSIVE Walk(_, _, _, _, _)
Walk(o, end, found, r, m) ==
    IF o >= MaxOff THEN [end |-> end, add |-> found]
    ELSE IF r[o] # None /\ m[o] = None /\ Takes(o, end)
         THEN Walk(o + 1, End(r[o]), found \cup {o}, r, m)
         ELSE Walk(o + 1, end, found, r, m)

Reconciles(i, r, m, t, known0) ==
    LET plan == Walk(t + 1, t, {}, r, m)
        end == plan.end
        \* Rows at the start of a packed batch are another batch's: that one has none.
        left == {o \in Offs : /\ r[o] # None /\ m[o] \in packed \cup {None} /\ o \notin plan.add
                              /\ o > t \/ (o \in known0 /\ o <= end)}
        none == end = NoTail
    IN /\ mani' = [o \in Offs |-> IF o \in plan.add THEN r[o] ELSE m[o]]
       /\ rows' = r
       /\ tail' = end
       /\ passed' = end
       /\ doomed' = [doomed EXCEPT ![i] = @ \cup left]
       /\ nxt' = [nxt EXCEPT ![i] = end + 1]
       /\ failed' = [failed EXCEPT ![i] = {o \in known0 : o > end}]
       /\ known' = [known EXCEPT ![i] = FALSE]
       /\ current' = [j \in Silos |-> none /\ j # i /\ current[j]]
       /\ sick' = [sick EXCEPT ![i] = FALSE]

\* The rows that a resync could not keep go. It asks nobody whether they are still the same.
Deletes(i) ==
    /\ doomed[i] # {}
    /\ rows' = [o \in Offs |-> IF o \in doomed[i] THEN None ELSE rows[o]]
    /\ doomed' = [doomed EXCEPT ![i] = {}]
    /\ UNCHANGED <<batches, answers, mani, tail, owns, passed, nxt, last, known, current, failed, sick, faults>>

\* A shard resyncs once nothing of its own is under way.
Resync(i) ==
    /\ i \in owns
    /\ sick[i]
    /\ doomed[i] = {}
    /\ Moving(i) = {}
    /\ Reconciles(i, rows, mani, tail, failed[i])
    /\ fresh' = fresh \ Of(i)
    /\ UNCHANGED <<start, len, silo, packed, ph, before, answers, owns, last, faults>>

\* A silo stops, and the shard opens again. A row write under way may still be stored first,
\* and so may the phase 2 it was in.
SiloStops(i, w, second) ==
    /\ i \in owns
    /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ w # None => (ph[w] = "writing" /\ silo[w] = i /\ rows[start[w]] = None)
    /\ second => (Queued(i) # {} /\ Lowest(Queued(i)) \in fresh /\ current[i])
    /\ LET r == IF w = None THEN rows ELSE [rows EXCEPT ![start[w]] = w]
           c == Lowest(Queued(i))
           m == IF second THEN [mani EXCEPT ![start[c]] = c] ELSE mani
           t == IF second THEN Max(tail, End(c)) ELSE tail
       IN Reconciles(i, r, m, t, {})
    /\ told' = told \cup {v \in Of(i) : Unanswered(v)}
    /\ ph' = [v \in Writes |-> IF v \in Moving(i) THEN "refused" ELSE ph[v]]
    /\ fresh' = fresh \ Of(i)
    /\ last' = [last EXCEPT ![i] = None]
    /\ UNCHANGED <<start, len, silo, packed, before, conf, owns>>

\* Another silo opens the shard while this one still runs.
SecondSiloOpens ==
    /\ owns = {1}
    /\ faults < MaxFaults
    /\ faults' = faults + 1
    /\ owns' = Silos
    /\ Reconciles(2, rows, mani, tail, {})
    /\ UNCHANGED <<batches, answers, last>>

Stutter == UNCHANGED vars

Next ==
    \/ \E i \in Silos, l \in 1..2, pack \in BOOLEAN : Start(i, l, pack)
    \/ \E i \in Silos : StartsTooLow(i)
    \/ \E w \in Writes : RowsStored(w)
    \/ \E w \in Writes : RowsCollide(w)
    \/ \E w \in Writes, late \in BOOLEAN : RowsFail(w, late)
    \/ \E w \in Writes : RowsStoredLate(w)
    \/ \E i \in Silos : CommitStored(i)
    \/ \E i \in Silos, stored \in BOOLEAN : CommitFails(i, stored)
    \/ \E w \in Writes : PackedStoredLate(w)
    \/ \E i \in Silos : CommitRefused(i)
    \/ \E i \in Silos : CommitOutdated(i)
    \/ \E w \in Writes : Confirm(w)
    \/ \E w \in Writes : Tell(w)
    \/ \E i \in Silos : Resync(i)
    \/ \E i \in Silos : Deletes(i)
    \/ \E i \in Silos, w \in Writes \cup {None}, second \in BOOLEAN : SiloStops(i, w, second)
    \/ SecondSiloOpens
    \/ Stutter

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A w \in Writes :
        /\ WF_vars(RowsStored(w))
        /\ WF_vars(RowsCollide(w))
        /\ WF_vars(Confirm(w))
        /\ WF_vars(Tell(w))
    /\ \A i \in Silos :
        /\ WF_vars(CommitStored(i))
        /\ WF_vars(CommitRefused(i))
        /\ WF_vars(CommitOutdated(i))
        /\ WF_vars(Deletes(i))
====
