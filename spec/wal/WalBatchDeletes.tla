---- MODULE WalBatchDeletes ----
EXTENDS Integers, FiniteSets, Sequences

\* Atomic batches that delete a counter, set or map which other batches change (#7162).
\*
\* A batch is prepared, later confirmed, and its end reaches the leaf later still. The ends of two batches
\* come in any order, and an opening applies them in another. A change is added to what the row holds when its
\* end is applied, and gives the row a newer stamp. So a change whose end came after a batch's delete brought the
\* key back, and a delete whose end came after a change found a newer row and left it. The rules:
\*
\* - The prepares decide. A change that was prepared before a batch's delete is deleted with the key. When the
\*   delete's end is applied, such changes that are still open are dropped.
\* - If such a change ends first, the row notes the delete that all in it is older than. That delete then removes the
\*   row although its stamp is newer. A snapshot takes the note along.
\* - What begins once a batch is confirmed comes after it. So a write, a new prepare and an ordinary delete first
\*   apply the batches that are confirmed and whose end has not come.
\* - A change names the delete it was made on, in its record and its prepare. An opening drops what is older.
\* - A change that ends on a delete it does not name logs the row it leaves. This record names its batch, so that an
\*   opening gives the row the note again.
\* - An opening asks, before it adds a batch's change, whether a delete that was prepared later is confirmed. A write
\*   in between can hide that the leaf had applied it.
\* - A running leaf reads its log again, from where its snapshot or its birth says, and not always to the end. The row it
\*   has can be ahead of that. A change that it has settled itself, or that was in the row it was given by another leaf, is
\*   not added again once it has been deleted: it may not have read the delete.
\* - An opening can apply a batch's end before it has read all. The change then gets a stamp just above its own prepare and
\*   its own row, not above what the leaf's clock says, or a later delete that is read after it would leave it. It waits if a
\*   delete that its prepare does not name lies over it. And the row that an older change's end left, read after a batch's
\*   delete has been applied, is passed over.
\*
\* One leaf and one key of its log, up to MaxCalls calls of each kind. A write or a prepare that begins while a
\* batch's delete is undecided has no certain place in the order, and is left out. WalDeleteOrder has what goes on
\* while a call is being logged, and range deletes. See BatchDeletesRefinement.md.
CONSTANTS
    MaxCalls,   \* calls the clients make: changes, deletes and batches
    MaxOpens,   \* how often the leaf stops and opens again
    MaxSaves,   \* how many snapshots it stores
    MaxMoves,   \* how often the key moves to a new leaf
    MaxReads,   \* how often an open leaf reads its log again
    Lags,       \* 1 if a snapshot can claim less of the log than its row holds, 0 if not
    Early       \* 1 if an opening can apply one batch's end before it has read all of the log, 0 if not

Calls == 1..MaxCalls
Kinds == {"change", "delete", "staged", "removal"}    \* the last two: what a batch prepares
Phases == {"done", "open", "confirmed", "aborted"}
RecordKinds == {"change", "delete", "prepare", "left", "raised", "copy", "copied delete"}
ReadsAgain == MaxMoves + MaxReads + Lags > 0    \* otherwise nothing is read twice, and the leaf keeps no list

VARIABLES
    n,       \* the calls begun so far
    call,    \* per call: its kind, its phase, its stamp, the delete its prepare names (0: none), and how long
             \* the log was when it was confirmed (at, kept only for early ends)
    clock,   \* the leaf's clock
    leaf,    \* the row (stamp, deleted, the calls it shows), the open delete that all in it is older than (below, 0:
             \* none), the delete under it (under), the batches whose prepare the leaf holds (held), those whose change
             \* it has settled (ended), and where the record of the row it was given stands, with its stamp (given)
    log,     \* the log's records of the key: the kind, the call, the stamp, the delete it names (on), and the
             \* undecided changes a delete met (open), or all that the row shows
    snap,    \* the stored snapshot, or what a new leaf was told: the leaf as it was, and how many records it has read
    truth,   \* ghost: the calls the key has to show
    gone,    \* ghost: changes whose batch has not been decided, below a confirmed delete
    opens, saves, moves, reads

counts == <<opens, saves, moves, reads>>
vars == <<n, call, clock, leaf, log, snap, truth, gone, counts>>

NoCall == [kind |-> "none", phase |-> "done", ts |-> 0, on |-> 0, at |-> 0]
NoLeaf == [ts |-> 0, deleted |-> FALSE, shows |-> {}, below |-> 0, under |-> 0, held |-> {}, ended |-> {},
           given |-> [at |-> 0, ts |-> 0]]
Tombstone(s, ts) == [s EXCEPT !.ts = ts, !.deleted = TRUE, !.shows = {}, !.below = 0, !.under = 0]
Next8(t) == ((t \div 8) + 1) * 8
Max(x, y) == IF x > y THEN x ELSE y
Least(s) == CHOOSE x \in s : \A y \in s : x <= y

LeafType(s) ==
    /\ s.ts >= 0 /\ s.deleted \in BOOLEAN /\ s.shows \subseteq 1..n /\ s.held \subseteq 1..n
    /\ s.below >= 0 /\ s.under >= 0 /\ s.ended \subseteq 1..n /\ s.given.at \in 0..Len(log) /\ s.given.ts >= 0
    /\ s.deleted => s.shows = {}
TypeOK ==
    /\ n \in 0..MaxCalls
    /\ \A i \in Calls : IF i <= n THEN call[i].kind \in Kinds /\ call[i].phase \in Phases /\ call[i].at \in 0..Len(log)
                                 ELSE call[i] = NoCall
    /\ LeafType(leaf) /\ LeafType(snap.leaf)
    /\ snap.read \in 0..Len(log)
    /\ \A i \in 1..Len(log) : log[i].kind \in RecordKinds /\ log[i].call \in 0..n /\ log[i].set \subseteq 1..n
    /\ truth \subseteq 1..n /\ gone \subseteq 1..n
    /\ opens \in 0..MaxOpens /\ saves \in 0..MaxSaves /\ moves \in 0..MaxMoves /\ reads \in 0..MaxReads

Live(s) == s.ts # 0 /\ ~s.deleted
Record(kind, i, ts, on, set) == [kind |-> kind, call |-> i, ts |-> ts, on |-> on, set |-> set]
Staged(bs) == {b \in bs : call[b].kind = "staged"}
Confirmed(s) == {b \in s.held : call[b].phase = "confirmed"}

\* The leaf no longer holds the prepares of these batches, and has settled what they change.
Without(s, bs) == [s EXCEPT !.held = @ \ bs, !.ended = IF ReadsAgain THEN @ \cup Staged(bs) ELSE @]

\* The deletes the leaf holds that were prepared after batch b.
Later(s, b) ==
    {d \in s.held : call[d].kind = "removal" /\ call[d].phase # "aborted" /\ call[d].ts > call[b].ts}

\* The note of the row once b's change is in it: the oldest of these that all in the row is older than.
NoteAfter(s, b) ==
    LET over == {d \in Later(s, b) : \/ ~Live(s)
                                     \/ s.ts < call[d].ts
                                     \/ s.below # 0 /\ s.below <= call[d].ts}
    IN  IF over = {} THEN 0 ELSE Least({call[d].ts : d \in over})

\* What a batch prepared before a delete stamped t does not count any more.
Dropped(bs, t) == {b \in Staged(bs) : call[b].ts < t}

\* The row without what is older than the delete that a change was made on.
MadeOn(s, on) == IF on # 0 /\ s.ts < on THEN Tombstone(s, on) ELSE s

\* The end of batch b on leaf s. Its change gets the stamp t.
LandChange(s, b, t) ==
    LET was == MadeOn(Without(s, {b}), call[b].on)
    IN  [was EXCEPT !.ts = t, !.deleted = FALSE, !.shows = @ \cup {b}, !.below = NoteAfter(was, b),
                    !.under = IF was.deleted THEN was.ts ELSE @]
LandDelete(s, b) ==
    LET t == call[b].ts
        left == Without(s, {b} \cup Dropped(s.held, t))
    IN  IF s.ts < t THEN Tombstone(left, t)
        ELSE IF Live(s) /\ s.below # 0 /\ s.below <= t THEN Tombstone(left, s.ts + 1)
        ELSE left

---------------------------------------------------------------------------
\* A running leaf. It logs what an opening could not tell from the prepares.

Now == [leaf |-> leaf, clock |-> clock, log |-> log]
Land(r, b) ==
    IF call[b].kind = "staged"
    THEN LET t == Next8(r.clock)
             s == LandChange(r.leaf, b, t)
         IN  [leaf |-> s, clock |-> t,
              log |-> IF s.under > call[b].on THEN Append(r.log, Record("left", b, t, s.under, s.shows)) ELSE r.log]
    ELSE LET s == LandDelete(r.leaf, b)
         IN  IF s.deleted /\ s.ts # r.leaf.ts /\ s.ts # call[b].ts
             THEN [leaf |-> s, clock |-> Max(r.clock, s.ts),
                   log |-> Append(r.log, Record("raised", b, s.ts, 0, Staged(s.held)))]
             ELSE [r EXCEPT !.leaf = s]

\* The leaf after it has applied the confirmed batches whose end has not come.
RECURSIVE Settled(_)
Settled(r) == IF Confirmed(r.leaf) = {} THEN r ELSE Settled(Land(r, Least(Confirmed(r.leaf))))

\* A write and a prepare ask only if a batch deletes the key.
SettledIfDeleted(r) == IF \E b \in r.leaf.held : call[b].kind = "removal" THEN Settled(r) ELSE r

---------------------------------------------------------------------------
\* The log is read: by an opening, or again by an open leaf.

\* Whether batch b's change, whose prepare stands at p, has been in the row and was deleted since. The stamps say that: of the
\* row, of the delete under it, and of the row that was given.
IsDone(s, b, p) ==
    /\ call[b].kind = "staged" /\ b \notin s.held /\ b \notin s.shows
    /\ b \in s.ended \/ (p < s.given.at /\ call[b].ts <= s.given.ts)

\* The row has been deleted since a record stamped ts, which names the delete on, was logged.
IsDeletedSince(s, ts, on) == s.ts >= ts /\ (s.deleted \/ (s.under > ts /\ on < s.under))

\* The row that a change's end left, while the end of a delete that was prepared later has been applied already (first).
IsLeftForRemoved(r, first) ==
    first # 0 /\ r.call # first /\ call[first].kind = "removal" /\ call[r.call].ts < call[first].ts

Read(s, r, p, first) ==
    CASE r.kind = "prepare" ->
            IF call[r.call].phase = "aborted" \/ IsDone(s, r.call, p) THEN s ELSE [s EXCEPT !.held = @ \cup {r.call}]
      [] r.kind = "change" ->
            LET was == MadeOn(s, r.on)
            IN  IF IsDeletedSince(s, r.ts, r.on) \/ (s.ts >= r.ts /\ r.call \in s.shows) THEN s
                ELSE [was EXCEPT !.ts = Max(r.ts, was.ts + 1), !.deleted = FALSE, !.shows = @ \cup {r.call}, !.below = 0,
                                 !.under = Max(r.on, IF was.deleted THEN was.ts ELSE @)]
      [] r.kind \in {"delete", "raised"} ->
            LET left == Without(s, Dropped(s.held, r.ts) \ r.set)
            IN  IF s.ts < r.ts THEN Tombstone(left, r.ts) ELSE left
      [] r.kind = "copied delete" ->
            LET given == [s EXCEPT !.given = [at |-> p, ts |-> r.ts]]
            IN  IF s.ts < r.ts THEN Tombstone(given, r.ts) ELSE given
      [] r.kind = "copy" ->
            LET given == [s EXCEPT !.given = [at |-> p, ts |-> r.ts]]
            IN  IF s.ts >= r.ts /\ (s.deleted \/ s.under > r.on \/ r.set \subseteq s.shows) THEN given
                ELSE [given EXCEPT !.ts = IF s.ts < r.ts THEN r.ts ELSE s.ts + 1, !.deleted = FALSE, !.below = 0, !.under = r.on,
                                   !.shows = IF Live(s) /\ s.under = r.on THEN @ \cup r.set ELSE r.set]
      [] r.kind = "left" ->
            LET joins == Live(s) /\ s.under = r.on
                was == IF joins THEN s ELSE Tombstone(s, r.on)
                shows == was.shows \cup r.set
            IN  IF (s.deleted /\ s.ts > r.ts) \/ (s.ts >= r.ts /\ s.under > r.on) \/ IsLeftForRemoved(r, first) THEN s
                ELSE [s EXCEPT !.ts = IF shows = r.set \/ shows = s.shows THEN Max(s.ts, r.ts) ELSE Max(s.ts, r.ts) + 1,
                               !.deleted = FALSE, !.shows = shows,
                               !.below = IF r.call \in s.held THEN NoteAfter(was, r.call)
                                         ELSE IF joins /\ shows = s.shows THEN s.below ELSE 0,
                               !.under = r.on]

RECURSIVE ReadThrough(_, _, _, _)
ReadThrough(s, i, last, first) == IF i > last THEN s ELSE ReadThrough(Read(s, log[i], i, first), i + 1, last, first)

\* The end of a batch that is applied once the log has been read. The leaf asks first.
LandInOpening(s, b) ==
    IF call[b].kind = "removal" THEN LandDelete(s, b)
    ELSE IF \E d \in Later(s, b) : call[d].phase = "confirmed" THEN Without(s, {b})
    ELSE LandChange(s, b, Max(MadeOn(s, call[b].on).ts, call[b].ts) + 1)

\* A change waits for the end of the log if a delete lies over it that its prepare does not name.
Waits(s, b) ==
    LET over == IF s.deleted THEN s.ts ELSE s.under
    IN  call[b].kind = "staged" /\ call[b].ts < over /\ call[b].on < over

\* The leaf once it has read all. It may have applied the end of one batch at a position p, not before the end was logged.
HasRead ==
    LET start == [snap.leaf EXCEPT !.held = {b \in @ : call[b].phase # "aborted"}]
        early(p) ==
            LET s == ReadThrough(start, snap.read + 1, p, 0)
            IN  {ReadThrough(LandInOpening(s, b), p + 1, Len(log), b) : b \in {x \in Confirmed(s) : call[x].at <= p /\ ~Waits(s, x)}}
    IN  {ReadThrough(start, snap.read + 1, Len(log), 0)}
        \cup (IF Early = 1 THEN UNION {early(p) : p \in snap.read..(Len(log) - 1)} ELSE {})

\* All that can come out, as it applies the ends in any order.
RECURSIVE Opened(_)
Opened(s) == IF Confirmed(s) = {} THEN {s} ELSE UNION {Opened(LandInOpening(s, b)) : b \in Confirmed(s)}
Openings == UNION {Opened(s) : s \in HasRead}

---------------------------------------------------------------------------
\* The properties. Whatever the order of the ends that are still to come, the key shows what it has to.

RECURSIVE Ends(_)
Ends(r) == IF Confirmed(r.leaf) = {} THEN {r.leaf} ELSE UNION {Ends(Land(r, b)) : b \in Confirmed(r.leaf)}
LeafIsRight == \A s \in Ends(Now) : s.shows = truth
OpeningIsRight == \A s \in Openings : s.shows = truth

Init ==
    /\ n = 0
    /\ call = [i \in Calls |-> NoCall]
    /\ clock = 0
    /\ leaf = NoLeaf
    /\ log = <<>>
    /\ snap = [leaf |-> NoLeaf, read |-> 0]
    /\ truth = {}
    /\ gone = {}
    /\ opens = 0
    /\ saves = 0
    /\ moves = 0
    /\ reads = 0

---------------------------------------------------------------------------
Begin(kind, phase, ts, on) ==
    /\ n' = n + 1
    /\ call' = [call EXCEPT ![n + 1] = [kind |-> kind, phase |-> phase, ts |-> ts, on |-> on, at |-> 0]]
NoDeleteUndecided == \A i \in Calls : ~(call[i].kind = "removal" /\ call[i].phase = "open")
Under(s) == IF s.deleted THEN s.ts ELSE s.under

\* A write that adds to the counter.
Change ==
    /\ n < MaxCalls
    /\ NoDeleteUndecided
    /\ LET r == SettledIfDeleted(Now)
           t == Next8(r.clock)
           s == r.leaf
       IN  /\ Begin("change", "done", t, 0)
           /\ leaf' = [s EXCEPT !.ts = t, !.deleted = FALSE, !.shows = @ \cup {n + 1}, !.below = 0, !.under = Under(s)]
           /\ clock' = t
           /\ log' = Append(r.log, Record("change", n + 1, t, Under(s), {}))
    /\ truth' = truth \cup {n + 1}
    /\ UNCHANGED <<snap, gone, counts>>

\* A batch prepares to add to it.
Stage ==
    /\ n < MaxCalls
    /\ NoDeleteUndecided
    /\ LET r == SettledIfDeleted(Now)
           t == Next8(r.clock)
       IN  /\ Begin("staged", "open", t, Under(r.leaf))
           /\ leaf' = [r.leaf EXCEPT !.held = @ \cup {n + 1}]
           /\ clock' = t
           /\ log' = Append(r.log, Record("prepare", n + 1, t, 0, {}))
    /\ UNCHANGED <<snap, truth, gone, counts>>

\* A batch prepares to delete the key.
StageDelete ==
    /\ n < MaxCalls
    /\ Begin("removal", "open", Next8(clock), 0)
    /\ leaf' = [leaf EXCEPT !.held = @ \cup {n + 1}]
    /\ clock' = Next8(clock)
    /\ log' = Append(log, Record("prepare", n + 1, Next8(clock), 0, {}))
    /\ UNCHANGED <<snap, truth, gone, counts>>

\* An ordinary delete. It names the undecided changes, which come after it. Without a row it logs nothing.
Delete ==
    /\ n < MaxCalls
    /\ LET r == Settled(Now)
           t == Next8(r.clock)
       IN  IF Live(r.leaf)
           THEN /\ Begin("delete", "done", t, 0)
                /\ leaf' = Tombstone(r.leaf, t)
                /\ clock' = t
                /\ log' = Append(r.log, Record("delete", n + 1, t, 0, Staged(r.leaf.held)))
           ELSE /\ Begin("delete", "done", 0, 0)
                /\ leaf' = r.leaf
                /\ clock' = r.clock
                /\ log' = r.log
    /\ truth' = {}
    /\ UNCHANGED <<snap, gone, counts>>

\* A batch is confirmed. A delete takes with it all that was there, and the changes prepared before it.
Confirm(b) ==
    /\ call[b].phase = "open"
    /\ call' = [call EXCEPT ![b].phase = "confirmed", ![b].at = IF Early = 1 THEN Len(log) ELSE 0]
    /\ IF call[b].kind = "removal"
       THEN /\ truth' = {}
            /\ gone' = gone \cup {i \in Calls : call[i].kind = "staged" /\ call[i].phase = "open" /\ call[i].ts < call[b].ts}
       ELSE /\ truth' = IF b \in gone THEN truth ELSE truth \cup {b}
            /\ UNCHANGED gone
    /\ UNCHANGED <<n, clock, leaf, log, snap, counts>>

Abort(b) ==
    /\ call[b].phase = "open"
    /\ call' = [call EXCEPT ![b].phase = "aborted"]
    /\ leaf' = [leaf EXCEPT !.held = @ \ {b}]
    /\ UNCHANGED <<n, clock, log, snap, truth, gone, counts>>

\* The end of a confirmed batch reaches the leaf.
End(b) ==
    /\ b \in Confirmed(leaf)
    /\ LET r == Land(Now, b)
       IN  leaf' = r.leaf /\ clock' = r.clock /\ log' = r.log
    /\ UNCHANGED <<n, call, snap, truth, gone, counts>>

\* A snapshot is stored. It holds the row as it is, and can claim less. It does not say where the row it was given stands.
Save ==
    /\ saves < MaxSaves
    /\ \E p \in (IF Lags = 1 THEN snap.read ELSE Len(log))..Len(log) : snap' = [leaf |-> [leaf EXCEPT !.given = NoLeaf.given], read |-> p]
    /\ saves' = saves + 1
    /\ UNCHANGED <<n, call, clock, leaf, log, truth, gone, opens, moves, reads>>

\* The leaf stops and opens again.
Open ==
    /\ opens < MaxOpens
    /\ leaf' \in Openings
    /\ clock' = Next8(Max(clock, leaf'.ts))
    /\ opens' = opens + 1
    /\ UNCHANGED <<n, call, log, snap, truth, gone, saves, moves, reads>>

\* The key moves to a new leaf, which logs the row it is given and is told which batches are open, but not what the row holds.
\* It has no snapshot, and reads the log from a position the old leaf had read to. A row with a note is left out.
Move ==
    /\ moves < MaxMoves
    /\ leaf.below = 0
    /\ LET logged == IF leaf.ts = 0 THEN log
                     ELSE Append(log, Record(IF leaf.deleted THEN "copied delete" ELSE "copy", 0, leaf.ts, leaf.under, leaf.shows))
       IN  /\ log' = logged
           /\ leaf' = [leaf EXCEPT !.ended = {},
                                   !.given = IF leaf.ts = 0 THEN [at |-> 0, ts |-> 0] ELSE [at |-> Len(logged), ts |-> leaf.ts]]
    /\ \E p \in snap.read..Len(log) : snap' = [leaf |-> [NoLeaf EXCEPT !.held = leaf.held], read |-> p]
    /\ moves' = moves + 1
    /\ UNCHANGED <<n, call, clock, truth, gone, opens, saves, reads>>

\* An open leaf reads its log again as far as some position, and applies the ends it then knows.
ReadOn ==
    /\ reads < MaxReads
    /\ \E p \in (snap.read + 1)..Len(log) : leaf' \in Opened(ReadThrough(leaf, snap.read + 1, p, 0))
    /\ clock' = Max(clock, leaf'.ts)
    /\ reads' = reads + 1
    /\ UNCHANGED <<n, call, log, snap, truth, gone, opens, saves, moves>>

Stutter == UNCHANGED vars

Next ==
    \/ Change
    \/ Stage
    \/ StageDelete
    \/ Delete
    \/ \E b \in Calls : Confirm(b)
    \/ \E b \in Calls : Abort(b)
    \/ \E b \in Calls : End(b)
    \/ Save
    \/ Open
    \/ Move
    \/ ReadOn
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
