---- MODULE ShardOwnershipCounterBase ----
EXTENDS Integers, Naturals, FiniteSets, Sequences

\* A counter that a shard split or merge moves, while it is increased and deleted (#7036, #7038,
\* #7049, #7050, #7053, #7064, #7078).
\*
\* A counter's row does not say what had been deleted under it. A leaf that gets a copy joins it with
\* its row, and a join keeps what either side holds, a deleted amount included. A leaf also reads
\* records again that its rows are ahead of, those of the other shard among them. This module checks
\* the rules that tell a deleted amount from one that counts:
\*   Base.      A row has a base, the newest delete under it: what is older and not in the row is gone.
\*              Every change and copy names it, also on its way to another shard.
\*   Join.      Of two rows the newer base counts for both. A side that is older than it is dropped, and
\*              the others are joined, also if the copy is the older one.
\*   Stamp.     A joined row is as new as its newest part, or one step above the newer side if that one
\*              does not hold everything. So a delete that is newer than both removes it.
\*   Foreign.   A change that another shard logged loses to a newer live row.
\*   Removed.   A leaf that has cleaned up a deleted row remembers its stamp, as the base of what comes.
\*
\* A copy that does not name its base, as one of v10.6.0, is ShardOwnershipCounter's subject.
\*
\* A copy is read on one shard, logged on the other, and lands there. One key, up to three moves: a
\* split or merge from shard 1 to shard 2, a merge back, and there again. A row is named by the
\* increases whose amount it holds. Each shard has a clock of its own.
CONSTANTS
    MaxCalls,        \* increases and deletes the clients make
    MaxCopies,       \* copy passes of all moves
    MaxOpens,        \* times a leaf opens and goes on from there
    MaxSnapshots,    \* snapshots that are stored and get old
    MaxMoves,        \* 1, 2 with the way back, or 3 with the same way once more
    Ranges,          \* range deletes among them
    GivenUp,         \* a copy pass can be given up: 0 never, 1 while its copy is being logged, 2 before that as well
    Overlap,         \* TRUE: other steps run between an increase's stamp, its record and its landing
    Lagging,         \* TRUE: clocks lag, so a new stamp can be just one step above another shard's
    OnlyMerges,      \* TRUE: the first move is a merge, and a snapshot is stored only of a row that is deleted on
                     \* the shard the key goes to
    MaxRemovals,     \* deleted rows that are cleaned up
    Divides          \* the key's leaf can divide once, and the key goes to the new leaf: 0 never, 1 on either shard,
                     \* 2 only on shard 2, to which the first move goes

Shards == {1, 2}
Dividing == IF Divides = 0 THEN {} ELSE Divides..2
Calls == 1..MaxCalls
Max(x, y) == IF x > y THEN x ELSE y
NewStamp(s, t) == IF Lagging THEN CHOOSE u \in (t + 1)..(t + 3) : u % 3 = s ELSE ((t \div 12) + 1) * 12 + 4 * s
Seen(f, s, t) == [f EXCEPT ![s] = Max(@, t)]

\* A row: its stamp, whether it is a tombstone, the increases it holds, whether a move brought it,
\* whether the leaf knows that it is a counter, and whether this shard has logged anything of it.
None == [ts |-> 0, dead |-> FALSE, shows |-> {}, mig |-> FALSE, known |-> FALSE, own |-> TRUE]
Live(r) == r.ts # 0 /\ ~r.dead
Tomb(t, mig) == [ts |-> t, dead |-> TRUE, shows |-> {}, mig |-> mig, known |-> FALSE, own |-> TRUE]
\* The newer of two rows; of two with one stamp, the tombstone. Of two that hold different amounts the
\* larger bytes win. That can be either, and here it is the one that is there. Of two that hold the
\* same, the one a move brought.
Put(r, v) == IF \/ v.ts > r.ts
                \/ v.ts = r.ts /\ v.dead /\ ~r.dead
                \/ v.ts = r.ts /\ v.dead = r.dead /\ v.shows = r.shows /\ v.mig /\ ~r.mig THEN v ELSE r

VARIABLES
    n,       \* calls begun
    call,    \* per call: kind, shard, phase, stamp, the delete it names; for a range delete the
             \* shards it has still to visit and those it has visited
    last,    \* per shard: its clock, the newest stamp it has given or taken over
    leaf,    \* per shard: the row, its base, the newest delete the leaf remembers, the newest one whose
             \* row it has cleaned up, and for a leaf that a division bore, the record with which it
             \* got the row
    wal,     \* the log both shards write to
    merge,   \* the first move is a merge: shard 2 was in the map before
    phase,   \* the move under way: "none", "window", "frozen", "moved"
    moves,   \* moves begun
    owner,   \* the shard the map gives the key to
    carry,   \* the copies under way: 1 of the pass that runs, 2 of one that was given up
    passed,  \* the row an increase passes on, while it is being logged on the other shard
    copies,  \* copy passes begun
    final,   \* a copy read since the last change of phase has landed
    inPlace, \* a range delete's record is read where it stands, or after all others
    opens,   \* openings so far
    removals, \* deleted rows cleaned up so far
    kept,    \* a stored snapshot: its shard, what it holds, the first record it does not claim
    ended    \* ghost: pairs <<i, j>>: call i had ended before call j began

\* What only some steps change.
side == <<passed, inPlace, opens, removals, kept, ended>>
vars == <<n, call, last, leaf, wal, merge, phase, moves, owner, carry, passed, copies, final, inPlace, opens, removals, kept, ended>>

NoCall == [kind |-> "none", sh |-> 1, phase |-> "new", ts |-> 0, on |-> 0, left |-> {}, seen |-> {}]
\* base: the one r was sent with. on: the one v was logged with.
NoCarry == [step |-> "none", at |-> 0, to |-> 1, r |-> None, base |-> 0, v |-> None, on |-> 0, found |-> 0]
Passes == {1, 2}
NewLeaf == [row |-> None, below |-> 0, recent |-> 0, removed |-> 0, born |-> 0]
NoSnapshot == [sh |-> 0, l |-> NewLeaf, from |-> 1]
Other(s) == 3 - s

\* The move goes from the owner to the other shard until the map changes, and is over after that.
Source == IF phase = "moved" THEN Other(owner) ELSE owner
Target == Other(Source)
\* The shard refuses calls for the key, and holds an old row of it.
Sealed(s) == s # owner /\ (moves >= 2 \/ (moves = 1 /\ phase \in {"none", "moved"} /\ s = 1))

InMap == IF owner = 2 THEN IF merge THEN {2} ELSE {1, 2}
         ELSE IF (merge /\ moves < 2) \/ (moves = 2 /\ phase \in {"window", "frozen"}) THEN {1, 2} ELSE {1}

---------------------------------------------------------------------------
\* What a leaf knows of deletes.
NoteBelow(l, t) == [l EXCEPT !.below = Max(@, t)]
\* A change or copy stamped t meets the row: the delete it finds there, or if there is no row a
\* remembered one, or the newest that was cleaned up. One older than that does not stand on it: the
\* delete may come here once more.
Under(d, t) == IF d < t THEN d ELSE 0
Meet(l, t) == IF l.row.dead THEN NoteBelow(l, l.row.ts)
              ELSE IF l.row.ts = 0 THEN NoteBelow(l, Max(Under(l.recent, t), Under(l.removed, t))) ELSE l
\* The base a live row is sent with.
BaseOf(l) == IF Live(l.row) THEN l.below ELSE 0

---------------------------------------------------------------------------
\* Two live rows are joined. The newer one keeps its stamp if it holds everything.
JoinedStamp(a, r) == IF a.ts >= r.ts /\ r.shows \subseteq a.shows THEN a.ts
                     ELSE IF r.ts > a.ts /\ a.shows \subseteq r.shows THEN r.ts ELSE Max(a.ts, r.ts) + 1
Joined(a, r) == [ts |-> JoinedStamp(a, r), dead |-> FALSE, shows |-> a.shows \cup r.shows,
                 mig |-> a.mig, known |-> TRUE, own |-> TRUE]
\* A side was put on the base if it is newer. A delete removes a row of the same stamp, so one that is only
\* as new was put on it if it names it: own is the base it has itself.
Stands(r, own, base) == r.ts > base \/ (r.ts = base /\ own = base)
\* A copy r with its base arrives on a leaf l. The result: whether it is taken, what is logged and stored.
Arrive(l, r, base, sealed) ==
    LET silent == ~Live(r) \/ (l.row.dead /\ r.ts < l.row.ts)
        met == IF silent THEN l ELSE NoteBelow(Meet(l, r.ts), base)
        old == Live(r) /\ ~l.row.dead /\ ~Stands(r, base, met.below)
        joins == Live(r) /\ Live(l.row) /\ ~old /\ Stands(l.row, l.below, met.below)
        refused == ~joins /\ l.row.ts # 0 /\ ~l.row.mig /\ ~sealed /\ (l.row.dead \/ ~Live(r))
    IN  [taken |-> ~old /\ ~refused, joins |-> joins, on |-> IF silent THEN 0 ELSE met.below,
         v |-> IF joins THEN Joined(l.row, r) ELSE [r EXCEPT !.mig = TRUE, !.own = TRUE],
         leaf |-> IF old THEN l ELSE met]

\* It says what kind of value it is.
CopyRecord(s, a) == [kind |-> "copy", sh |-> s, ts |-> a.v.ts, on |-> a.on, shows |-> a.v.shows,
                     dead |-> a.v.dead, mig |-> a.v.mig, joined |-> a.v.known]

---------------------------------------------------------------------------
\* What a leaf of shard s makes of a record it reads, from its log or again.
WasDeletedSince(s, l, c) ==
    IF c.sh # s THEN Live(l.row) /\ l.row.ts > c.ts
    ELSE l.below # 0 /\ (c.ts < l.below \/ (c.kind = "copy" /\ c.ts = l.below)) /\ c.on < l.below
\* The delete a record names removes what is older. The row it drops keeps its own stamp if the
\* record is not above that delete, or the record would lose to the tombstone.
DropBelow(l, c) ==
    IF c.on = 0 THEN l
    ELSE LET k == [NoteBelow(l, c.on) EXCEPT !.recent = Max(@, c.on)]
         IN  IF Live(l.row) /\ (l.row.ts < c.on \/ (l.row.ts = c.on /\ l.below # c.on))
             THEN [k EXCEPT !.row = Tomb(IF c.ts > c.on THEN c.on ELSE l.row.ts, l.row.mig)] ELSE k
Rise(r, c, shows) == IF Live(r) /\ r.ts >= c.ts /\ shows # r.shows THEN r.ts + 1 ELSE c.ts

\* A record of the leaf's own shard ends what it knew only from others: a delete among that goes.
OwnRecord(s, l, c) == IF c.sh = s /\ ~l.row.own /\ l.row.dead THEN [l EXCEPT !.row = None] ELSE l
Whose(s, l, c) == c.sh = s \/ (l.row.ts # 0 /\ l.row.own)
\* The leaf stores v for record c. The row is then its own, also if v is no newer.
Store(s, l, c, r, v) == [Put(r, v) EXCEPT !.own = Whose(s, l, c)]

ReadIncrease(s, was, c) ==
    LET l == OwnRecord(s, was, c) IN
    IF WasDeletedSince(s, l, c) THEN [l EXCEPT !.row.own = Whose(s, l, c)]
    ELSE IF c.ts < l.recent THEN [l EXCEPT !.row = Put(@, Tomb(l.recent, FALSE))]
    ELSE LET k == DropBelow(l, c)
             m == IF Live(k.row) THEN k ELSE Meet(k, c.ts)
             shows == k.row.shows \cup c.shows
         IN  [m EXCEPT !.row = Store(s, l, c, @, [ts |-> Rise(k.row, c, shows), dead |-> FALSE,
                                                  shows |-> shows, mig |-> FALSE, known |-> TRUE, own |-> TRUE])]
ReadCopy(s, was, c) ==
    LET l == OwnRecord(s, was, c) IN
    IF c.dead THEN [l EXCEPT !.row = Store(s, l, c, @, Tomb(c.ts, c.mig))]
    ELSE IF Live(l.row) /\ WasDeletedSince(s, l, c) THEN l
    ELSE LET k == DropBelow(l, c)
             shows == k.row.shows \cup c.shows
         IN  [k EXCEPT !.row = Store(s, l, c, @, [ts |-> Rise(k.row, c, shows), dead |-> FALSE, shows |-> shows,
                                                  mig |-> c.mig, known |-> c.joined \/ k.row.known, own |-> TRUE])]
\* A range delete of another shard leaves a copied row marked as copied. It removes only what the
\* leaf knows from other shards alone: a copy of what this shard was sent has said what was deleted.
Reaches(s, l, c) == c.sh = s \/ ~l.row.own
ReadRange(s, l, c) ==
    [l EXCEPT !.row = IF l.row.ts # 0 /\ Reaches(s, l, c)
                      THEN Store(s, l, c, @, Tomb(c.ts, c.sh # s /\ l.row.mig)) ELSE @,
              !.recent = IF c.sh = s THEN Max(@, c.ts) ELSE @]
\* A deleted row was cleaned up. What is older goes, unless another shard says so of a row of this one.
ReadRemoved(s, l, c) ==
    LET k == IF c.sh = s THEN [l EXCEPT !.removed = Max(@, c.ts)] ELSE l
        older == k.row.ts # 0 /\ (IF k.row.dead THEN k.row.ts <= c.ts ELSE k.row.ts < c.ts)
    IN  IF older /\ (c.sh = s \/ ~k.row.own) THEN [k EXCEPT !.row = None, !.below = 0, !.recent = 0] ELSE k

\* A leaf that opens keeps what its shard has logged of a key that the map gives to another shard only if
\* its shard is in no map yet, or if a merge into it has noted itself, which it does before the freeze.
KeepsItsOwn(s) == s \notin InMap \/ (s = Target /\ phase = "frozen")
Applies(s, c) == c.kind = "range" \/ s = owner \/ (c.sh = s /\ KeepsItsOwn(s))
RECURSIVE ReadFrom(_, _, _, _, _)
\* ranges: "with" the other records, "without" them, or "only" them.
ReadFrom(s, l, i, ranges, w) ==
    IF i > Len(w) THEN l
    ELSE LET c == w[i]
             k == IF ~Applies(s, c) \/ (c.kind = "range" /\ ranges = "without")
                     \/ (c.kind # "range" /\ ranges = "only") THEN l
                  ELSE CASE c.kind = "increase" -> ReadIncrease(s, l, c)
                         [] c.kind = "range" -> ReadRange(s, l, c)
                         [] c.kind = "removed" -> ReadRemoved(s, l, c)
                         [] OTHER -> ReadCopy(s, l, c)
         IN  ReadFrom(s, k, i + 1, ranges, w)
\* A leaf reads the log from record i on. Range deletes come last, or in place if the key's own
\* partition of the log holds them.
Read(s, l, i) ==
    IF inPlace THEN ReadFrom(s, l, i, "with", wal)
    ELSE ReadFrom(s, ReadFrom(s, l, i, "without", wal), i, "only", wal)
\* It opens from a snapshot of what it holds now that claims the records before i. It remembers no delete.
Stored(l) == [l EXCEPT !.recent = 0, !.removed = 0, !.below = IF Live(l.row) THEN @ ELSE 0]
OpenedFrom(s, i) == Read(s, Stored(leaf[s]), i)
\* With nothing stored it reads the whole log. A leaf that a division bore can also start later, up to
\* the record with which it got the row: where the old leaf had read to.
Unread(s) == [NewLeaf EXCEPT !.born = leaf[s].born]
OpenedFromLog(s) == Read(s, Unread(s), 1)
OpenedFromBirth(s) == Read(s, Unread(s), leaf[s].born)

---------------------------------------------------------------------------
\* The properties.
Answered == {i \in Calls : call[i].phase = "done"}
Increases == {i \in Answered : call[i].kind = "increase"}
Removers == {i \in Calls : call[i].kind \in {"delete", "range"}}
\* An increase that a delete came after does not count. A range delete on its way may have removed
\* what a later delete then did not find, and has still to get to the copy of it.
OnItsWay == \E d \in Removers : call[d].phase = "walking"
NothingDeleted(shows) == OnItsWay \/ \A i \in shows, d \in Removers \cap Answered : <<i, d>> \notin ended
Shown == leaf[owner].row.shows
\* One that no delete can have come after counts, unless it has still to be copied. What
\* the new shard shows has been, and shows after an opening as well.
ToCopy(i) == phase = "moved" /\ ~final /\ i \in leaf[Source].row.shows /\ i \notin Shown
NothingLost(shows) ==
    \A i \in Increases \ shows : ~ToCopy(i) =>
        /\ \E d \in Removers : <<d, i>> \notin ended
        /\ (\A j \in shows : <<j, i>> \notin ended) \/ OnItsWay

DeletedStaysDeleted == NothingDeleted(Shown)
IncreasesCount == NothingLost(Shown)
Openings == {OpenedFrom(owner, i).row.shows : i \in 1..(Len(wal) + 1)}
            \cup (IF kept.sh = owner THEN {Read(owner, kept.l, i).row.shows : i \in 1..kept.from} ELSE {})
            \cup {Read(owner, Unread(owner), i).row.shows : i \in 1..leaf[owner].born}
FromTheLog == OpenedFromLog(owner).row.shows
OpeningBringsNothingBack == \A shows \in Openings : NothingDeleted(shows)
OpeningLosesNothing == \A shows \in Openings : NothingLost(shows)
LogBringsNothingBack == NothingDeleted(FromTheLog)
LogLosesNothing == NothingLost(FromTheLog)
\* A copy, a division and an opening all keep what kind of value a row is.
KindIsKnown == \A s \in Shards : Live(leaf[s].row) => leaf[s].row.known
\* What a leaf writes next is newer than its row.
ClockIsNotBehind == \A s \in Shards : leaf[s].row.ts <= last[s]

TypeOK ==
    /\ n \in 0..MaxCalls
    /\ \A i \in Calls : call[i].kind \in {"none", "increase", "delete", "range"}
                        /\ call[i].phase \in {"new", "stamped", "logged", "landed", "passing", "walking", "done"}
    /\ \A s \in Shards : leaf[s].row.shows \subseteq 1..n /\ leaf[s].row.ts \in Nat
                         /\ (leaf[s].row.dead => leaf[s].row.shows = {}) /\ leaf[s].below \in Nat /\ last[s] \in Nat
                         /\ leaf[s].removed \in 0..last[s] /\ leaf[s].born \in 0..Len(wal)
    /\ phase \in {"none", "window", "frozen", "moved"}
    /\ moves \in 0..MaxMoves
    /\ copies \in 0..MaxCopies
    /\ owner \in Shards
    /\ inPlace \in BOOLEAN
    /\ opens \in 0..MaxOpens
    /\ removals \in 0..MaxRemovals
    /\ \A c \in Passes : carry[c].step \in {"none", "read", "logged"}
    /\ passed.step \in {"none", "logged"}

Init ==
    /\ n = 0
    /\ call = [i \in Calls |-> NoCall]
    /\ last = [s \in Shards |-> 0]
    /\ leaf = [s \in Shards |-> NewLeaf]
    /\ wal = <<>>
    /\ merge \in (IF OnlyMerges THEN {TRUE} ELSE IF MaxMoves >= 2 THEN {FALSE} ELSE BOOLEAN)
    /\ phase = "none"
    /\ moves = 0
    /\ owner = 1
    /\ carry = [c \in Passes |-> NoCarry]
    /\ passed = NoCarry
    /\ copies = 0
    /\ final = FALSE
    /\ inPlace \in (IF Ranges > 0 THEN BOOLEAN ELSE {FALSE})
    /\ opens = 0
    /\ removals = 0
    /\ kept = NoSnapshot
    /\ ended = {}

move == <<merge, phase, moves, owner, carry, passed, copies, final, inPlace, opens, removals, kept>>


\* A copy c is stored. If the row has changed while the copy was being logged, they are joined once more.
\* One that is older than the base under the row by then is left out.
Landing(l, c) ==
    LET v == c.v
        base == IF Live(v) THEN Max(l.below, c.on) ELSE l.below
        late == Live(l.row) /\ Live(v) /\ ~Stands(v, c.on, base)
        again == l.row.ts # c.found /\ Live(l.row) /\ Live(v) /\ ~late /\ Stands(l.row, l.below, base)
        row == IF again THEN Joined(l.row, v) ELSE IF late THEN l.row ELSE Put(l.row, v)
    IN  [l EXCEPT !.row = row, !.below = IF Live(v) /\ ~late /\ Live(row) THEN base ELSE @]

---------------------------------------------------------------------------
\* Client calls. They go to the owner, which refuses them while the key is frozen.
Begin(c) ==
    /\ n < MaxCalls
    /\ n' = n + 1
    /\ call' = [call EXCEPT ![n + 1] = c]
    /\ ended' = ended \cup {<<i, n + 1>> : i \in Answered}

\* A range delete is on its way to shard s. Until it gets there, no increase begins or lands there
\* (#7033): the row would be newer than the delete.
Awaited(s) == \E i \in Calls : call[i].phase = "walking" /\ s \notin call[i].seen
Alone == Overlap \/ \A i \in Calls : call[i].phase \notin {"stamped", "logged", "landed", "passing"}

BeginIncrease ==
    /\ phase # "frozen"
    /\ ~Awaited(owner)
    /\ Alone
    /\ LET t == NewStamp(owner, last[owner])
           l == Meet(leaf[owner], t)
       IN  /\ Begin([NoCall EXCEPT !.kind = "increase", !.sh = owner, !.phase = "stamped", !.ts = t,
                                   !.on = l.below])
           /\ leaf' = [leaf EXCEPT ![owner] = l]
           /\ last' = Seen(last, owner, t)
    /\ UNCHANGED <<wal, move>>

StoreIncrease(i) ==
    /\ call[i].kind = "increase" /\ call[i].phase = "stamped"
    /\ call' = [call EXCEPT ![i].phase = "logged"]
    /\ wal' = Append(wal, [kind |-> "increase", sh |-> call[i].sh, ts |-> call[i].ts, on |-> call[i].on,
                           shows |-> {i}, dead |-> FALSE, mig |-> FALSE, joined |-> FALSE])
    /\ UNCHANGED <<n, last, leaf, move, ended>>

LandIncrease(i) ==
    /\ call[i].kind = "increase" /\ call[i].phase = "logged"
    /\ ~Awaited(call[i].sh)
    /\ LET c == call[i]
           l == leaf[c.sh]
           m == IF Live(l.row) THEN l ELSE Meet(l, c.ts)
           t == IF l.row.ts < c.ts THEN c.ts ELSE NewStamp(c.sh, last[c.sh])
       IN  /\ IF l.row.dead /\ l.row.ts > c.ts THEN UNCHANGED <<leaf, last>>
              ELSE IF c.ts < l.recent
                   THEN leaf' = [leaf EXCEPT ![c.sh].row = Put(@, Tomb(l.recent, FALSE))] /\ UNCHANGED last
                   ELSE /\ leaf' = [leaf EXCEPT ![c.sh] =
                                      [m EXCEPT !.row = [ts |-> t, dead |-> FALSE, shows |-> l.row.shows \cup {i},
                                                         mig |-> FALSE, known |-> TRUE, own |-> TRUE]]]
                        /\ last' = Seen(last, c.sh, t)
           /\ call' = [call EXCEPT ![i].phase = IF phase = "window" /\ c.sh = owner THEN "landed" ELSE "done"]
    /\ UNCHANGED <<n, wal, move, ended>>

\* While the key moves, the shard passes the row on to the other one before it answers.
Forward(i) ==
    /\ call[i].phase = "landed" /\ passed.step = "none"
    /\ LET r == leaf[Source].row
           base == BaseOf(leaf[Source])
           a == Arrive(leaf[Target], r, base, Sealed(Target))
           logs == r.ts # 0 /\ a.taken
       IN  /\ leaf' = [leaf EXCEPT ![Target] = IF r.ts = 0 THEN @ ELSE a.leaf]
           /\ wal' = IF logs THEN Append(wal, CopyRecord(Target, a)) ELSE wal
           /\ last' = IF logs /\ a.joins THEN Seen(last, Target, a.v.ts) ELSE last
           /\ passed' = IF logs THEN [NoCarry EXCEPT !.step = "logged", !.at = Len(wal) + 1, !.r = r, !.base = base,
                                                      !.v = a.v, !.on = a.on, !.found = leaf[Target].row.ts]
                        ELSE passed
           /\ call' = [call EXCEPT ![i].phase = IF logs THEN "passing" ELSE "done"]
    /\ UNCHANGED <<n, merge, phase, moves, owner, carry, copies, final, inPlace, opens, removals, kept, ended>>

\* The leaf's clock is moved past what it stores.
LandForward(i) ==
    /\ call[i].phase = "passing"
    /\ LET l == Landing(leaf[Target], passed)
       IN  /\ leaf' = [leaf EXCEPT ![Target] = l]
           /\ last' = Seen(last, Target, Max(l.row.ts, passed.v.ts))
    /\ passed' = NoCarry
    /\ call' = [call EXCEPT ![i].phase = "done"]
    /\ UNCHANGED <<n, wal, merge, phase, moves, owner, carry, copies, final, inPlace, opens, removals, kept, ended>>

\* A delete of the key goes to the owner. During a merge it also reaches the copy on the other shard
\* before it returns, during a split it does not. The leaf remembers it only for a row it knows as a
\* counter.
DeletedRow(t, s, mig) == [kind |-> "copy", sh |-> s, ts |-> t, on |-> 0, shows |-> {}, dead |-> TRUE,
                          mig |-> mig, joined |-> FALSE]
Mirrors == Target \in InMap /\ phase = "window"
Delete ==
    /\ phase # "frozen"
    /\ Alone
    /\ LET t == NewStamp(owner, last[owner])
           found == Live(leaf[owner].row)
           a == Arrive(leaf[Target], Tomb(t, FALSE), 0, Sealed(Target))
       IN  /\ Begin([NoCall EXCEPT !.kind = "delete", !.sh = owner, !.phase = "done", !.ts = t])
           /\ IF ~found THEN UNCHANGED <<leaf, wal, last>>
              ELSE /\ last' = IF Mirrors THEN Seen(Seen(last, owner, t), Target, t) ELSE Seen(last, owner, t)
                   /\ leaf' = [leaf EXCEPT ![owner] = [@ EXCEPT !.row = Tomb(t, FALSE), !.recent = IF leaf[owner].row.known THEN Max(@, t) ELSE @],
                                           ![Other(owner)] = IF Mirrors /\ a.taken
                                               THEN [a.leaf EXCEPT !.row = Put(@, a.v)] ELSE @]
                   /\ wal' = Append(wal, DeletedRow(t, owner, FALSE))
                               \o (IF Mirrors /\ a.taken THEN <<DeletedRow(t, Target, TRUE)>> ELSE <<>>)
    /\ UNCHANGED move

\* A range delete visits every shard in the map, under one stamp. If the key moves meanwhile, it
\* visits the new owner as well.
BeginRange ==
    /\ Cardinality({i \in Calls : call[i].kind = "range"}) < Ranges
    /\ Alone
    /\ Begin([NoCall EXCEPT !.kind = "range", !.phase = "walking", !.left = InMap,
                              !.ts = NewStamp(0, Max(last[1], last[2]))])
    /\ UNCHANGED <<last, leaf, wal, move>>

\* A leaf that finds nothing at all to delete logs nothing and does not remember the delete. Nor does
\* it move its clock, so what is written there later can have an older stamp, and be lost with the next
\* opening once it has moved. That is a known issue (#7057), and the model leaves it out.
ClockAfterNothing(s, t) == Seen(last, s, t)
Visit(i, s, silent) ==
    /\ Alone
    /\ call[i].kind = "range" /\ call[i].phase = "walking" /\ s \in call[i].left
    /\ silent => ~Live(leaf[s].row)
    /\ LET t == call[i].ts
           l == leaf[s]
       IN  /\ IF silent THEN last' = ClockAfterNothing(s, t) /\ UNCHANGED <<leaf, wal>>
              ELSE /\ leaf' = [leaf EXCEPT ![s] = [l EXCEPT !.row = IF Live(@) /\ @.ts <= t THEN Tomb(t, FALSE) ELSE @,
                                                            !.recent = Max(@, t)]]
                   /\ wal' = Append(wal, [kind |-> "range", sh |-> s, ts |-> t, on |-> 0, shows |-> {},
                                          dead |-> TRUE, mig |-> FALSE, joined |-> FALSE])
                   /\ last' = Seen(last, s, t)
           /\ call' = [call EXCEPT ![i].left = @ \ {s},
                                   ![i].seen = IF phase = "frozen" /\ s = owner THEN @ ELSE @ \cup {s}]
    /\ UNCHANGED <<n, move, ended>>

EndRange(i) ==
    /\ call[i].kind = "range" /\ call[i].phase = "walking" /\ call[i].left = {}
    /\ phase # "frozen"
    /\ call' = [call EXCEPT ![i] = IF owner \in @.seen THEN [@ EXCEPT !.phase = "done"]
                                   ELSE [@ EXCEPT !.left = {owner}]]
    /\ UNCHANGED <<n, last, leaf, wal, move, ended>>

---------------------------------------------------------------------------
\* The move. Copy passes run at any time. One has to be read after the key was frozen and land before
\* the map changes, and one more after that.
BeginMove ==
    /\ Alone
    /\ phase = "none" /\ moves < MaxMoves
    /\ phase' = "window"
    /\ moves' = moves + 1
    /\ final' = FALSE
    /\ UNCHANGED <<n, call, last, leaf, wal, merge, owner, carry, copies, side>>

\* The freeze waits for the increases that are under way on the shard.
InFlightOn(s) == \E i \in Calls : call[i].kind = "increase" /\ call[i].sh = s
                                 /\ call[i].phase \in {"stamped", "logged", "landed", "passing"}
Freeze ==
    /\ phase = "window" /\ carry[1].step = "none" /\ ~InFlightOn(owner)
    /\ phase' = "frozen"
    /\ final' = FALSE
    /\ UNCHANGED <<n, call, last, leaf, wal, merge, moves, owner, carry, copies, side>>

\* A merge has both shards in the map, so a range delete can have deleted the copy, and the new shard
\* then refuses every later one. Before the map changes, the merge gives it back what was added on the
\* old shard since (#6976).
Merges == Target \in InMap
\* It is a copy to the leaf, and names the delete it is put on (#7080).
Repaired == LET l == leaf[Target]
                r == leaf[Source].row
                met == IF Live(r) THEN NoteBelow(Meet(l, r.ts), BaseOf(leaf[Source])) ELSE l
            IN  [needed |-> Merges /\ l.row.dead /\ ~l.row.mig /\ r.ts > l.row.ts,
                 on |-> IF Live(r) THEN met.below ELSE 0,
                 leaf |-> [met EXCEPT !.row = [r EXCEPT !.mig = TRUE, !.own = TRUE]]]
ChangeMap ==
    /\ phase = "frozen" /\ final /\ carry[1].step = "none"
    /\ IF Repaired.needed
       THEN /\ leaf' = [leaf EXCEPT ![Target] = Repaired.leaf]
            /\ wal' = Append(wal, [kind |-> "copy", sh |-> Target, ts |-> Repaired.leaf.row.ts, on |-> Repaired.on,
                                   shows |-> Repaired.leaf.row.shows, dead |-> Repaired.leaf.row.dead,
                                   mig |-> TRUE, joined |-> Repaired.leaf.row.known])
       ELSE UNCHANGED <<leaf, wal>>
    /\ last' = IF Repaired.needed THEN Seen(last, Target, Repaired.leaf.row.ts) ELSE last
    /\ phase' = "moved"
    /\ owner' = Other(owner)
    /\ final' = FALSE
    /\ call' = [i \in Calls |-> IF call[i].phase = "walking" THEN [call[i] EXCEPT !.seen = {}] ELSE call[i]]
    /\ UNCHANGED <<n, merge, moves, carry, copies, side>>

EndMove ==
    /\ phase = "moved" /\ final /\ carry[1].step = "none"
    /\ phase' = "none"
    /\ UNCHANGED <<n, call, last, leaf, wal, merge, moves, owner, carry, copies, final, side>>

\* If the old shard has nothing of the key any more, a merge deletes what the other one still holds sealed. How
\* it tells that is FoldComparison's subject.
DeletesSealed == leaf[Source].row.ts = 0 /\ Live(leaf[Target].row) /\ Sealed(Target)
ReadRow ==
    /\ Alone
    /\ phase # "none" /\ carry[1].step = "none" /\ copies < MaxCopies
    /\ copies' = copies + 1
    /\ IF leaf[Source].row.ts = 0
       THEN final' = TRUE /\ UNCHANGED carry
       ELSE carry' = [carry EXCEPT ![1] = [NoCarry EXCEPT !.step = "read", !.to = Target, !.r = leaf[Source].row,
                                                          !.base = BaseOf(leaf[Source])]]
            /\ UNCHANGED final
    /\ IF DeletesSealed
       THEN LET t == NewStamp(Target, Max(last[1], last[2]))
            IN  /\ leaf' = [leaf EXCEPT ![Target].row = Tomb(t, TRUE)]
                /\ wal' = Append(wal, DeletedRow(t, Target, TRUE))
                /\ last' = Seen(last, Target, t)
       ELSE UNCHANGED <<leaf, wal, last>>
    /\ UNCHANGED <<n, call, merge, phase, moves, owner, side>>

LogCopy(c) ==
    /\ Alone
    /\ carry[c].step = "read"
    /\ LET k == carry[c]
           a == Arrive(leaf[k.to], k.r, k.base, Sealed(k.to))
       IN  /\ leaf' = [leaf EXCEPT ![k.to] = a.leaf]
           /\ IF ~a.taken
              THEN /\ carry' = [carry EXCEPT ![c] = NoCarry]
                   /\ final' = (final \/ c = 1)
                   /\ UNCHANGED <<wal, last>>
              ELSE /\ carry' = [carry EXCEPT ![c].step = "logged", ![c].at = Len(wal) + 1, ![c].v = a.v,
                                                 ![c].on = a.on, ![c].found = leaf[k.to].row.ts]
                   /\ last' = IF a.joins THEN Seen(last, k.to, a.v.ts) ELSE last
                   /\ wal' = Append(wal, CopyRecord(k.to, a))
                   /\ UNCHANGED final
    /\ UNCHANGED <<n, call, merge, phase, moves, owner, copies, side>>

\* A pass waits too long for the answer and starts again. Its copy goes on all the same, at any time.
GiveUp ==
    /\ carry[1].step \in (IF GivenUp = 0 THEN {} ELSE IF GivenUp = 1 THEN {"logged"} ELSE {"read", "logged"})
    /\ carry[2].step = "none"
    /\ carry' = [carry EXCEPT ![1] = NoCarry, ![2] = carry[1]]
    /\ UNCHANGED <<n, call, last, leaf, wal, merge, phase, moves, owner, copies, final, side>>

LandCopy(c) ==
    /\ Alone
    /\ carry[c].step = "logged"
    /\ LET k == carry[c]
           l == Landing(leaf[k.to], k)
       IN  /\ leaf' = [leaf EXCEPT ![k.to] = l]
           /\ last' = Seen(last, k.to, Max(l.row.ts, k.v.ts))
    /\ carry' = [carry EXCEPT ![c] = NoCarry]
    /\ final' = (final \/ c = 1)
    /\ UNCHANGED <<n, call, wal, merge, phase, moves, owner, copies, side>>

\* A leaf opens, from a snapshot that claims the records before i or from the whole log, and goes on.
\* A copy it was logging is made again. i is 0 for the whole log, and -1 for a new leaf's own beginning.
Open(s, i) ==
    /\ opens < MaxOpens
    /\ i = -1 => leaf[s].born # 0
    /\ opens' = opens + 1
    /\ ~InFlightOn(s) /\ (s = Target => passed.step = "none")
    /\ LET l == IF i = -1 THEN OpenedFromBirth(s) ELSE IF i = 0 THEN OpenedFromLog(s) ELSE OpenedFrom(s, i)
       IN  /\ l # leaf[s]
           /\ leaf' = [leaf EXCEPT ![s] = l]
           /\ last' = Seen(last, s, l.row.ts)
    /\ carry' = [c \in Passes |-> IF carry[c].to = s THEN NoCarry ELSE carry[c]]
    /\ UNCHANGED <<n, call, wal, merge, phase, moves, owner, copies, final, inPlace, removals, kept, passed, ended>>

\* A snapshot is stored. It claims the log up to the first record of this shard that has not landed.
Unsettled(s) == {k \in 1..Len(wal) : /\ wal[k].sh = s /\ wal[k].kind = "increase"
                                     /\ \E i \in wal[k].shows : call[i].phase = "logged"}
                \cup {carry[c].at : c \in {x \in Passes : carry[x].step = "logged" /\ carry[x].to = s}}
                \cup (IF passed.step = "logged" /\ s = Target THEN {passed.at} ELSE {})
StoreSnapshot(s) ==
    /\ MaxSnapshots > 0 /\ kept.sh = 0 /\ leaf[s].row.ts # 0
    /\ OnlyMerges => s = 2 /\ leaf[s].row.dead
    /\ kept' = [sh |-> s, l |-> Stored(leaf[s]),
                from |-> CHOOSE k \in 1..(Len(wal) + 1) : /\ \A x \in Unsettled(s) : k <= x
                                                          /\ k = Len(wal) + 1 \/ k \in Unsettled(s)]
    /\ UNCHANGED <<n, call, last, leaf, wal, merge, phase, moves, owner, carry, passed, copies, final>>
    /\ UNCHANGED <<inPlace, opens, removals, ended>>

\* The leaf divides, and the key goes to the new leaf. The old one waits for what is under way on it. It
\* says what kind of value the row is, and its base (#7088). The new leaf logs the row.
Divide(s) ==
    /\ s \in Dividing /\ \A x \in Shards : leaf[x].born = 0
    /\ Alone /\ ~InFlightOn(s)
    /\ leaf[s].row.ts # 0
    /\ \A c \in Passes : carry[c].step = "logged" => carry[c].to # s
    /\ passed.step = "logged" => s # Target
    /\ LET l == leaf[s]
           on == BaseOf(l)
       IN  /\ leaf' = [leaf EXCEPT ![s] = [NewLeaf EXCEPT !.row = [l.row EXCEPT !.mig = TRUE, !.own = TRUE],
                                                         !.below = on, !.born = Len(wal) + 1]]
           /\ wal' = Append(wal, [kind |-> "copy", sh |-> s, ts |-> l.row.ts, on |-> on, shows |-> l.row.shows,
                                  dead |-> l.row.dead, mig |-> TRUE, joined |-> l.row.known])
    /\ kept' = IF kept.sh = s THEN NoSnapshot ELSE kept
    /\ UNCHANGED <<n, call, last, merge, phase, moves, owner, carry, passed, copies, final, inPlace, opens, removals, ended>>

\* A deleted row is cleaned up, a day after its delete by default. By then no copy from before is under way, and
\* every clock is past it.
Remove(s) ==
    /\ removals < MaxRemovals
    /\ phase = "none" /\ carry[2].step = "none" /\ Alone /\ ~OnItsWay
    /\ leaf[s].row.dead
    /\ LET t == leaf[s].row.ts
       IN  /\ leaf' = [leaf EXCEPT ![s] = [@ EXCEPT !.row = None, !.below = 0, !.recent = 0, !.removed = Max(@, t)]]
           /\ wal' = Append(wal, [kind |-> "removed", sh |-> s, ts |-> t, on |-> 0, shows |-> {}, dead |-> TRUE,
                                  mig |-> FALSE, joined |-> FALSE])
           /\ last' = [x \in Shards |-> Max(last[x], t)]
    /\ removals' = removals + 1
    /\ UNCHANGED <<n, call, merge, phase, moves, owner, carry, passed, copies, final, inPlace, opens, kept, ended>>

Stutter == UNCHANGED vars

Next ==
    \/ BeginIncrease
    \/ \E i \in Calls : StoreIncrease(i)
    \/ \E i \in Calls : LandIncrease(i)
    \/ \E i \in Calls : Forward(i)
    \/ \E i \in Calls : LandForward(i)
    \/ Delete
    \/ BeginRange
    \/ \E i \in Calls, s \in Shards, silent \in BOOLEAN : Visit(i, s, silent)
    \/ \E i \in Calls : EndRange(i)
    \/ BeginMove
    \/ Freeze
    \/ ChangeMap
    \/ EndMove
    \/ ReadRow
    \/ \E c \in Passes : LogCopy(c)
    \/ GiveUp
    \/ \E c \in Passes : LandCopy(c)
    \/ \E s \in Shards, i \in (IF Divides = 0 THEN 0 ELSE -1)..(Len(wal) + 1) : Open(s, i)
    \/ \E s \in Shards : StoreSnapshot(s)
    \/ \E s \in Shards : Divide(s)
    \/ \E s \in Shards : Remove(s)
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
