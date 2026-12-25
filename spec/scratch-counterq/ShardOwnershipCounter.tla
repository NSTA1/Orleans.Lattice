---- MODULE ShardOwnershipCounter ----
EXTENDS Integers, Naturals, FiniteSets, Sequences

\* A counter that a shard split or merge moves, while it is increased and deleted (#7036, #7038,
\* #7049, #7050).
\*
\* A copy of a counter does not say what had been deleted before it was made. A leaf that gets one
\* replaces its row or, once it knows the key as a counter, joins the two. A join keeps what either
\* side holds, a deleted amount included. A leaf also reads records again that its rows are ahead
\* of, those of the other shard among them. This module checks the rules that tell a deleted amount
\* from one that counts:
\*   Below.     A leaf keeps the newest delete under a live counter. A change or copy it reads that
\*              is older, and does not name that delete, is ignored. Each names the one it is put on.
\*   Replaced.  A copy that replaces an older one counts as a delete of what only the older held.
\*   Foreign.   A change that another shard logged loses to a newer live row.
\*
\* A copy is read on one shard, logged on the other, and lands there. One key, up to two moves: a
\* split or merge from shard 1 to shard 2, and a merge back. A row is named by the increases whose
\* amount it holds. Stamps come from one counter: the model assumes that clocks agree.
CONSTANTS
    MaxCalls,        \* increases and deletes the clients make
    MaxCopies,       \* copy passes of all moves
    MaxOpens,        \* times a leaf opens and goes on from there
    MaxSnapshots,    \* snapshots that are stored and get old
    MaxMoves,        \* 1, 2 with the way back, or 3 with the same way once more
    Ranges,          \* range deletes among them
    GivenUp,         \* a copy pass can be given up: 0 never, 1 while its copy is being logged, 2 before that as well
    Overlap,         \* TRUE: other steps run between an increase's stamp, its record and its landing
    OldCopies,       \* a copy older than the delete under the row is "joined", "skipped", or skipped
                     \* only when it "arrives" or only when it "lands" (#7050, #7038)
    SealedRows,      \* a row this shard still holds sealed is "joined" with a copy, "replaced" by
                     \* it, or replaced and "noted" as deleted (#7049)
    Lagging,         \* TRUE: clocks lag, so a new stamp can be just one step above another shard's
    OnlyMerges,      \* TRUE: the first move is a merge, and a snapshot is stored only of a row that is deleted on
                     \* the shard the key goes to
    Divides,         \* TRUE: the leaf that holds the key divides once, and the key goes to the new leaf
    Batches          \* TRUE: during a move, atomic batches can increase the counter too

Shards == {1, 2}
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
    leaf,    \* per shard: the row, the newest delete below it, the newest range delete the leaf
             \* remembers, the newest copy the row contains, as it was sent, when an
             \* opening passed over records of the key, or 0, and for a leaf that a division
             \* bore, the record with which it got the row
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
    kept,    \* a stored snapshot: its shard, what it holds, the first record it does not claim
    ended    \* ghost: pairs <<i, j>>: call i had ended before call j began

\* What only some steps change.
side == <<passed, inPlace, opens, kept, ended>>
vars == <<n, call, last, leaf, wal, merge, phase, moves, owner, carry, passed, copies, final, inPlace, opens, kept, ended>>

NoCall == [kind |-> "none", sh |-> 1, phase |-> "new", ts |-> 0, on |-> 0, left |-> {}, seen |-> {}]
NoCarry == [step |-> "none", at |-> 0, to |-> 1, r |-> None, v |-> None, found |-> 0]
Passes == {1, 2}
NewLeaf == [row |-> None, below |-> 0, recent |-> 0, newest |-> 0, over |-> 0, born |-> 0]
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
\* The newest copy a counter's row contains. It counts once the leaf knows the key as a counter: from
\* the first change of its own on, which was made on the copy in the row. A delete does not end it.
Contains(l) == IF Live(l.row) /\ ~l.row.known THEN l.row.ts ELSE l.newest
IsOld(l, sent) == Live(l.row) /\ l.row.known /\ sent # 0 /\ sent < l.newest
\* A change or copy stamped t meets the row: the delete it finds there, or a remembered one if there
\* is no row. One older than that does not stand on it: the delete may come here once more.
Meet(l, t) == IF l.row.dead THEN NoteBelow(l, l.row.ts)
              ELSE IF l.row.ts = 0 /\ l.recent # 0 /\ t > l.recent THEN NoteBelow(l, l.recent) ELSE l

---------------------------------------------------------------------------
\* A copy r arrives on a leaf l. The result: whether it is taken, what is logged and stored.
Joined(l, r, t) == [ts |-> t, dead |-> FALSE, shows |-> l.row.shows \cup r.shows,
                    mig |-> l.row.mig, known |-> TRUE, own |-> TRUE]
CanJoin(l, r) == Live(l.row) /\ Live(r) /\ l.row.known
Arrive(l, r, sealed, t) ==
    LET replaces == Live(r) /\ (l.row.mig \/ sealed) /\ Live(l.row) /\ l.row.ts < r.ts
                    /\ (~l.row.known \/ (sealed /\ SealedRows = "noted"))
        noted == IF replaces /\ sealed THEN NoteBelow(l, l.row.ts + 1) ELSE l
        silent == ~Live(r) \/ (l.row.dead /\ r.ts < l.row.ts)
        met == IF silent THEN noted ELSE Meet(noted, r.ts)
        on == IF silent THEN 0 ELSE met.below
        skipped == Live(r) /\ (\/ OldCopies \in {"skipped", "arrives"} /\ Live(l.row) /\ r.ts < l.below
                              \/ IsOld(l, r.ts))
        joins == CanJoin(l, r) /\ ~(SealedRows # "joined" /\ sealed)
        refused == ~joins /\ l.row.ts # 0 /\ ~l.row.mig /\ ~sealed
        v == IF joins THEN Joined(l, r, t) ELSE [r EXCEPT !.mig = TRUE, !.known = FALSE, !.own = TRUE]
    IN  [taken |-> ~skipped /\ ~refused, joins |-> joins, on |-> on, v |-> v,
         leaf |-> IF skipped THEN l ELSE met]

\* It names the stamp it was sent with, unless it was joined.
CopyRecord(s, a, sent) == [kind |-> "copy", sh |-> s, sent |-> IF a.joins THEN 0 ELSE sent, ts |-> a.v.ts,
                           on |-> a.on, shows |-> a.v.shows,
                  dead |-> a.v.dead, mig |-> a.v.mig, joined |-> a.joins]

---------------------------------------------------------------------------
\* What a leaf of shard s makes of a record it reads, from its log or again.
WasDeletedSince(s, l, c) ==
    IF c.sh # s THEN Live(l.row) /\ l.row.ts > c.ts
    ELSE l.below # 0 /\ c.ts < l.below /\ c.on < l.below
\* The delete a record names removes what is older. The row it drops keeps its own stamp if the
\* record is not above that delete, or the record would lose to the tombstone.
DropBelow(l, c) ==
    IF c.on = 0 THEN l
    ELSE LET k == [NoteBelow(l, c.on) EXCEPT !.recent = Max(@, c.on)]
         IN  IF Live(l.row) /\ l.row.ts < c.on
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
         IN  [m EXCEPT !.newest = Contains(k),
                       !.row = Store(s, l, c, @, [ts |-> Rise(k.row, c, shows), dead |-> FALSE,
                                                  shows |-> shows, mig |-> FALSE, known |-> TRUE, own |-> TRUE])]
\* A copy that was logged as joined says itself that the key is a counter, also if the leaf only has
\* a plain copy of it. What it held may have been deleted since, on either shard.
IsCounter(l, c) == c.joined \/ l.row.known
ReadCopy(s, was, c) ==
    LET l == OwnRecord(s, was, c) IN
    IF c.dead THEN [l EXCEPT !.row = Store(s, l, c, @, Tomb(c.ts, c.mig))]
    ELSE IF Live(l.row) /\ IsCounter(l, c) /\ WasDeletedSince(s, l, c) THEN l
    ELSE IF IsOld(l, c.sent) THEN l
    ELSE LET k == DropBelow(l, c)
             joins == Live(k.row) /\ (c.joined \/ k.row.known)
             shows == IF joins THEN k.row.shows \cup c.shows ELSE c.shows
         IN  [k EXCEPT !.newest = IF joins THEN Max(Contains(k), IF k.row.known THEN c.sent ELSE 0) ELSE @,
                       !.row = Store(s, l, c, @, [ts |-> IF joins THEN Rise(k.row, c, shows) ELSE c.ts,
                                                  dead |-> FALSE, shows |-> shows, mig |-> c.mig,
                                                  known |-> joins \/ c.joined, own |-> TRUE])]
\* A row that a division handed over, of a kind the old leaf did not know: the newer one counts.
ReadHandedOver(s, was, c) ==
    LET k == DropBelow(OwnRecord(s, was, c), c)
    IN  [k EXCEPT !.row = Store(s, was, c, @, [ts |-> c.ts, dead |-> FALSE, shows |-> c.shows, mig |-> TRUE,
                                               known |-> FALSE, own |-> TRUE])]
\* A range delete of another shard leaves a copied row marked as copied. It removes only what the
\* leaf knows from other shards alone, and a copied counter that this shard has not changed since.
Reaches(s, l, c) == c.sh = s \/ ~l.row.own \/ (l.row.mig /\ l.row.known)
ReadRange(s, l, c) ==
    [l EXCEPT !.row = IF l.row.ts # 0 /\ Reaches(s, l, c)
                      THEN Store(s, l, c, @, Tomb(c.ts, c.sh # s /\ l.row.mig)) ELSE @,
              !.recent = IF c.sh = s THEN Max(@, c.ts) ELSE @]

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
                         [] c.kind = "row" -> ReadHandedOver(s, l, c)
                         [] OTHER -> ReadCopy(s, l, c)
         IN  ReadFrom(s, k, i + 1, ranges, w)
\* A leaf reads the log from record i on. Range deletes come last, or in place if the key's own
\* partition of the log holds them.
Read(s, l, i) ==
    IF inPlace THEN ReadFrom(s, l, i, "with", wal)
    ELSE ReadFrom(s, ReadFrom(s, l, i, "without", wal), i, "only", wal)
\* It opens from a snapshot of what it holds now that claims the records before i. It remembers no
\* range delete, and does not keep the newest copy of a counter that is deleted.
Without(l) == [l EXCEPT !.newest = IF Live(l.row) /\ l.row.known THEN @ ELSE 0]
Stored(l) == [Without(l) EXCEPT !.recent = 0,
                       !.below = IF Live(l.row) THEN @ ELSE 0]
OpenedFrom(s, i) == Read(s, Stored(leaf[s]), i)
\* With nothing stored it reads the whole log. A leaf that a division bore can also start later, up to
\* the record with which it got the row: where the old leaf had read to.
Unread(s) == [NewLeaf EXCEPT !.born = leaf[s].born]
OpenedFromLog(s) == Read(s, Unread(s), 1)
OpenedFromBirth(s) == Read(s, Unread(s), leaf[s].born)
\* An opening passes over the leaf's own old records while the key is another shard's. It may read
\* them again after the key has come back (#7079). It takes a stamp then: what it logged before is
\* older, and what it logs from then on is newer.
StampOfPassing(s) == NewStamp(s, last[s])
PassesOver(s) == s # owner /\ ~KeepsItsOwn(s)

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

TypeOK ==
    /\ n \in 0..MaxCalls
    /\ \A i \in Calls : call[i].kind \in {"none", "increase", "delete", "range"}
                        /\ call[i].phase \in {"new", "stamped", "logged", "landed", "passing", "walking", "done"}
    /\ \A s \in Shards : leaf[s].row.shows \subseteq 1..n /\ leaf[s].row.ts \in Nat
                         /\ (leaf[s].row.dead => leaf[s].row.shows = {}) /\ leaf[s].below \in Nat /\ last[s] \in Nat
                         /\ leaf[s].over \in 0..last[s] /\ leaf[s].born \in 0..Len(wal)
    /\ phase \in {"none", "window", "frozen", "moved"}
    /\ moves \in 0..MaxMoves
    /\ copies \in 0..MaxCopies
    /\ owner \in Shards
    /\ inPlace \in BOOLEAN
    /\ opens \in 0..MaxOpens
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
    /\ kept = NoSnapshot
    /\ ended = {}

move == <<merge, phase, moves, owner, carry, passed, copies, final, inPlace, opens, kept>>

\* The first copy of a key that an opening had passed over counts as a delete of what is older: it holds
\* what of that still counts. The leaf notes that as the copy arrives. An increase that is being logged
\* then can be older than the copy, and is newer than the passing. So if the leaf is busy with a change,
\* of this key or another, it goes by the older of the two.
FirstAfterPassing(l, v) == l.over # 0 /\ l.row.ts = 0 /\ Live(v)
BusyWithIt(s) == \E i \in Calls : call[i].kind = "increase" /\ call[i].sh = s /\ call[i].phase \in {"stamped", "logged"}
AfterPassing(was, r, l, busy) ==
    IF FirstAfterPassing(was, r) THEN NoteBelow(l, IF busy /\ was.over < r.ts THEN was.over ELSE r.ts) ELSE l

\* A copy c is stored. If the row has changed while the copy was being logged, they are joined once more,
\* unless the row contains a newer copy, or stands on a newer delete.
Landing(l, c, s) ==
    LET v == c.v
        first == ~v.known
        late == \/ OldCopies \in {"skipped", "lands"} /\ Live(l.row) /\ v.ts < l.below
                \/ first /\ Live(v) /\ IsOld(l, c.r.ts)
        again == l.row.ts # c.found /\ CanJoin(l, v) /\ ~late
        joined == again \/ (Live(v) /\ v.known)
    IN  [again |-> again,
         leaf |-> [l EXCEPT !.newest = IF joined THEN Max(Contains(l), c.r.ts) ELSE @,
                            !.row = IF again THEN Joined(l, v, NewStamp(s, Max(last[s], v.ts))) ELSE Put(@, v)]]

---------------------------------------------------------------------------
\* Client calls. They go to the owner, which refuses them while the key is frozen.
Begin(c) ==
    /\ n < MaxCalls
    /\ n' = n + 1
    /\ call' = [call EXCEPT ![n + 1] = c]
    /\ ended' = ended \cup {<<i, n + 1>> : i \in Answered}

\* A range delete is on its way to shard s. Until it gets there, no increase begins or lands there
\* (#7033) and no copy is joined there (#7053): the row would be newer than the delete.
Awaited(s) == \E i \in Calls : call[i].phase = "walking" /\ s \notin call[i].seen
JoinsNow(s, joins) == joins => ~Awaited(s)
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
    /\ wal' = Append(wal, [kind |-> "increase", sh |-> call[i].sh, sent |-> 0, ts |-> call[i].ts, on |-> call[i].on,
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
                                      [m EXCEPT !.newest = Contains(l),
                                                !.row = [ts |-> t, dead |-> FALSE, shows |-> l.row.shows \cup {i},
                                                         mig |-> FALSE, known |-> TRUE, own |-> TRUE]]]
                        /\ last' = Seen(last, c.sh, t)
           /\ call' = [call EXCEPT ![i].phase = IF phase = "window" /\ c.sh = owner THEN "landed" ELSE "done"]
    /\ UNCHANGED <<n, wal, move, ended>>

\* An atomic batch that commits during a move ends on both shards, and each adds the amount to the row
\* it holds. So the new shard can know the row as a counter before the map changes. What follows on
\* either shard is newer than both.
Added(l, i, t) == [(IF Live(l.row) THEN l ELSE Meet(l, t)) EXCEPT
                      !.newest = Contains(l),
                      !.row = [ts |-> t, dead |-> FALSE, shows |-> {i} \cup l.row.shows, mig |-> FALSE, known |-> TRUE, own |-> TRUE]]
AddedRecord(l, s, i) == [kind |-> "increase", sh |-> s, sent |-> 0, ts |-> l.row.ts, on |-> l.below, shows |-> {i},
                         dead |-> FALSE, mig |-> FALSE, joined |-> FALSE]
BatchAdds ==
    /\ Batches /\ Alone /\ phase = "window"
    /\ ~Awaited(Source) /\ ~Awaited(Target)
    /\ LET t == NewStamp(Source, last[Source])
           here == Added(leaf[Source], n + 1, t)
           there == Added(leaf[Target], n + 1, NewStamp(Target, Max(last[Target], Max(t, leaf[Target].row.ts))))
       IN  /\ Begin([NoCall EXCEPT !.kind = "increase", !.sh = Source, !.phase = "done", !.ts = t])
           /\ leaf' = [leaf EXCEPT ![Source] = here, ![Target] = there]
           /\ wal' = wal \o <<AddedRecord(here, Source, n + 1), AddedRecord(there, Target, n + 1)>>
           /\ last' = [x \in Shards |-> Max(last[x], there.row.ts)]
    /\ UNCHANGED move

\* While the key moves, the shard passes the row on to the other one before it answers.
Forward(i) ==
    /\ call[i].phase = "landed" /\ passed.step = "none"
    /\ LET r == leaf[Source].row
           t == NewStamp(Target, Max(last[Target], r.ts))
           a == Arrive(leaf[Target], r, Sealed(Target), t)
           logs == r.ts # 0 /\ a.taken
       IN  /\ JoinsNow(Target, logs /\ a.joins)
           /\ \E busy \in {BusyWithIt(Target), TRUE} :
                  leaf' = [leaf EXCEPT ![Target] = IF r.ts = 0 THEN @ ELSE AfterPassing(@, r, a.leaf, busy)]
           /\ wal' = IF logs THEN Append(wal, CopyRecord(Target, a, r.ts)) ELSE wal
           /\ last' = IF logs /\ a.joins THEN Seen(last, Target, t) ELSE last
           /\ passed' = IF logs THEN [NoCarry EXCEPT !.step = "logged", !.at = Len(wal) + 1, !.r = r, !.v = a.v,
                                                      !.found = leaf[Target].row.ts]
                        ELSE passed
           /\ call' = [call EXCEPT ![i].phase = IF logs THEN "passing" ELSE "done"]
    /\ UNCHANGED <<n, merge, phase, moves, owner, carry, copies, final, inPlace, opens, kept, ended>>

LandForward(i) ==
    /\ call[i].phase = "passing"
    /\ LET d == Landing(leaf[Target], passed, Target)
       IN  /\ JoinsNow(Target, d.again)
           /\ leaf' = [leaf EXCEPT ![Target] = d.leaf]
           /\ last' = Seen(last, Target, Max(d.leaf.row.ts, passed.v.ts))
    /\ passed' = NoCarry
    /\ call' = [call EXCEPT ![i].phase = "done"]
    /\ UNCHANGED <<n, wal, merge, phase, moves, owner, carry, copies, final, inPlace, opens, kept, ended>>

\* A delete of the key goes to the owner. During a merge it also reaches the copy on the other shard
\* before it returns, during a split it does not. The leaf remembers it only for a row it knows as a
\* counter.
DeletedRow(t, s, mig) == [kind |-> "copy", sh |-> s, sent |-> 0, ts |-> t, on |-> 0, shows |-> {}, dead |-> TRUE,
                          mig |-> mig, joined |-> FALSE]
Mirrors == Target \in InMap /\ phase = "window"
Delete ==
    /\ phase # "frozen"
    /\ Alone
    /\ LET t == NewStamp(owner, last[owner])
           found == Live(leaf[owner].row)
           a == Arrive(leaf[Target], Tomb(t, FALSE), Sealed(Target), t)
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
              ELSE /\ leaf' = [leaf EXCEPT ![s] = [l EXCEPT !.row = IF Live(@) /\ @.ts < t THEN Tomb(t, FALSE) ELSE @,
                                                            !.recent = Max(@, t)]]
                   /\ wal' = Append(wal, [kind |-> "range", sh |-> s, sent |-> 0, ts |-> t, on |-> 0, shows |-> {},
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
                met == IF Live(r) THEN Meet(l, r.ts) ELSE l
            IN  [needed |-> Merges /\ l.row.dead /\ ~l.row.mig /\ r.ts > l.row.ts,
                 on |-> IF Live(r) THEN met.below ELSE 0,
                 leaf |-> [met EXCEPT !.row = [r EXCEPT !.mig = TRUE, !.known = FALSE, !.own = TRUE]]]
ChangeMap ==
    /\ phase = "frozen" /\ final /\ carry[1].step = "none"
    /\ IF Repaired.needed
       THEN /\ leaf' = [leaf EXCEPT ![Target] = Repaired.leaf]
            /\ wal' = Append(wal, [kind |-> "copy", sh |-> Target, sent |-> Repaired.leaf.row.ts,
                                   ts |-> Repaired.leaf.row.ts, on |-> Repaired.on,
                                   shows |-> Repaired.leaf.row.shows, dead |-> Repaired.leaf.row.dead,
                                   mig |-> TRUE, joined |-> FALSE])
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

ReadRow ==
    /\ Alone
    /\ phase # "none" /\ carry[1].step = "none" /\ copies < MaxCopies
    /\ copies' = copies + 1
    /\ IF leaf[Source].row.ts = 0
       THEN final' = TRUE /\ UNCHANGED carry
       ELSE carry' = [carry EXCEPT ![1] = [NoCarry EXCEPT !.step = "read", !.to = Target, !.r = leaf[Source].row]]
            /\ UNCHANGED final
    /\ UNCHANGED <<n, call, last, leaf, wal, merge, phase, moves, owner, side>>

LogCopy(c) ==
    /\ Alone
    /\ carry[c].step = "read"
    /\ LET k == carry[c]
           t == NewStamp(k.to, Max(last[k.to], k.r.ts))
           a == Arrive(leaf[k.to], k.r, Sealed(k.to), t)
       IN  /\ JoinsNow(k.to, a.taken /\ a.joins)
           /\ \E busy \in {BusyWithIt(k.to), TRUE} : leaf' = [leaf EXCEPT ![k.to] = AfterPassing(@, k.r, a.leaf, busy)]
           /\ IF ~a.taken
              THEN /\ carry' = [carry EXCEPT ![c] = NoCarry]
                   /\ final' = (final \/ c = 1)
                   /\ UNCHANGED <<wal, last>>
              ELSE /\ carry' = [carry EXCEPT ![c].step = "logged", ![c].at = Len(wal) + 1, ![c].v = a.v,
                                                 ![c].found = leaf[k.to].row.ts]
                   /\ last' = IF a.joins THEN Seen(last, k.to, t) ELSE last
                   /\ wal' = Append(wal, CopyRecord(k.to, a, k.r.ts))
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
           d == Landing(leaf[k.to], k, k.to)
       IN  /\ JoinsNow(k.to, d.again)
           /\ leaf' = [leaf EXCEPT ![k.to] = d.leaf]
           /\ last' = Seen(last, k.to, Max(d.leaf.row.ts, k.v.ts))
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
    /\ LET o == IF i = -1 THEN OpenedFromBirth(s) ELSE IF i = 0 THEN OpenedFromLog(s) ELSE OpenedFrom(s, i)
           l == IF PassesOver(s) THEN [o EXCEPT !.over = StampOfPassing(s)] ELSE o
       IN  /\ l # leaf[s]
           /\ leaf' = [leaf EXCEPT ![s] = l]
           /\ last' = IF PassesOver(s) THEN Seen(last, s, l.over) ELSE last
    /\ carry' = [c \in Passes |-> IF carry[c].to = s THEN NoCarry ELSE carry[c]]
    /\ UNCHANGED <<n, call, wal, merge, phase, moves, owner, copies, final, inPlace, kept, passed, ended>>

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
    /\ leaf' = [leaf EXCEPT ![s] = Without(@)]
    /\ UNCHANGED <<n, call, last, wal, merge, phase, moves, owner, carry, passed, copies, final>>
    /\ UNCHANGED <<inPlace, opens, ended>>

\* The leaf divides, and the key goes to the new leaf. The old one waits for what is under way on it. It
\* says what kind of value the row is, if it knows, which delete lies under it, and which copy it contains
\* (#7088). The new leaf logs the row, and behind it, in the same append, the row once more as that copy.
CopyInside(l) == IF Live(l.row) /\ l.row.known THEN l.newest ELSE 0
KnownAs(l) == l.row.known
Divide(s) ==
    /\ Divides /\ \A x \in Shards : leaf[x].born = 0
    /\ Alone /\ ~InFlightOn(s)
    /\ leaf[s].row.ts # 0
    /\ \A c \in Passes : carry[c].step = "logged" => carry[c].to # s
    /\ passed.step = "logged" => s # Target
    /\ LET l == leaf[s]
           on == IF Live(l.row) THEN l.below ELSE 0
           whole == [kind |-> IF l.row.dead \/ KnownAs(l) THEN "copy" ELSE "row", sh |-> s, sent |-> 0, ts |-> l.row.ts,
                     on |-> on, shows |-> l.row.shows, dead |-> l.row.dead, mig |-> TRUE, joined |-> KnownAs(l)]
           again == [whole EXCEPT !.sent = CopyInside(l), !.ts = CopyInside(l), !.joined = FALSE]
       IN  /\ leaf' = [leaf EXCEPT ![s] = [NewLeaf EXCEPT !.row = [l.row EXCEPT !.mig = TRUE, !.own = TRUE, !.known = KnownAs(l)],
                                                         !.below = on, !.newest = CopyInside(l), !.born = Len(wal) + 1]]
           /\ wal' = wal \o (IF CopyInside(l) = 0 THEN <<whole>> ELSE <<whole, again>>)
    /\ kept' = IF kept.sh = s THEN NoSnapshot ELSE kept
    /\ UNCHANGED <<n, call, last, merge, phase, moves, owner, carry, passed, copies, final, inPlace, opens, ended>>

Stutter == UNCHANGED vars

Next ==
    \/ BeginIncrease
    \/ \E i \in Calls : StoreIncrease(i)
    \/ \E i \in Calls : LandIncrease(i)
    \/ \E i \in Calls : Forward(i)
    \/ \E i \in Calls : LandForward(i)
    \/ BatchAdds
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
    \/ \E s \in Shards, i \in (IF Divides THEN -1 ELSE 0)..(Len(wal) + 1) : Open(s, i)
    \/ \E s \in Shards : StoreSnapshot(s)
    \/ \E s \in Shards : Divide(s)
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
