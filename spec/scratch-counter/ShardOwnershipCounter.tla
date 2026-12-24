---- MODULE ShardOwnershipCounter ----
EXTENDS Integers, FiniteSets, Sequences

\* A counter that a shard split or merge moves, while it is increased and deleted (#7036, #7038,
\* #7049, #7050).
\*
\* A copy of a counter does not say what had been deleted before it was made. A leaf that gets one
\* replaces its row or, once it knows the key as a counter, joins the two. A join keeps what either
\* side holds, a deleted amount included. A leaf also reads records again that its rows are ahead
\* of, those of the other shard among them. This module checks the rules that tell a deleted amount
\* from one that counts:
\*   Below.     A leaf keeps the newest delete under a live counter. A change or copy it reads that
\*              is older, and does not name that delete, is ignored.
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
    MaxMoves,        \* 1, or 2 with the way back
    Ranges,          \* range deletes among them
    Overlap,         \* TRUE: other steps run between an increase's stamp, its record and its landing
    OldCopies,       \* a copy older than the delete under the row is "joined", "skipped", or skipped
                     \* only when it "arrives" or only when it "lands" (#7050, #7038)
    SealedRows,      \* a row this shard still holds sealed is "joined" with a copy, "replaced" by
                     \* it, or replaced and "noted" as deleted (#7049)
    Lagging          \* TRUE: clocks lag, so the next stamp is just one step above the newest

Shards == {1, 2}
Calls == 1..MaxCalls
Max(x, y) == IF x > y THEN x ELSE y
NewStamp(t) == IF Lagging THEN t + 1 ELSE ((t \div 4) + 1) * 4

\* A row: its stamp, whether it is a tombstone, the increases it holds, whether a move brought it,
\* whether the leaf knows that it is a counter, and whether this shard has logged anything of it.
None == [ts |-> 0, dead |-> FALSE, shows |-> {}, mig |-> FALSE, known |-> FALSE, own |-> TRUE]
Live(r) == r.ts # 0 /\ ~r.dead
Tomb(t, mig) == [ts |-> t, dead |-> TRUE, shows |-> {}, mig |-> mig, known |-> FALSE, own |-> TRUE]
\* The newer of two rows; of two with one stamp, the tombstone, then the one a move brought.
Put(r, v) == IF \/ v.ts > r.ts
                \/ v.ts = r.ts /\ v.dead /\ ~r.dead
                \/ v.ts = r.ts /\ v.dead = r.dead /\ v.mig /\ ~r.mig THEN v ELSE r

VARIABLES
    n,       \* calls begun
    call,    \* per call: kind, shard, phase, stamp, the delete it names; for a range delete the
             \* shards it has still to visit and those it has visited
    last,    \* the newest stamp given
    leaf,    \* per shard: the row, the newest delete below it, whether no change has named that
             \* yet, and the newest range delete the leaf remembers
    wal,     \* the log both shards write to
    merge,   \* the first move is a merge: shard 2 was in the map before
    phase,   \* the move under way: "none", "window", "frozen", "moved"
    moves,   \* moves begun
    owner,   \* the shard the map gives the key to
    carry,   \* the copy of a pass that is under way
    passed,  \* the row an increase passes on, while it is being logged on the other shard
    copies,  \* copy passes begun
    final,   \* a copy read since the last change of phase has landed
    inPlace, \* a range delete's record is read where it stands, or after all others
    opens,   \* openings so far
    ended    \* ghost: pairs <<i, j>>: call i had ended before call j began

vars == <<n, call, last, leaf, wal, merge, phase, moves, owner, carry, passed, copies, final, inPlace, opens, ended>>

NoCall == [kind |-> "none", sh |-> 1, phase |-> "new", ts |-> 0, on |-> 0, left |-> {}, seen |-> {}]
NoCarry == [step |-> "none", r |-> None, v |-> None, found |-> 0]
NewLeaf == [row |-> None, below |-> 0, unnamed |-> FALSE, recent |-> 0]
Other(s) == 3 - s

\* The move goes from the owner to the other shard until the map changes, and is over after that.
Source == IF phase = "moved" THEN Other(owner) ELSE owner
Target == Other(Source)
\* The shard refuses calls for the key, and holds an old row of it.
Sealed(s) == s # owner /\ (moves = 2 \/ (moves = 1 /\ phase \in {"none", "moved"} /\ s = 1))

InMap == IF owner = 2 THEN IF merge THEN {2} ELSE {1, 2}
         ELSE IF (merge /\ moves < 2) \/ (moves = 2 /\ phase \in {"window", "frozen"}) THEN {1, 2} ELSE {1}

---------------------------------------------------------------------------
\* What a leaf knows of deletes.
NoteBelow(l, t) == IF l.below >= t THEN l ELSE [l EXCEPT !.below = t, !.unnamed = TRUE]
\* A change or copy stamped t meets the row: the delete it finds there, or a remembered one if there
\* is no row. One older than that does not stand on it: the delete may come here once more.
Meet(l, t) == IF l.row.dead THEN NoteBelow(l, l.row.ts)
              ELSE IF l.row.ts = 0 /\ l.recent # 0 /\ t > l.recent THEN NoteBelow(l, l.recent) ELSE l
\* The delete that a change stamped t has to name after that.
Names(l, t) == IF l.below # 0 /\ (t < l.below \/ l.unnamed) THEN l.below ELSE 0
Named(l, on) == IF on # 0 /\ on = l.below THEN [l EXCEPT !.unnamed = FALSE] ELSE l

---------------------------------------------------------------------------
\* A copy r arrives on a leaf l. The result: whether it is taken, what is logged and stored.
Joined(l, r, t) == [ts |-> t, dead |-> FALSE, shows |-> l.row.shows \cup r.shows,
                    mig |-> l.row.mig, known |-> TRUE, own |-> TRUE]
CanJoin(l, r) == Live(l.row) /\ Live(r) /\ l.row.known
Arrive(l, r, sealed, t) ==
    LET replaces == Live(r) /\ (l.row.mig \/ sealed) /\ Live(l.row) /\ l.row.ts < r.ts
                    /\ (~l.row.known \/ (sealed /\ SealedRows = "noted"))
        noted == IF replaces THEN NoteBelow(l, l.row.ts + 1) ELSE l
        silent == ~Live(r) \/ (l.row.dead /\ r.ts < l.row.ts)
        met == IF silent THEN noted ELSE Meet(noted, r.ts)
        on == IF silent THEN 0 ELSE Names(met, r.ts)
        skipped == OldCopies \in {"skipped", "arrives"} /\ Live(l.row) /\ Live(r) /\ r.ts < l.below
        joins == CanJoin(l, r) /\ ~(SealedRows # "joined" /\ sealed)
        refused == ~joins /\ l.row.ts # 0 /\ ~l.row.mig /\ ~sealed
        v == IF joins THEN Joined(l, r, t) ELSE [r EXCEPT !.mig = TRUE, !.known = FALSE, !.own = TRUE]
    IN  [taken |-> ~skipped /\ ~refused, joins |-> joins, on |-> on, v |-> v,
         leaf |-> IF skipped THEN l ELSE IF refused THEN met ELSE Named(met, on)]

CopyRecord(a) == [kind |-> "copy", sh |-> Target, ts |-> a.v.ts, on |-> a.on, shows |-> a.v.shows,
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
             m == Named(IF Live(k.row) THEN k ELSE Meet(k, c.ts), c.on)
             shows == k.row.shows \cup c.shows
         IN  [m EXCEPT !.row = Store(s, l, c, @, [ts |-> Rise(k.row, c, shows), dead |-> FALSE,
                                                  shows |-> shows, mig |-> FALSE, known |-> TRUE, own |-> TRUE])]
\* The other shard joined this copy. That shard had the counter from here, and what it held then may
\* have been deleted since (part of the fix of #7049).
JoinedElsewhere(s, c) == SealedRows = "noted" /\ c.joined /\ c.sh # s
ReadCopy(s, was, c) ==
    LET l == OwnRecord(s, was, c) IN
    IF c.dead THEN [l EXCEPT !.row = Store(s, l, c, @, Tomb(c.ts, c.mig))]
    ELSE IF Live(l.row) /\ (l.row.known \/ JoinedElsewhere(s, c)) /\ WasDeletedSince(s, l, c) THEN l
    ELSE LET k == DropBelow(l, c)
             joins == Live(k.row) /\ (c.joined \/ k.row.known)
             shows == IF joins THEN k.row.shows \cup c.shows ELSE c.shows
         IN  [k EXCEPT !.row = Store(s, l, c, @, [ts |-> IF joins THEN Rise(k.row, c, shows) ELSE c.ts,
                                                  dead |-> FALSE, shows |-> shows, mig |-> c.mig,
                                                  known |-> joins, own |-> TRUE])]
\* A range delete of another shard leaves a copied row marked as copied. It removes only what the
\* leaf knows from other shards alone, and a copied counter that this shard has not changed since.
Reaches(s, l, c) == c.sh = s \/ ~l.row.own \/ (l.row.mig /\ l.row.known)
ReadRange(s, l, c) ==
    [l EXCEPT !.row = IF l.row.ts # 0 /\ Reaches(s, l, c)
                      THEN Store(s, l, c, @, Tomb(c.ts, c.sh # s /\ l.row.mig)) ELSE @,
              !.recent = IF c.sh = s THEN Max(@, c.ts) ELSE @]

Applies(s, c) == c.kind = "range" \/ s = owner \/ c.sh = s
RECURSIVE ReadFrom(_, _, _, _, _)
\* ranges: "with" the other records, "without" them, or "only" them.
ReadFrom(s, l, i, ranges, w) ==
    IF i > Len(w) THEN l
    ELSE LET c == w[i]
             k == IF ~Applies(s, c) \/ (c.kind = "range" /\ ranges = "without")
                     \/ (c.kind # "range" /\ ranges = "only") THEN l
                  ELSE CASE c.kind = "increase" -> ReadIncrease(s, l, c)
                         [] c.kind = "range" -> ReadRange(s, l, c)
                         [] OTHER -> ReadCopy(s, l, c)
         IN  ReadFrom(s, k, i + 1, ranges, w)
\* A leaf reads the log from record i on. Range deletes come last, or in place if the key's own
\* partition of the log holds them.
Read(s, l, i) ==
    IF inPlace THEN ReadFrom(s, l, i, "with", wal)
    ELSE ReadFrom(s, ReadFrom(s, l, i, "without", wal), i, "only", wal)
\* It opens from a snapshot of what it holds now that claims the records before i. It remembers no
\* range delete, and takes the delete below the row for one that no change has named.
Stored(l) == [l EXCEPT !.recent = 0, !.unnamed = l.below # 0,
                       !.below = IF Live(l.row) THEN @ ELSE 0]
OpenedFrom(s, i) == Read(s, Stored(leaf[s]), i)
OpenedFromLog(s) == Read(s, NewLeaf, 1)

---------------------------------------------------------------------------
\* The properties.
Answered == {i \in Calls : call[i].phase = "done"}
Increases == {i \in Answered : call[i].kind = "increase"}
Removers == {i \in Calls : call[i].kind \in {"delete", "range"}}
\* An increase that a delete came after does not count. A range delete on its way may have removed
\* what a later delete then did not find, and has still to get to the copy of it.
OnItsWay == \E d \in Removers : call[d].phase = "walking"
NothingDeleted(shows) == OnItsWay \/ \A i \in shows, d \in Removers \cap Answered : <<i, d>> \notin ended
\* One that no delete can have come after counts, unless it has still to be copied.
ToCopy(i) == phase = "moved" /\ ~final /\ i \in leaf[Source].row.shows
NothingLost(shows) ==
    \A i \in Increases \ shows : ~ToCopy(i) =>
        /\ \E d \in Removers : <<d, i>> \notin ended
        /\ (\A j \in shows : <<j, i>> \notin ended) \/ OnItsWay

Shown == leaf[owner].row.shows
DeletedStaysDeleted == NothingDeleted(Shown)
IncreasesCount == NothingLost(Shown)
Openings == {OpenedFrom(owner, i).row.shows : i \in 1..(Len(wal) + 1)}
FromTheLog == OpenedFromLog(owner).row.shows
OpeningBringsNothingBack == \A shows \in Openings : NothingDeleted(shows)
OpeningLosesNothing == \A shows \in Openings : NothingLost(shows)
LogBringsNothingBack == NothingDeleted(FromTheLog)
LogLosesNothing == NothingLost(FromTheLog)

TypeOK ==
    /\ n \in 0..MaxCalls
    /\ \A i \in Calls : call[i].kind \in {"none", "increase", "delete", "range"}
                        /\ call[i].phase \in {"new", "stamped", "logged", "landed", "passing", "walking", "done"}
    /\ \A s \in Shards : leaf[s].row.shows \subseteq 1..n /\ leaf[s].row.ts <= last + 3
                         /\ (leaf[s].row.dead => leaf[s].row.shows = {}) /\ leaf[s].below <= last + 3
    /\ phase \in {"none", "window", "frozen", "moved"}
    /\ moves \in 0..MaxMoves
    /\ copies \in 0..MaxCopies
    /\ owner \in Shards
    /\ inPlace \in BOOLEAN
    /\ opens \in 0..MaxOpens
    /\ carry.step \in {"none", "read", "logged"}
    /\ passed.step \in {"none", "logged"}

Init ==
    /\ n = 0
    /\ call = [i \in Calls |-> NoCall]
    /\ last = 0
    /\ leaf = [s \in Shards |-> NewLeaf]
    /\ wal = <<>>
    /\ merge \in (IF MaxMoves = 2 THEN {FALSE} ELSE BOOLEAN)
    /\ phase = "none"
    /\ moves = 0
    /\ owner = 1
    /\ carry = NoCarry
    /\ passed = NoCarry
    /\ copies = 0
    /\ final = FALSE
    /\ inPlace \in (IF Ranges > 0 THEN BOOLEAN ELSE {FALSE})
    /\ opens = 0
    /\ ended = {}

move == <<merge, phase, moves, owner, carry, passed, copies, final, inPlace, opens>>

\* A copy v that found a row stamped found is stored. If the row has changed while the copy was being
\* logged, they are joined once more. Of two copies that were on their way at once the older one changes
\* nothing, but it is in the log: what only it holds is noted as deleted.
Landing(l, v, found) ==
    LET late == OldCopies \in {"skipped", "lands"} /\ Live(l.row) /\ v.ts < l.below
        again == l.row.ts # found /\ CanJoin(l, v) /\ ~late
        beside == ~again /\ Live(l.row) /\ Live(v) /\ ~l.row.known
        k == IF beside /\ v.ts < l.row.ts THEN NoteBelow(l, v.ts + 1)
             ELSE IF beside /\ l.row.mig /\ l.row.ts < v.ts THEN NoteBelow(l, l.row.ts + 1) ELSE l
    IN  [again |-> again,
         leaf |-> [k EXCEPT !.row = IF again THEN Joined(l, v, NewStamp(last)) ELSE Put(@, v)]]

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
JoinsNow(joins) == joins => ~Awaited(Target)
Alone == Overlap \/ \A i \in Calls : call[i].phase \notin {"stamped", "logged", "landed", "passing"}

BeginIncrease ==
    /\ phase # "frozen"
    /\ ~Awaited(owner)
    /\ Alone
    /\ LET t == NewStamp(last)
           l == Meet(leaf[owner], t)
       IN  /\ Begin([NoCall EXCEPT !.kind = "increase", !.sh = owner, !.phase = "stamped", !.ts = t,
                                   !.on = Names(l, t)])
           /\ leaf' = [leaf EXCEPT ![owner] = l]
           /\ last' = t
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
           m == Named(IF Live(l.row) THEN l ELSE Meet(l, c.ts), c.on)
           t == IF l.row.ts < c.ts THEN c.ts ELSE NewStamp(last)
       IN  /\ IF l.row.dead /\ l.row.ts > c.ts THEN UNCHANGED <<leaf, last>>
              ELSE IF c.ts < l.recent
                   THEN leaf' = [leaf EXCEPT ![c.sh].row = Put(@, Tomb(l.recent, FALSE))] /\ UNCHANGED last
                   ELSE /\ leaf' = [leaf EXCEPT ![c.sh] =
                                      [m EXCEPT !.row = [ts |-> t, dead |-> FALSE, shows |-> l.row.shows \cup {i},
                                                         mig |-> FALSE, known |-> TRUE, own |-> TRUE]]]
                        /\ last' = Max(last, t)
           /\ call' = [call EXCEPT ![i].phase = IF phase = "window" /\ c.sh = owner THEN "landed" ELSE "done"]
    /\ UNCHANGED <<n, wal, move, ended>>

\* While the key moves, the shard passes the row on to the other one before it answers.
Forward(i) ==
    /\ call[i].phase = "landed" /\ passed.step = "none"
    /\ LET r == leaf[Source].row
           t == NewStamp(last)
           a == Arrive(leaf[Target], r, Sealed(Target), t)
           logs == r.ts # 0 /\ a.taken
       IN  /\ JoinsNow(logs /\ a.joins)
           /\ leaf' = [leaf EXCEPT ![Target] = IF r.ts = 0 THEN @ ELSE a.leaf]
           /\ wal' = IF logs THEN Append(wal, CopyRecord(a)) ELSE wal
           /\ last' = IF logs /\ a.joins THEN t ELSE last
           /\ passed' = IF logs THEN [NoCarry EXCEPT !.step = "logged", !.v = a.v, !.found = leaf[Target].row.ts]
                        ELSE passed
           /\ call' = [call EXCEPT ![i].phase = IF logs THEN "passing" ELSE "done"]
    /\ UNCHANGED <<n, merge, phase, moves, owner, carry, copies, final, inPlace, opens, ended>>

LandForward(i) ==
    /\ call[i].phase = "passing"
    /\ LET d == Landing(leaf[Target], passed.v, passed.found)
       IN  /\ JoinsNow(d.again)
           /\ leaf' = [leaf EXCEPT ![Target] = d.leaf]
           /\ last' = IF d.again THEN NewStamp(last) ELSE last
    /\ passed' = NoCarry
    /\ call' = [call EXCEPT ![i].phase = "done"]
    /\ UNCHANGED <<n, wal, merge, phase, moves, owner, carry, copies, final, inPlace, opens, ended>>

\* A delete of the key goes to the owner. During a merge it also reaches the copy on the other shard
\* before it returns, during a split it does not.
DeletedRow(t, s, mig) == [kind |-> "copy", sh |-> s, ts |-> t, on |-> 0, shows |-> {}, dead |-> TRUE,
                          mig |-> mig, joined |-> FALSE]
Mirrors == Target \in InMap /\ phase = "window"
Delete ==
    /\ phase # "frozen"
    /\ Alone
    /\ LET t == NewStamp(last)
           found == Live(leaf[owner].row)
           a == Arrive(leaf[Target], Tomb(t, FALSE), Sealed(Target), t)
       IN  /\ Begin([NoCall EXCEPT !.kind = "delete", !.sh = owner, !.phase = "done", !.ts = t])
           /\ IF ~found THEN UNCHANGED <<leaf, wal, last>>
              ELSE /\ last' = t
                   /\ leaf' = [leaf EXCEPT ![owner] = [@ EXCEPT !.row = Tomb(t, FALSE), !.recent = Max(@, t)],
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
    /\ Begin([NoCall EXCEPT !.kind = "range", !.phase = "walking", !.ts = NewStamp(last), !.left = InMap])
    /\ last' = NewStamp(last)
    /\ UNCHANGED <<leaf, wal, move>>

Visit(i, s) ==
    /\ Alone
    /\ call[i].kind = "range" /\ call[i].phase = "walking" /\ s \in call[i].left
    /\ LET t == call[i].ts
           l == leaf[s]
       IN  /\ leaf' = [leaf EXCEPT ![s] = [l EXCEPT !.row = IF Live(@) /\ @.ts < t THEN Tomb(t, FALSE) ELSE @,
                                                    !.recent = Max(@, t)]]
           /\ wal' = Append(wal, [kind |-> "range", sh |-> s, ts |-> t, on |-> 0, shows |-> {}, dead |-> TRUE,
                                  mig |-> FALSE, joined |-> FALSE])
           /\ call' = [call EXCEPT ![i].left = @ \ {s},
                                   ![i].seen = IF phase = "frozen" /\ s = owner THEN @ ELSE @ \cup {s}]
    /\ UNCHANGED <<n, last, move, ended>>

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
    /\ UNCHANGED <<n, call, last, leaf, wal, merge, owner, carry, copies, inPlace, opens, passed, ended>>

\* The freeze waits for the increases that are under way on the shard.
InFlightOn(s) == \E i \in Calls : call[i].kind = "increase" /\ call[i].sh = s
                                 /\ call[i].phase \in {"stamped", "logged", "landed", "passing"}
Freeze ==
    /\ phase = "window" /\ carry.step = "none" /\ ~InFlightOn(owner)
    /\ phase' = "frozen"
    /\ final' = FALSE
    /\ UNCHANGED <<n, call, last, leaf, wal, merge, moves, owner, carry, copies, inPlace, opens, passed, ended>>

\* A merge has both shards in the map, so a range delete can have deleted the copy, and the new shard
\* then refuses every later one. Before the map changes, the merge gives it back what was added on the
\* old shard since (#6976).
Merges == Target \in InMap
Repaired == LET l == leaf[Target]
                r == leaf[Source].row
                met == Meet(l, r.ts)
                on == Names(met, r.ts)
            IN  [needed |-> Merges /\ l.row.dead /\ ~l.row.mig /\ Live(r) /\ r.ts > l.row.ts, on |-> on,
                 leaf |-> [Named(met, on) EXCEPT !.row = [r EXCEPT !.mig = TRUE, !.known = FALSE, !.own = TRUE]]]
ChangeMap ==
    /\ phase = "frozen" /\ final /\ carry.step = "none"
    /\ IF Repaired.needed
       THEN /\ leaf' = [leaf EXCEPT ![Target] = Repaired.leaf]
            /\ wal' = Append(wal, [kind |-> "copy", sh |-> Target, ts |-> Repaired.leaf.row.ts, on |-> Repaired.on,
                                   shows |-> Repaired.leaf.row.shows, dead |-> FALSE, mig |-> TRUE, joined |-> FALSE])
       ELSE UNCHANGED <<leaf, wal>>
    /\ phase' = "moved"
    /\ owner' = Other(owner)
    /\ final' = FALSE
    /\ call' = [i \in Calls |-> IF call[i].phase = "walking" THEN [call[i] EXCEPT !.seen = {}] ELSE call[i]]
    /\ UNCHANGED <<n, last, merge, moves, carry, copies, inPlace, opens, passed, ended>>

EndMove ==
    /\ phase = "moved" /\ final /\ carry.step = "none"
    /\ phase' = "none"
    /\ UNCHANGED <<n, call, last, leaf, wal, merge, moves, owner, carry, copies, final, inPlace, opens, passed, ended>>

ReadRow ==
    /\ Alone
    /\ phase # "none" /\ carry.step = "none" /\ copies < MaxCopies
    /\ copies' = copies + 1
    /\ IF leaf[Source].row.ts = 0
       THEN final' = TRUE /\ UNCHANGED carry
       ELSE carry' = [NoCarry EXCEPT !.step = "read", !.r = leaf[Source].row] /\ UNCHANGED final
    /\ UNCHANGED <<n, call, last, leaf, wal, merge, phase, moves, owner, inPlace, opens, passed, ended>>

LogCopy ==
    /\ Alone
    /\ carry.step = "read"
    /\ LET t == NewStamp(last)
           a == Arrive(leaf[Target], carry.r, Sealed(Target), t)
       IN  /\ JoinsNow(a.taken /\ a.joins)
           /\ IF ~a.taken
              THEN /\ carry' = NoCarry
                   /\ final' = TRUE
                   /\ leaf' = [leaf EXCEPT ![Target] = a.leaf]
                   /\ UNCHANGED <<wal, last>>
              ELSE /\ carry' = [carry EXCEPT !.step = "logged", !.v = a.v, !.found = leaf[Target].row.ts]
                   /\ leaf' = [leaf EXCEPT ![Target] = a.leaf]
                   /\ last' = IF a.joins THEN t ELSE last
                   /\ wal' = Append(wal, CopyRecord(a))
                   /\ UNCHANGED final
    /\ UNCHANGED <<n, call, merge, phase, moves, owner, copies, inPlace, opens, passed, ended>>

LandCopy ==
    /\ Alone
    /\ carry.step = "logged"
    /\ LET d == Landing(leaf[Target], carry.v, carry.found)
       IN  /\ JoinsNow(d.again)
           /\ leaf' = [leaf EXCEPT ![Target] = d.leaf]
           /\ last' = IF d.again THEN NewStamp(last) ELSE last
    /\ carry' = NoCarry
    /\ final' = TRUE
    /\ UNCHANGED <<n, call, wal, merge, phase, moves, owner, copies, inPlace, opens, passed, ended>>

\* A leaf opens, from a snapshot that claims the records before i or from the whole log, and goes on.
\* A copy it was logging is made again.
Open(s, i) ==
    /\ opens < MaxOpens
    /\ opens' = opens + 1
    /\ ~InFlightOn(s) /\ (s = Target => passed.step = "none")
    /\ LET l == IF i = 0 THEN OpenedFromLog(s) ELSE OpenedFrom(s, i)
       IN  /\ l # leaf[s]
           /\ leaf' = [leaf EXCEPT ![s] = l]
    /\ carry' = IF s = Target THEN NoCarry ELSE carry
    /\ UNCHANGED <<n, call, last, wal, merge, phase, moves, owner, copies, final, inPlace, passed, ended>>

Stutter == UNCHANGED vars

Next ==
    \/ BeginIncrease
    \/ \E i \in Calls : StoreIncrease(i)
    \/ \E i \in Calls : LandIncrease(i)
    \/ \E i \in Calls : Forward(i)
    \/ \E i \in Calls : LandForward(i)
    \/ Delete
    \/ BeginRange
    \/ \E i \in Calls, s \in Shards : Visit(i, s)
    \/ \E i \in Calls : EndRange(i)
    \/ BeginMove
    \/ Freeze
    \/ ChangeMap
    \/ EndMove
    \/ ReadRow
    \/ LogCopy
    \/ LandCopy
    \/ \E s \in Shards, i \in 0..(Len(wal) + 1) : Open(s, i)
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
