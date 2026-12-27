---- MODULE WalDeleteOrder ----
EXTENDS Integers, FiniteSets, Sequences

\* Writes, deletes and a batch that overlap on one leaf, and what the leaf shows when it opens
\* again (#7006, #7021, #7022, #7027, #7031, #7033, #7036, #7044, #7046, #7057, #7082, #7136).
\*
\* A leaf gives a call its stamp, waits until the call's record is in the log, and only then
\* changes the row. Other calls run in between. The log does not say in which order the calls
\* reached the rows, and an opening applies the records in an order of its own: the changes and
\* single deletes as they stand in the log, then the range deletes, then the commits of batches.
\* A counter makes that matter. A change is added to what the row holds and gives the sum its own
\* stamp, so a change that is applied on the wrong side of a delete brings the deleted amount
\* back, or is lost with it.
\*
\* The rules. A change waits while a delete of its key is being logged. A write that was stamped
\* before a delete and lands after it is deleted. A change is added to what the row holds when it
\* lands. A change made on a deleted row names that delete, and an opening drops what is older.
\* A delete names the undecided batches it met, and an opening removes with it what any other batch
\* had prepared before. A range delete also names the keys it found, and it is then nothing but the
\* single deletes of these: it says nothing about a key it did not find, whatever arrives there later
\* and however old its stamp is. A named key gets the delete's tombstone also where it has no row. A
\* delete first applies the batches that are decided and whose end has not arrived yet.
\*
\* A range delete gets its stamp at the router and arrives later. A counter that was changed in between has
\* a newer row, also with what was in it before the delete began. The delete leaves it alone and reports it,
\* and the router deletes it with a call of its own (#7033). The same goes for a counter with a newer change
\* that is still being logged. A row that is known to live on a delete at least as new is not reported: what
\* it holds came later. If the caller has given up, the router deletes nothing more.
\*
\* A snapshot claims less than its rows hold, as a rule. An opening then reads records again that
\* the rows have absorbed already, or that were absorbed and deleted since. A running leaf does the
\* same when it reads its log again from an older position. Neither may change what a key shows.
\*
\* An opening cannot hold back every commit until it has read all deletes, and then applies one before a
\* delete that it had come after. The sum gets a new stamp, and the delete no longer removes what is under
\* it. So a prepare names the delete it was made on, as a change does. A commit that lands above a delete
\* its prepare did not name logs the row it leaves, and that record names the delete: an opening puts it in
\* the place of a row that does not know the delete. And a snapshot says which prepares it has taken in,
\* since a batch that ended before it must not be added once more.
\*
\* A change can still be on its way to the log when the leaf opens on another silo. It lands late, the leaf does
\* not know of it, and the clock that stamped it may have been ahead: its stamp can be newer than that of a delete
\* that comes after it (#7082). A delete is newer than all that its leaf knew. So where an opening finds a newer
\* row that does not know the delete, a late change is in it, and the delete removes the row all the same.
\*
\* One counter key and one plain key; up to four calls, each of any kind. A range delete covers
\* both keys, a single delete the counter. A row is named by the calls whose effect it shows. From
\* elsewhere, another shard or another region, a plain value can come, and a range delete with the keys
\* it found there. Both bring their stamp along. A log can begin with a range delete that v10.6.0 wrote:
\* its record names nothing, and an opening applies it to every row in the range by its stamp. See
\* DeleteOrderRefinement.md.
CONSTANTS
    MaxCalls,       \* calls the clients make
    MaxReopens,     \* how often the leaf stops and opens again
    MaxSnapshots,   \* how many snapshots it stores
    MaxRereads,     \* how many records it reads again while it runs
    Batches,        \* TRUE: a call can be a batch
    Copies,         \* TRUE: a shard split logs a batch's prepare a second time, for the new shard
    OldSnapshots,   \* TRUE: a snapshot does not say which deletes lie under its rows
    RouterStamps,   \* TRUE: a delete brings a stamp along that was given before it arrived
    Elsewhere,      \* TRUE: values and range deletes can also come from elsewhere
    OnTheWay,       \* TRUE: a range delete gets its stamp first and arrives later
    LateEnds,       \* TRUE: a batch is decided, and reads show it, before its end arrives at the leaf
    OldRecord,      \* TRUE: the log begins with a write and a range delete of v10.6.0
    EarlyCommits,   \* TRUE: an opening applies any of the commits where they stand in the log. No plain writes
    LateRecords     \* TRUE: a change that is still being logged as the leaf opens again can land in the log later

Calls == 1..MaxCalls
Keys == {"count", "plain"}
Kinds == {"change", "put", "range", "delete", "batch", "sent", "listed", "old"}
Deletes == {"range", "delete"}
IsRange(k) == k \in {"range", "listed", "old"}
Covered(k) == IF k \in {"range", "old"} THEN Keys ELSE {"count"}

\* Stamps. The leaf's clock gives multiples of 8; a stamp that is brought along lies between two
\* of them, 8x+4 from the router, 8x+2 from elsewhere and 8x+6 from a clock that is ahead; and a sum that
\* has to lie just above a row takes the next number.
Next8(t) == ((t \div 8) + 1) * 8
Empty == [ts |-> 0, deleted |-> FALSE, shows |-> {}]
Live(r) == r.shows # {}
Tomb(t) == [ts |-> t, deleted |-> TRUE, shows |-> {}]
Merge(r, v) == IF v.ts > r.ts THEN v ELSE r
Max(x, y) == IF x > y THEN x ELSE y

VARIABLES
    n,        \* the calls begun so far
    call,     \* per call: its kind, its phase, its stamp; the delete a change or a prepare names (0: none);
              \* what a change read when it began; and for a delete the keys it found (targets),
              \* those its record names (covers), and the batches it names (open). For a range delete also:
              \* whether it has left a newer counter alone (left), the call that deletes that one (rest;
              \* 0: none), whether its caller has given up (quit), and how many calls had begun by then (at).
              \* For a change at is 1 once it is late.
              \* For a batch where its end stands in the log (end), and what it logs of the row it leaves
              \* above a delete it did not know: the row's stamp and calls (sum, full), and the delete (over)
    clock,    \* the leaf's clock
    row,      \* the leaf's rows
    recent,   \* the deletes the leaf remembers for writes that come late: stamp and keys
    under,    \* the delete under the counter's row that its next change has to name, or 0
    below,    \* the newest delete below the counter's live row that the leaf knows of, or 0
    unsure,   \* up to this stamp the leaf does not know whether the counter had been deleted
    wal,      \* the log: the calls whose record is stored, in its order; the second record of a
              \* call, made for another shard, is its number plus MaxCalls, and the row that a commit
              \* logs is the batch's number plus twice MaxCalls
    commits,  \* the committed batches, in order
    ended,    \* ghost: pairs <<i, j>>: call i had ended before call j began
    snap,     \* the stored snapshot: its rows, what it says of the deletes under the counter's row,
              \* how far it claims to have read: the range deletes, the other records and the commits;
              \* and up to where it has taken prepares in, but for the batches it names
    reopens,  \* how often the leaf has opened again
    snapshots, rereads

extra == <<snap, snapshots, rereads>>
known == <<below, unsure>>
vars == <<n, call, clock, row, recent, under, below, unsure, wal, commits, ended, reopens, extra>>

NoCall == [kind |-> "none", phase |-> "new", ts |-> 0, on |-> 0, read |-> {}, covers |-> {},
           targets |-> {}, open |-> {}, left |-> FALSE, rest |-> 0, quit |-> FALSE, at |-> 0,
           end |-> 0, sum |-> 0, full |-> {}, over |-> 0]

TypeOK ==
    /\ n \in 0..MaxCalls
    /\ \A i \in Calls :
          /\ call[i].kind \in Kinds \cup {"none"}
          /\ call[i].phase \in {"new", "pinned", "stamped", "logged", "prepared", "decided", "done", "lost",
                               "late", "unseen"}
          /\ call[i].covers \subseteq Keys /\ call[i].targets \subseteq Keys
          /\ call[i].left \in BOOLEAN /\ call[i].quit \in BOOLEAN
          /\ call[i].rest \in 0..n /\ call[i].at \in 0..n
          /\ call[i].open \subseteq Calls /\ call[i].read \subseteq Calls /\ call[i].full \subseteq Calls
          /\ call[i].end \in 0..Len(wal) /\ call[i].sum <= clock /\ call[i].over <= clock
          /\ i > n => call[i] = NoCall
    /\ \A k \in Keys : row[k].shows \subseteq 1..n /\ (row[k].deleted => row[k].shows = {})
    /\ \A k \in Keys : row[k].ts <= clock
    /\ under <= clock /\ below <= clock /\ unsure <= clock
    /\ \A d \in recent : d.ts <= clock /\ d.covers \subseteq Keys
    /\ Len(wal) <= 3 * n /\ Len(commits) <= n
    /\ reopens \in 0..MaxReopens
    /\ snapshots \in 0..MaxSnapshots
    /\ rereads \in 0..MaxRereads
    /\ \A k \in Keys : snap.row[k].shows \subseteq 1..n
    /\ snap.keyed \in 0..Len(wal) /\ snap.ranged \in 0..Len(wal) /\ snap.settled \in 0..Len(commits)
    /\ snap.taken \in 0..Len(wal) /\ snap.open \subseteq 1..n

Logged(j) == ((wal[j] - 1) % MaxCalls) + 1
IsCopy(j) == wal[j] \in MaxCalls + 1..2 * MaxCalls
IsRow(j) == wal[j] > 2 * MaxCalls
InFlight(i) == call[i].phase \in {"stamped", "logged"}
OnItsWay == \E i \in Calls : call[i].phase = "decided"
Quiet == ~OnItsWay /\ \A i \in Calls : ~InFlight(i)
Undecided == {i \in Calls : call[i].kind = "batch" /\ call[i].phase \in {"stamped", "logged", "prepared"}}
NotApplied == {i \in Calls : call[i].kind = "batch" /\ call[i].phase \notin {"done", "lost"}}

\* The router still has to delete the counter that range delete i has left alone.
Owed(i) == call[i].left /\ call[i].rest = 0 /\ ~call[i].quit

\* The delete that a change made on row r has to name: the one the row holds or, if the key has no
\* row, the newest remembered one, since an older change may be on its way that lands under it.
\* Otherwise what a batch's commit has left for the next change.
Newest(ds) == CHOOSE t \in {d.ts : d \in ds} : \A d \in ds : d.ts <= t
DeleteUnder(r, mem, left) ==
    LET over == {d \in mem : "count" \in d.covers}
    IN  IF r.deleted THEN r.ts
        ELSE IF r.ts = 0 /\ over # {} THEN Newest(over)
        ELSE left

\* The delete that row r of the counter covers when a change lands on it.
Under(r, mem, old) ==
    LET over == {d \in mem : "count" \in d.covers}
    IN  Max(old, IF r.deleted THEN r.ts ELSE IF r.ts = 0 /\ over # {} THEN Newest(over) ELSE 0)

---------------------------------------------------------------------------
\* What an opening makes of the log.

\* The newest remembered delete that a write of key k with stamp t is settled against.
Hits(mem, k, t) == {d \in mem : t < d.ts /\ k \in d.covers}
Settled(mem, k, v) ==
    IF Hits(mem, k, v.ts) = {} THEN v
    ELSE Tomb(Newest(Hits(mem, k, v.ts)))

\* What the counter held before a change was added to it that does not name the delete under it, and that delete.
NoneBefore == [on |-> 0, row |-> Empty]

\* A state of an opening: the rows, the remembered deletes, the deletes under the counter's row, and
\* the prepares it holds, per key. The leaf no longer knows whether a change has named the delete, so
\* the next one names it again. Then how far it has read the range deletes, and the stamp that the
\* counter's row had before a commit was applied early (0: none was).
NoneHeld == [k \in Keys |-> {}]
Start == [row |-> snap.row, recent |-> {}, under |-> snap.below, below |-> snap.below,
          unsure |-> snap.unsure, held |-> NoneHeld, copies |-> {}, ranged |-> snap.ranged, was |-> 0,
          before |-> NoneBefore]

\* Whether the counter has a row that is newer than delete t and does not know it. The leaf that made the delete
\* found nothing newer, so a late change is in the row. A commit applied early makes a row newer as well, but the
\* opening has noted that. After an old snapshot it cannot tell.
HidesALateChange(s, t) ==
    LET r == s.row["count"]
    IN  Live(r) /\ r.ts >= t /\ s.below < t /\ s.was = 0 /\ r.ts > s.unsure

\* What a record that names delete t removes: a live row that is older. A commit applied early has given
\* the row a newer stamp than what lies in it, so the one it had before decides.
IsUnderNamed(s, t) ==
    /\ t # 0 /\ Live(s.row["count"])
    /\ s.row["count"].ts < t \/ (s.was # 0 /\ s.was < t) \/ HidesALateChange(s, t)

\* A change that is older than the newest delete under the row, and does not name it, was removed by
\* it. If the leaf does not know of a delete because an old snapshot did not say, an older change
\* loses to a newer row.
Outdated(s, c) ==
    \/ c.ts < s.below /\ c.on < s.below
    \/ s.below = 0 /\ c.ts <= s.unsure /\ Live(s.row["count"]) /\ c.ts < s.row["count"].ts

ReplayChange(s, i) ==
    LET c == call[i]
        was == s.row["count"]
    IN  IF Outdated(s, c) THEN [s EXCEPT !.below = Max(@, c.on)]
        ELSE IF Hits(s.recent, "count", c.ts) # {}
        THEN [s EXCEPT !.row["count"] = Merge(was, Settled(s.recent, "count", [ts |-> c.ts]))]
        ELSE LET base == IF IsUnderNamed(s, c.on) THEN Tomb(c.on) ELSE was
                 now == [ts |-> IF Live(base) /\ base.ts >= c.ts /\ i \notin base.shows
                                THEN base.ts + 1 ELSE c.ts,
                         deleted |-> FALSE, shows |-> base.shows \cup {i}]
                 mem == IF c.on # 0 THEN s.recent \cup {[ts |-> c.on, covers |-> {"count"}]} ELSE s.recent
                 left == DeleteUnder(base, mem, s.under)
                 over == Under(base, mem, Max(s.below, c.on))
             IN  [s EXCEPT !.row["count"] = Merge(base, now),
                           !.recent = mem,
                           !.under = IF c.on # 0 /\ left = c.on THEN 0 ELSE left,
                           !.below = over,
                           !.was = IF base = was THEN @ ELSE 0,
                           !.before = IF c.on >= over THEN NoneBefore
                                      ELSE IF @.on = 0 THEN [on |-> over, row |-> base]
                                      ELSE @]

\* The row that a commit left above a delete its prepare did not name. It takes the place of a row that
\* does not know this delete, and is joined with one that does. It adds nothing to a newer delete.
ReplayRow(s, b) ==
    LET c == call[b]
        was == s.row["count"]
        stands == Live(was) /\ s.below = c.over
        shows == IF stands THEN was.shows \cup c.full ELSE c.full
        newer == Max(was.ts, c.sum)
    IN  IF s.below > c.over \/ (was.deleted /\ was.ts > c.sum) THEN s
        ELSE IF Hits(s.recent, "count", c.sum) # {}
        THEN [s EXCEPT !.row["count"] = Merge(was, Settled(s.recent, "count", [ts |-> c.sum]))]
        ELSE [s EXCEPT !.row["count"] =
                          [ts |-> IF ~stands \/ (shows = c.full /\ c.sum >= was.ts) \/ (shows = was.shows /\ was.ts >= c.sum)
                                  THEN newer ELSE newer + 1,
                           deleted |-> FALSE, shows |-> shows],
                       !.recent = @ \cup {[ts |-> c.over, covers |-> {"count"}]},
                       !.under = IF @ = c.over THEN 0 ELSE @,
                       !.below = c.over,
                       !.was = IF stands THEN @ ELSE 0]

ReplayPut(s, i) ==
    [s EXCEPT !.row["plain"] = Merge(@, [ts |-> call[i].ts, deleted |-> FALSE, shows |-> {i}])]

\* The prepares whose batch the leaf had settled when the delete came: the delete removed them.
SettledBefore(s, d, k) ==
    {b \in s.held[k] : /\ call[b].ts < call[d].ts
                       /\ k \in call[d].covers
                       /\ ~(k = "count" /\ b \in call[d].open)
                       /\ b \notin s.copies}

\* A record of v10.6.0 deletes every row in the range that is older, and nothing else is known of it.
ReplayOld(s, d) ==
    [s EXCEPT !.row = [k \in Keys |->
                          IF s.row[k].ts # 0 THEN Merge(s.row[k], Tomb(call[d].ts)) ELSE s.row[k]]]
ReplayDelete(s, d) ==
    IF call[d].kind = "old" THEN ReplayOld(s, d) ELSE
    LET gone(k) == SettledBefore(s, d, k)
        t == call[d].ts
        \* A single delete stands behind the late change in the log, so what is noted before it is what the delete left.
        count == IF call[d].kind = "delete" /\ s.before.on = t THEN s.before.row
                 ELSE IF HidesALateChange(s, t) THEN Tomb(t)
                 ELSE Merge(s.row["count"], Tomb(t))
        left == [k \in Keys |-> IF k \notin call[d].covers THEN s.row[k]
                                ELSE IF k = "count" THEN count
                                ELSE Merge(s.row[k], Tomb(t))]
    IN  [s EXCEPT !.row = left,
                  !.was = IF left["count"].deleted THEN 0 ELSE @,
                  !.before = IF "count" \in call[d].covers THEN NoneBefore ELSE @,
                  !.held = [k \in Keys |-> s.held[k] \ gone(k)],
                  !.recent = IF call[d].kind = "range"
                             THEN @ \cup {[ts |-> call[d].ts, covers |-> call[d].covers]} ELSE @]

ReplayPrepare(s, b) == [s EXCEPT !.held = [k \in Keys |-> s.held[k] \cup {b}], !.copies = @ \ {b}]

\* The prepare as it was logged for another shard. A copy's stamp says nothing about this leaf's
\* deletes, so they spare it. What the leaf's own shard has logged decides whether it is one.
ReplayCopy(s, b) ==
    IF b \in s.held["count"] \cup s.held["plain"] THEN s
    ELSE [s EXCEPT !.held = [k \in Keys |-> s.held[k] \cup {b}], !.copies = @ \cup {b}]

\* A batch's change is added just above the row; its plain value keeps the stamp of its prepare. What
\* is older than the delete that the prepare names was removed by it.
ReplayCommit(s, b) ==
    LET adds == b \in s.held["count"]
        on == call[b].on
        was == IF adds /\ IsUnderNamed(s, on) THEN Tomb(on) ELSE s.row["count"]
    IN  [s EXCEPT !.row = [k \in Keys |->
                IF b \notin s.held[k] THEN s.row[k]
                ELSE IF k = "count"
                     THEN [ts |-> Max(was.ts, call[b].ts) + 1, deleted |-> FALSE, shows |-> was.shows \cup {b}]
                     ELSE Merge(s.row[k], [ts |-> call[b].ts, deleted |-> FALSE, shows |-> {b}])],
                  !.under = IF adds THEN DeleteUnder(was, s.recent, @) ELSE @,
                  !.below = IF adds THEN Under(was, s.recent, Max(@, on)) ELSE @,
                  !.was = IF was = s.row["count"] THEN @ ELSE 0,
                  !.held = [k \in Keys |-> s.held[k] \ {b}]]

\* The snapshot has taken this prepare in, and the batch had ended: its rows hold what it did.
TakenIn(i) == i <= snap.taken /\ ~IsRow(i) /\ call[Logged(i)].kind = "batch" /\ Logged(i) \notin snap.open

ReadRecord(s, i) ==
    LET c == Logged(i)
    IN  IF TakenIn(i) THEN s
        ELSE IF IsRow(i) THEN ReplayRow(s, c)
        ELSE IF IsCopy(i) THEN ReplayCopy(s, c)
        ELSE CASE call[c].kind = "change" -> ReplayChange(s, c)
               [] call[c].kind \in {"put", "sent"} -> ReplayPut(s, c)
               [] call[c].kind = "delete" -> ReplayDelete(s, c)
               [] call[c].kind = "batch" -> ReplayPrepare(s, c)
               [] OTHER -> s

RECURSIVE RangeDeletes(_, _)
RangeDeletes(s, upTo) ==
    IF s.ranged >= upTo THEN s
    ELSE LET i == s.ranged + 1
             d == Logged(i)
         IN  RangeDeletes([(IF IsRange(call[d].kind) THEN ReplayDelete(s, d) ELSE s) EXCEPT !.ranged = i], upTo)

\* The commits in early whose end stands at position i. All deletes up to there have been read. One whose
\* prepare is older than the newest delete known under the row and does not name it waits: the delete itself, which says
\* whether the batch came before it, may come later.
Waits(s, b) == call[b].on < s.below /\ call[b].ts < s.below
RECURSIVE EarlyAt(_, _, _, _)
EarlyAt(s, i, early, j) ==
    IF j > Len(commits) THEN s
    ELSE LET b == commits[j]
             r == RangeDeletes(s, i)
             was == r.row["count"]
         IN  EarlyAt(IF b \notin early \/ call[b].end # i \/ Waits(s, b) THEN s
                     ELSE ReplayCommit(IF r.was = 0 /\ Live(was) /\ b \in r.held["count"]
                                       THEN [r EXCEPT !.was = was.ts] ELSE r, b),
                     i, early, j + 1)

RECURSIVE ReadLog(_, _, _), EarlyOnes(_, _, _), Commits(_, _)
ReadLog(s, i, early) ==
    IF i > Len(wal) THEN s ELSE ReadLog(EarlyAt(ReadRecord(s, i), i, early, 1), i + 1, early)
EarlyOnes(s, i, early) ==
    IF i > Len(wal) THEN s ELSE EarlyOnes(EarlyAt(s, i, early, 1), i + 1, early)
Commits(s, i) == IF i > Len(commits) THEN s ELSE Commits(ReplayCommit(s, commits[i]), i + 1)

\* A prepare that is read again after its batch was settled: the leaf asks how the batch ended.
RECURSIVE SettleHeld(_, _)
SettleHeld(s, bs) ==
    IF bs = {} THEN s
    ELSE LET b == CHOOSE x \in bs : \A y \in bs : x <= y
         IN  SettleHeld(ReplayCommit(s, b), bs \ {b})
Decided == {commits[i] : i \in 1..Len(commits)}

\* An opening can apply some commits early, and it may have read more or less of the other records by then:
\* production reads several partitions, one after the other.
Ways == IF EarlyCommits THEN [early : SUBSET Decided, readAll : BOOLEAN]
        ELSE {[early |-> {}, readAll |-> FALSE]}
OpenedIn(way) ==
    LET read == ReadLog(Start, snap.keyed + 1, IF way.readAll THEN {} ELSE way.early)
        met == IF way.readAll THEN EarlyOnes(read, 0, way.early) ELSE read
        s == Commits(RangeDeletes(met, Len(wal)), snap.settled + 1)
    IN  SettleHeld(s, (s.held["count"] \cup s.held["plain"]) \cap Decided)
Opened == OpenedIn([early |-> {}, readAll |-> FALSE])

---------------------------------------------------------------------------
\* The properties.

\* The late changes that an opening may show although the leaf does not. The leaf has not read them yet. Or there is
\* a snapshot and a range delete: that stands in another partition of the log, so an opening that knows the delete from
\* the snapshot cannot say whether the change had landed before it. What the delete removed never comes back.
Loose == {i \in Calls : /\ call[i].kind = "change" /\ call[i].at = 1
                        /\ \/ call[i].phase = "unseen"
                           \/ snapshots > 0 /\ \E d \in Calls : call[d].kind = "range"}

\* While no call is under way, an opening shows what the leaf shows.
OpeningAgrees ==
    (Quiet /\ ~OldSnapshots) =>
        \A way \in Ways : \A k \in Keys : OpenedIn(way).row[k].shows \ Loose = row[k].shows \ Loose

\* With a snapshot that does not say which deletes lie under its rows, an opening may miss a change,
\* but it brings nothing back.
NothingComesBack ==
    Quiet => \A way \in Ways : \A k \in Keys : OpenedIn(way).row[k].shows \ Loose \subseteq row[k].shows

\* What a key shows is what some order of the calls gives that puts each call before those that
\* began after it had ended. A range delete that has left a counter alone is there for the plain key only:
\* the call that follows it removes the counter. If its caller had given up, what began later comes later.
\* The leaf does not know of a late change that has landed, so a delete that finds no counter leaves no word of it in
\* the log. The change can then show after it, a known limit (#7166). A delete that names the counter comes after the change.
Missed(i, j) == call[i].kind = "change" /\ call[i].at = 1 /\ "count" \notin call[j].covers
Answered == {i \in Calls : call[i].phase \in {"decided", "done", "unseen"}}
Orders == {f \in [Answered -> 1..Cardinality(Answered)] :
              /\ \A i, j \in Answered : f[i] = f[j] => i = j
              /\ \A i, j \in Answered :
                    (<<i, j>> \in ended /\ ~(i \in Loose /\ call[j].kind = "range") /\ ~Missed(i, j)) => f[i] < f[j]}
Adds(k) == {i \in Answered : call[i].kind \in {"batch", IF k = "count" THEN "change" ELSE "put"}}
Removes(k) == {i \in Answered : /\ call[i].kind \in Deletes \cup {"old"} /\ k \in Covered(call[i].kind)
                               /\ ~(k = "count" /\ call[i].left)}
Result(k, f) ==
    LET left == {i \in Adds(k) : \A d \in Removes(k) : f[d] < f[i]}
    IN  IF k = "count" THEN left ELSE {i \in left : \A j \in left : f[j] <= f[i]}
SomeOrderExplains ==
    (Quiet /\ ~RouterStamps /\ ~OldSnapshots /\ ~Elsewhere
        /\ \A i \in Calls : ~Owed(i) /\ call[i].phase # "unseen") =>
        \A k \in Keys : \E f \in Orders : Result(k, f) = row[k].shows

\* What v10.6.0 has left: a change or a plain write, and a range delete, in either order in the log. If
\* the write stands behind the delete there, the two overlapped.
OldCalls(kind) ==
    [i \in Calls |-> CASE i = 1 -> [NoCall EXCEPT !.kind = kind, !.phase = "done", !.ts = 8]
                       [] i = 2 -> [NoCall EXCEPT !.kind = "old", !.phase = "done", !.ts = 16]
                       [] OTHER -> NoCall]

Init ==
    /\ commits = <<>>
    /\ snap = [row |-> [k \in Keys |-> Empty], below |-> 0, unsure |-> 0,
               keyed |-> 0, ranged |-> 0, settled |-> 0, taken |-> 0, open |-> {}]
    /\ IF OldRecord
       THEN /\ n = 2
            /\ clock = 16
            /\ \E kind \in {"change", "put"} : call = OldCalls(kind)
            /\ \/ wal = <<1, 2>> /\ ended = {<<1, 2>>}
               \/ wal = <<2, 1>> /\ ended = {}
       ELSE /\ n = 0
            /\ clock = 0
            /\ call = [i \in Calls |-> NoCall]
            /\ wal = <<>>
            /\ ended = {}
    /\ row = Opened.row
    /\ recent = Opened.recent
    /\ under = Opened.under
    /\ below = Opened.below
    /\ unsure = Opened.unsure
    /\ reopens = 0
    /\ snapshots = 0
    /\ rereads = 0

---------------------------------------------------------------------------
\* A call begins: it gets its stamp, and notes what it finds.

BeingLogged(k) == {d \in Calls : InFlight(d) /\ call[d].kind \in Deletes /\ k \in Covered(call[d].kind)}

\* The calls whose caller has an answer. That of a range delete comes after the call that follows it.
Ended == {i \in Answered : \/ ~call[i].left \/ call[i].quit
                           \/ (call[i].rest # 0 /\ call[call[i].rest].phase = "done")}
Begin(c) ==
    /\ n' = n + 1
    /\ call' = [call EXCEPT ![n + 1] = c]
    /\ ended' = ended \cup {<<i, n + 1>> : i \in Ended}
    /\ UNCHANGED <<row, known, wal, commits, reopens, extra>>

\* The clock of the first silo can be ahead of the next one's.
ChangeStamps ==
    {Next8(clock)} \cup (IF LateRecords /\ reopens = 0 THEN {Next8(clock) + 6, Next8(clock) + 14} ELSE {})

\* A change waits while a delete of its key is being logged.
BeginChange ==
    /\ n < MaxCalls
    /\ BeingLogged("count") = {}
    /\ \E t \in ChangeStamps :
          LET was == row["count"]
              left == DeleteUnder(was, recent, under)
          IN  /\ Begin([NoCall EXCEPT !.kind = "change", !.phase = "stamped", !.ts = t,
                                   !.on = left, !.read = was.shows])
              /\ under' = left
              /\ clock' = t
    /\ UNCHANGED recent

BeginPut ==
    /\ ~EarlyCommits
    /\ n < MaxCalls
    /\ Begin([NoCall EXCEPT !.kind = "put", !.phase = "stamped", !.ts = Next8(clock)])
    /\ clock' = Next8(clock)
    /\ UNCHANGED <<recent, under>>

\* The prepare names the newest delete that has landed under the counter. It does not wait for one that is
\* being logged.
BeginBatch ==
    /\ Batches
    /\ n < MaxCalls
    /\ Begin([NoCall EXCEPT !.kind = "batch", !.phase = "stamped", !.ts = Next8(clock),
                            !.on = Under(row["count"], recent, below)])
    /\ clock' = Next8(clock)
    /\ UNCHANGED <<recent, under>>

\* A plain value comes from elsewhere, or a range delete with the keys it found there. The leaf may
\* have no row for them.
FromElsewhere(kind, t) ==
    /\ Elsewhere
    /\ n < MaxCalls
    /\ \A i \in 1..n : call[i].ts # t
    /\ LET named == IF kind = "listed" THEN {"plain"} ELSE {}
       IN  Begin([NoCall EXCEPT !.kind = kind, !.phase = "stamped", !.ts = t, !.covers = named, !.targets = named])
    /\ clock' = Max(clock, t)
    /\ UNCHANGED <<recent, under>>

DeleteStamps == IF RouterStamps THEN {8 * x + 4 : x \in 0..(clock \div 8)} ELSE {Next8(clock)}

\* A change of the counter that is newer than a delete stamped t is being logged. It has a delete under it
\* that is newer still, or it is added to what the delete would remove.
NewerIsLogged(t) ==
    \E i \in Calls : call[i].kind = "change" /\ InFlight(i) /\ call[i].ts > t /\ call[i].on < t

\* What a delete of these keys removes. A row that is newer than its stamp stays, and so does a counter with
\* a newer change that is being logged: an opening would add that change to the row it finds in the log.
Found(keys, t) ==
    {k \in keys : Live(row[k]) /\ row[k].ts < t /\ ~(k = "count" /\ NewerIsLogged(t))}

\* A delete that finds nothing ends at once.
BeginDelete(kind, t) ==
    /\ n < MaxCalls
    /\ ~OnItsWay
    /\ LET found == Found(Covered(kind), t)
       IN  IF found = {}
           THEN Begin([NoCall EXCEPT !.kind = kind, !.phase = "done"]) /\ UNCHANGED clock
           ELSE /\ Begin([NoCall EXCEPT !.kind = kind, !.phase = "stamped", !.ts = t,
                                        !.covers = found, !.targets = found, !.open = Undecided])
                /\ clock' = Max(clock, t)
    /\ UNCHANGED <<recent, under>>

\* The router stamps a range delete, above all that the leaf has then.
Above4(t) == IF 8 * (t \div 8) + 4 > t THEN 8 * (t \div 8) + 4 ELSE 8 * (t \div 8) + 12
Pin ==
    /\ OnTheWay
    /\ n < MaxCalls
    /\ Begin([NoCall EXCEPT !.kind = "range", !.phase = "pinned", !.ts = Above4(clock)])
    /\ UNCHANGED <<clock, recent, under>>

\* It arrives. It reports a newer counter that may hold what was there before.
Arrive(i) ==
    /\ call[i].phase = "pinned"
    /\ ~OnItsWay
    /\ LET t == call[i].ts
           found == Found(Keys, t)
           newer == Live(row["count"]) /\ ((row["count"].ts >= t /\ below < t) \/ NewerIsLogged(t))
       IN  /\ call' = [call EXCEPT ![i] = [@ EXCEPT !.phase = IF found = {} THEN "done" ELSE "stamped",
                                                   !.covers = found, !.targets = found, !.left = newer,
                                                   !.open = IF found = {} THEN {} ELSE Undecided]]
           /\ clock' = Max(clock, t)
    /\ UNCHANGED <<n, row, recent, under, known, wal, commits, ended, reopens, extra>>

\* The router deletes that counter with a call of its own, and not for a caller who has given up.
Follow(i) ==
    /\ call[i].phase = "done" /\ call[i].left /\ call[i].rest = 0
    /\ ~call[i].quit
    /\ n < MaxCalls
    /\ LET t == Next8(clock)
           found == Found({"count"}, t)
           later == {j \in 1..n : call[i].quit /\ j > call[i].at}
           c == IF found = {} THEN [NoCall EXCEPT !.kind = "delete", !.phase = "done"]
                ELSE [NoCall EXCEPT !.kind = "delete", !.phase = "stamped", !.ts = t, !.covers = found,
                                    !.targets = found, !.open = Undecided]
       IN  /\ n' = n + 1
           /\ call' = [call EXCEPT ![n + 1] = c, ![i].rest = n + 1]
           /\ ended' = ended \cup {<<j, n + 1>> : j \in Ended \ later} \cup {<<n + 1, j>> : j \in later}
           /\ clock' = IF found = {} THEN clock ELSE t
    /\ UNCHANGED <<row, recent, under, known, wal, commits, reopens, extra>>

\* The caller gives up, by a timeout.
GiveUp(i) ==
    /\ call[i].phase = "done" /\ Owed(i)
    /\ call' = [call EXCEPT ![i].quit = TRUE, ![i].at = n]
    /\ UNCHANGED <<n, clock, row, recent, under, known, wal, commits, ended, reopens, extra>>

---------------------------------------------------------------------------
\* Its record is stored, and it lands.

StoreRecord(i) ==
    /\ call[i].phase = "stamped"
    /\ call' = [call EXCEPT ![i].phase = "logged"]
    /\ wal' = Append(wal, i)
    /\ UNCHANGED <<n, clock, row, recent, under, known, commits, ended, reopens, extra>>


LandChange(i) ==
    /\ call[i].kind = "change" /\ call[i].phase = "logged"
    /\ LET c == call[i]
           was == row["count"]
           tomb == Settled(recent, "count", [ts |-> c.ts])
           base == IF Live(was) THEN was.shows ELSE c.read
           t == IF ~Live(was) \/ was.ts < c.ts THEN c.ts
                ELSE IF BeingLogged("count") = {} THEN Next8(Max(clock, was.ts)) ELSE was.ts
       IN  /\ IF was.deleted /\ was.ts > c.ts THEN UNCHANGED <<row, clock>>
              ELSE IF Hits(recent, "count", c.ts) # {}
                   THEN row' = [row EXCEPT !["count"] = Merge(@, tomb)] /\ UNCHANGED clock
                   ELSE /\ row' = [row EXCEPT !["count"] = [ts |-> t, deleted |-> FALSE, shows |-> base \cup {i}]]
                        /\ clock' = Max(clock, t)
           /\ call' = [call EXCEPT ![i].phase = "done"]
           /\ under' = IF c.on # 0 /\ under = c.on THEN 0 ELSE under
           /\ below' = IF Hits(recent, "count", c.ts) # {} THEN below
                       ELSE Under(was, recent, Max(below, c.on))
    /\ UNCHANGED <<n, recent, unsure, wal, commits, ended, reopens, extra>>

LandPut(i) ==
    /\ call[i].kind \in {"put", "sent"} /\ call[i].phase = "logged"
    /\ row' = [row EXCEPT !["plain"] = Merge(@, [ts |-> call[i].ts, deleted |-> FALSE, shows |-> {i}])]
    /\ call' = [call EXCEPT ![i].phase = "done"]
    /\ UNCHANGED <<n, clock, recent, under, known, wal, commits, ended, reopens, extra>>

LandDelete(i) ==
    /\ call[i].kind \in Deletes \cup {"listed"} /\ call[i].phase = "logged"
    /\ row' = [k \in Keys |-> IF k \in call[i].targets THEN Merge(row[k], Tomb(call[i].ts)) ELSE row[k]]
    /\ recent' = IF call[i].kind = "listed" THEN recent
                 ELSE recent \cup {[ts |-> call[i].ts, covers |-> call[i].covers]}
    /\ call' = [call EXCEPT ![i].phase = "done"]
    /\ UNCHANGED <<n, clock, under, known, wal, commits, ended, reopens, extra>>

LandPrepare(i) ==
    /\ call[i].kind = "batch" /\ call[i].phase = "logged"
    /\ call' = [call EXCEPT ![i].phase = "prepared"]
    /\ UNCHANGED <<n, clock, row, recent, under, known, wal, commits, ended, reopens, extra>>

\* A shard split hands the undecided batch to the new shard, which logs its prepare as well. Both
\* shards log to the same partitions, so this leaf reads that record too when it opens.
CopyPrepare(i) ==
    /\ Copies
    /\ call[i].kind = "batch" /\ call[i].phase = "prepared"
    /\ \A j \in 1..Len(wal) : wal[j] # i + MaxCalls
    /\ wal' = Append(wal, i + MaxCalls)
    /\ UNCHANGED <<n, call, clock, row, recent, under, known, commits, ended, reopens, extra>>

\* The batch is decided. A read that meets the prepare asks and shows the value from now on, so what
\* begins later comes after the batch.
Decide(i) ==
    /\ LateEnds
    /\ call[i].kind = "batch" /\ call[i].phase = "prepared"
    /\ call' = [call EXCEPT ![i].phase = "decided", ![i].end = IF EarlyCommits THEN Len(wal) ELSE 0]
    /\ UNCHANGED <<n, clock, row, recent, under, known, wal, commits, ended, reopens, extra>>

\* Its end arrives, or a delete that comes over it applies it first. Its change waits, as every
\* change does. If it lands above a delete that its prepare did not name, the row it leaves is logged with
\* the name of that delete. The leaf can stop before that record is stored, or be one of an older build that
\* writes none. An opening that holds every commit back is right all the same.
Commit(i) ==
    /\ call[i].kind = "batch" /\ call[i].phase = IF LateEnds THEN "decided" ELSE "prepared"
    /\ BeingLogged("count") = {}
    /\ \E stored \in IF EarlyCommits THEN {TRUE} ELSE BOOLEAN :
       LET was == row["count"]
           t == Max(clock, was.ts) + 1
           over == Under(was, recent, below)
           left == DeleteUnder(was, recent, under)
           logs == stored /\ over > call[i].on
           shows == was.shows \cup {i}
       IN  /\ row' = [k \in Keys |->
                        IF k = "count" THEN [ts |-> t, deleted |-> FALSE, shows |-> shows]
                        ELSE Merge(row[k], [ts |-> call[i].ts, deleted |-> FALSE, shows |-> {i}])]
           /\ clock' = t
           /\ under' = IF logs /\ left = over THEN 0 ELSE left
           /\ below' = over
           /\ wal' = IF logs THEN Append(wal, i + 2 * MaxCalls) ELSE wal
           /\ call' = [call EXCEPT ![i] =
                          IF logs THEN [@ EXCEPT !.phase = "done", !.sum = t, !.full = shows, !.over = over]
                          ELSE [@ EXCEPT !.phase = "done"]]
    /\ commits' = Append(commits, i)
    /\ UNCHANGED <<n, recent, unsure, ended, reopens, extra>>

---------------------------------------------------------------------------
\* The clock after an opening. With late records the leaf is on another silo, and knows what it finds stored.
Highest(s) == CHOOSE t \in s : \A u \in s : u <= t
ClockFound ==
    IF LateRecords
    THEN Highest({0} \cup {call[Logged(i)].ts : i \in 1..Len(wal)} \cup {snap.row[k].ts : k \in Keys})
    ELSE clock

\* A change whose append still hangs. Only one with a stamp that no later call can get.
IsLate(i) == LateRecords /\ call[i].kind = "change" /\ call[i].phase = "stamped" /\ call[i].ts % 8 = 6

\* The leaf stops at any moment and opens again. A call whose record is stored takes effect; one
\* without is gone, or is late.
Reopen ==
    /\ reopens < MaxReopens
    /\ reopens' = reopens + 1
    /\ \E way \in Ways :
          LET s == OpenedIn(way)
          IN  /\ row' = s.row
              /\ recent' = s.recent
              /\ under' = s.under
              /\ below' = s.below
              /\ unsure' = s.unsure
              /\ clock' = Max(ClockFound, s.row["count"].ts)
    /\ call' = [i \in Calls |->
                  CASE IsLate(i) -> [call[i] EXCEPT !.phase = "late", !.at = 1]
                    [] call[i].phase = "stamped" /\ ~IsLate(i) -> [call[i] EXCEPT !.phase = "lost"]
                    [] call[i].phase = "unseen" -> [call[i] EXCEPT !.phase = "done"]
                    [] call[i].phase = "logged" ->
                          [call[i] EXCEPT !.phase = IF call[i].kind = "batch" THEN "prepared" ELSE "done"]
                    [] OTHER -> call[i]]
    /\ UNCHANGED <<n, wal, commits, ended, extra>>

\* A late change lands in the log, and its caller has the answer. The leaf does not know of it before it opens
\* once more.
StoreLateRecord(i) ==
    /\ call[i].phase = "late"
    /\ call' = [call EXCEPT ![i].phase = "unseen"]
    /\ wal' = Append(wal, i)
    /\ UNCHANGED <<n, clock, row, recent, under, known, commits, ended, reopens, extra>>

\* A snapshot is stored. What it claims may lag behind its rows. It never claims a record that is
\* still on its way to them, nor the prepare of an undecided batch. It says up to where the leaf has taken
\* prepares in, and which of their batches its rows do not hold yet. It does not hold the remembered
\* deletes: what a range delete removed has its tombstone in the rows.
Absorbed(i) == call[i].phase = "done"
Reads(ranges) == {m \in 0..Len(wal) : \A j \in 1..m : IsRange(call[Logged(j)].kind) = ranges => Absorbed(Logged(j))}

Snapshot(keyed, ranged, settled) ==
    /\ snapshots < MaxSnapshots
    /\ snapshots' = snapshots + 1
    /\ snap' = [row |-> row, keyed |-> keyed, ranged |-> ranged, settled |-> settled,
                below |-> IF OldSnapshots THEN 0 ELSE below,
                unsure |-> IF OldSnapshots THEN clock ELSE unsure,
                taken |-> IF Batches /\ ~OldSnapshots THEN Len(wal) ELSE 0,
                open |-> IF Batches THEN NotApplied ELSE {}]
    /\ UNCHANGED <<n, call, clock, row, recent, under, known, wal, commits, ended, reopens, rereads>>

\* The running leaf reads a record again that its rows have absorbed.
Reread(i) ==
    /\ rereads < MaxRereads
    /\ rereads' = rereads + 1
    /\ \E j \in 1..Len(wal) : wal[j] = (IF call[i].kind = "batch" THEN i + 2 * MaxCalls ELSE i)
    /\ Absorbed(i)
    /\ LET s == [row |-> row, recent |-> recent, under |-> under, below |-> below, unsure |-> unsure,
                 held |-> NoneHeld, copies |-> {}, ranged |-> 0, was |-> 0, before |-> NoneBefore]
           r == IF call[i].kind = "change" THEN ReplayChange(s, i)
                ELSE IF call[i].kind = "batch" THEN ReplayRow(s, i)
                ELSE IF call[i].kind \in {"put", "sent"} THEN ReplayPut(s, i) ELSE ReplayDelete(s, i)
       IN  /\ row' = r.row
           /\ recent' = r.recent
           /\ under' = r.under
           /\ below' = r.below
           /\ clock' = Max(clock, r.row["count"].ts)
    /\ UNCHANGED <<n, call, unsure, wal, commits, ended, reopens, snap, snapshots>>

\* The leaf forgets a delete once no call can be older than it and still under way.
Forget ==
    /\ recent # {}
    /\ \A i \in Calls : InFlight(i) => \A d \in recent : call[i].ts > d.ts
    /\ recent' = {}
    /\ UNCHANGED <<n, call, clock, row, under, known, wal, commits, ended, reopens, extra>>

Stutter == UNCHANGED vars

Next ==
    \/ BeginChange
    \/ BeginPut
    \/ BeginBatch
    \/ \E kind \in Deletes, t \in DeleteStamps : BeginDelete(kind, t)
    \/ Pin
    \/ \E i \in Calls : Arrive(i)
    \/ \E i \in Calls : Follow(i)
    \/ \E i \in Calls : GiveUp(i)
    \/ \E kind \in {"sent", "listed"}, x \in 0..(clock \div 8) : FromElsewhere(kind, 8 * x + 2)
    \/ \E i \in Calls : StoreRecord(i)
    \/ \E i \in Calls : LandChange(i)
    \/ \E i \in Calls : LandPut(i)
    \/ \E i \in Calls : LandDelete(i)
    \/ \E i \in Calls : LandPrepare(i)
    \/ \E i \in Calls : CopyPrepare(i)
    \/ \E i \in Calls : Decide(i)
    \/ \E i \in Calls : Commit(i)
    \/ Reopen
    \/ \E i \in Calls : StoreLateRecord(i)
    \/ \E k \in Reads(FALSE), r \in Reads(TRUE), s \in 0..Len(commits) : Snapshot(k, r, s)
    \/ \E i \in Calls : Reread(i)
    \/ Forget
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
