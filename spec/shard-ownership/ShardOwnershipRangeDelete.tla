---- MODULE ShardOwnershipRangeDelete ----
EXTENDS Naturals

\* A range delete, client writes and tombstone compaction while a slot moves twice.
\*
\* A split or a fold moves the slot from shard 1 to shard 2, and a split moves it on
\* from shard 2 to shard 3, possibly before the first migration has finished. The model
\* checks the rules that keep a range delete, and what is written after it, right:
\*   Routing.    No shard refuses a range delete, so the delete checks the map itself
\*               after each pass and walks the new owner of a slot that moved (#6962).
\*               Every pass uses the one stamp the delete took when it began.
\*   Freeze.     A frozen slot's source may take the delete after the last copy. The
\*               delete then waits for the map to move and walks the new owner (#6963).
\*   Mirror.     In a fold a delete by key also reaches the copy on the survivor before it
\*               returns, because a scan reads both shards. A fold that is given up seals
\*               the slot on the survivor, which hides the copies it leaves (#6981).
\*   Repair.     In a fold both shards are in the map, so the delete also tombstones the
\*               copy on the survivor, which then refuses imports. Before the map moves,
\*               the fold gives the survivor back what was written since (#6976).
\*   Compaction. A shard keeps its tombstones until the migration that feeds it has
\*               finished, because the finish sends every row again (#6974).
\*   Restart.    A survivor's leaf that restarts before the map moves keeps the rows it
\*               was given, once the fold has noted itself on the map (#6978).
\*   Shared log. The shards log to the same partitions, so a leaf also reads another shard's
\*               record of the delete. It removes with it only what it knows from another
\*               shard's records alone, never what its own shard has logged, a copy included.
\*   One stamp.  A shard that has no prepare of a batch gets the value with the batch's end. If
\*               nobody knows the stamp of the prepare, the slot's owner stores the value first
\*               and answers with the stamp it took. Every other shard gets the value with that
\*               stamp, as a copy (#7066).
\*
\* One key and one range delete. Stamps come from one counter, but for one write that may come
\* after the delete and still get a stamp below it, from a silo whose clock is behind.
CONSTANTS
    MaxStamp, \* how many writes and deletes there are, the first write included
    Batches   \* 1: one of the writes is an atomic batch that another cluster has sent, 2: one is a
              \* batch whose end brings the value and no stamp, beside splits only, 0: none

Shards == 1..3
Migrations == {1, 2} \* migration m moves the slot from shard m to shard m + 1

VARIABLES
    fold,     \* the first migration is a fold: shard 2 was in the map from the start
    phase,    \* each migration's step
    veil,     \* a fold was given up, and shard 2 holds the slot sealed
    owner,    \* the shard the map gives the slot to
    row,      \* each shard's row of the key
    said,     \* the newest record of the key each shard has logged, but for the range delete
    foreign,  \* the shards whose leaf knows its row only from another shard's records
    logged,   \* the shards that have logged the range delete
    last,     \* the newest stamp issued
    batch,    \* that batch: its step, its stamp, whether it is a value or a delete, and the shards that
              \* have its prepare and have not settled it, with what it will count as there. Of a batch
              \* whose end brings the value: the shard that gets that next ("value"), or that has stored
              \* it first ("own")
    latest,   \* the newest client write: its stamp, whether it is a value, and when it came
    del,      \* the range delete: "idle", "walking", "done" or "failed"
    stamp,    \* its one stamp
    began,    \* ghost: the migrations' state when the delete began, if none was running;
    view,     \* the owner by the map it walks by
    walk,     \* the shards this pass has still to visit
    sealedBy, \* the shards that found the key in a slot they had frozen
    pass,     \* the live rows this pass deleted
    apart,    \* and those deleted in a frozen slot, which are reported apart
    carried,  \* the ones reported apart by the pass before
    total     \* the number of keys the delete reports

migration == <<fold, phase, veil, owner>>
records == <<said, foreign, logged>>
deletion == <<del, stamp, began, view, walk, sealedBy, pass, apart, carried, total>>
vars == <<migration, row, records, last, batch, latest, deletion>>

\* A copy is a row that a migration brought.
None == [at |-> 0, live |-> FALSE, copy |-> FALSE]
Rows == [at : 0..MaxStamp, live : BOOLEAN, copy : BOOLEAN]

Phases == {"none", "shadow", "frozen", "copied", "reclaimed", "repaired", "moved", "done"}

\* A migration in progress has frozen the slot on shard s. The source reports it to a range
\* delete until the migration finishes.
Frozen(s) == s \in Migrations /\ phase[s] \notin {"none", "shadow", "done"}

\* Shard s refuses calls by key for the slot, and its rows of it are in no scan.
Sealed(s) == Frozen(s) \/ (s \in Migrations /\ phase[s] = "done") \/ (s = 2 /\ veil)
Serving == ~Sealed(owner)
Visible(s) == row[s].live
Max2(a, b) == IF a >= b THEN a ELSE b

\* The shards in a map that gives the slot to shard o. A split's new shard enters the map
\* with its first slot, and a fold's donor leaves it with its last.
InMap(o) ==
    CASE o = 1 -> IF fold THEN {1, 2} ELSE {1}
      [] o = 2 -> IF fold THEN {2} ELSE {1, 2}
      [] o = 3 -> IF fold THEN {2, 3} ELSE {1, 2, 3}

\* The live rows a scan finds. It goes by the map and merges the shards in it by stamp.
Shown == {s \in InMap(owner) : ~Sealed(s) /\ row[s].live}

\* What shard s holds after a migration has sent it row r. A row that s wrote itself is
\* newer than anything the source can send, so s keeps it whatever the stamps say.
Import(s, r) ==
    LET mine == IF s \in foreign /\ ~row[s].live THEN None ELSE row[s]
    IN  IF r.at = 0 \/ (mine.at # 0 /\ ~mine.copy /\ ~Sealed(s)) \/ r.at <= mine.at
        THEN row[s]
        ELSE [r EXCEPT !.copy = TRUE]

\* A shard logs every row it stores. The row is its own from then on.
Changed == {s \in Shards : row'[s] # row[s] /\ row'[s].at # 0}
Logs ==
    /\ said' = [s \in Shards |-> IF s \in Changed THEN row'[s] ELSE said[s]]
    /\ foreign' = foreign \ Changed
    /\ UNCHANGED logged

TypeOK ==
    /\ fold \in BOOLEAN
    /\ phase \in [Migrations -> Phases]
    /\ veil \in BOOLEAN
    /\ owner \in Shards
    /\ row \in [Shards -> Rows]
    /\ said \in [Shards -> Rows]
    /\ foreign \subseteq Shards
    /\ logged \subseteq Shards
    /\ last \in 0..MaxStamp
    /\ batch \in [step : {"none", "prepared", "late", "committed"}, at : 0..MaxStamp, live : BOOLEAN,
                  open : [Shards -> {"none", "own", "copy", "value"}]]
    /\ latest \in [at : 0..MaxStamp, live : BOOLEAN, when : {"before", "during", "after"}]
    /\ del \in {"idle", "walking", "done", "failed"}
    /\ stamp \in 0..MaxStamp
    /\ began \in {<<>>} \cup ([Migrations -> {"none", "done"}] \X BOOLEAN)
    /\ view \in Shards
    /\ walk \subseteq Shards
    /\ sealedBy \subseteq Shards
    /\ pass \in 0..3
    /\ apart \in 0..3
    /\ carried \in 0..3
    /\ total \in 0..9

\* A batch whose value has been stored and has not reached every shard yet. It is not answered, and
\* whether a read finds it is open.
Arriving == Batches = 2 /\ batch.step \in {"prepared", "late"} /\ batch.at # 0

\* A batch whose value was stored after the newest client write, and was gone where the slot is by the time
\* the batch was answered: the range delete had removed it there. Until that delete has reached every shard,
\* another one may still show the value.
GoneBeforeItsAnswer == Batches = 2 /\ batch.at > latest.at
Current(s) ==
    \/ row[s].at = latest.at
    \/ row[s].at = batch.at /\ (Arriving \/ (GoneBeforeItsAnswer /\ del # "done"))

\* An older value never comes back: what the owner shows is the newest client write.
NoOldValue == Serving /\ Visible(owner) => Current(owner)

\* Nor does a scan show one, a deleted key included. While the range delete runs, the donor
\* may have deleted the key and the survivor not yet, so a scan may still show the copy. And while a fold
\* runs, the survivor may show the value of a batch over which it has refused a newer delete, or a key
\* that a batch has deleted on the donor and not yet here: a known limit (#7069).
UnderABatch ==
    /\ fold /\ owner = 1 /\ row[2].live /\ row[2].at < row[1].at
    /\ row[2].at = batch.at \/ (row[1].at = batch.at /\ ~batch.live)
ScanShowsNoOldValue ==
    Serving /\ del # "walking" /\ ~UnderABatch => \A s \in Shown :
        (\A other \in Shown : row[other].at <= row[s].at) => Current(s)

\* An acknowledged write is there, unless the range delete may have come after it.
WriteKept ==
    Serving /\ latest.live /\ (del = "idle" \/ latest.when = "after") => Visible(owner)

\* A slot that has moved never goes back to a shard that has given it away.
SlotStaysMoved == \A m \in Migrations : phase[m] \in {"moved", "done"} => owner > m

\* Once the delete is acknowledged, a key written before it is gone for good, by key and
\* from every scan, but for that limit.
DeletedKeyGone ==
    Serving /\ del = "done" /\ latest.when = "before" /\ ~Arriving =>
        ~Visible(owner) /\ (Shown = {} \/ UnderABatch)

\* A key that nobody else wrote or deleted meanwhile is counted once, if it was there.
\* That holds if no migration touched the slot while the delete ran, or only a split that
\* has not finished. Otherwise the count may be wrong for the keys that move (#6984). The value of a batch's
\* end counts as such a key: it can come to the new owner while the slot moves.
Undisturbed == began = <<phase, veil>> \/ (~fold /\ phase[1] # "done" /\ phase[2] = "none")
CountedOnce ==
    del = "done" /\ latest.when = "before" /\ Undisturbed /\ ~(Batches = 2 /\ batch.at >= latest.at) =>
        total = IF latest.live THEN 1 ELSE 0

\* The delete ends, however the slot moves.
DeleteSettles == del = "walking" ~> del # "walking"

Init ==
    /\ fold \in IF Batches = 2 THEN {FALSE} ELSE BOOLEAN
    /\ phase = [m \in Migrations |-> "none"]
    /\ veil = FALSE
    /\ owner = 1
    /\ row = [s \in Shards |-> IF s = 1 THEN [at |-> 1, live |-> TRUE, copy |-> FALSE] ELSE None]
    /\ said = row
    /\ foreign = {}
    /\ logged = {}
    /\ last = 1
    /\ batch = [step |-> "none", at |-> 0, live |-> FALSE, open |-> [s \in Shards |-> "none"]]
    /\ latest = [at |-> 1, live |-> TRUE, when |-> "before"]
    /\ del = "idle"
    /\ stamp = 0
    /\ began = <<>>
    /\ view = 1
    /\ walk = {}
    /\ sealedBy = {}
    /\ pass = 0
    /\ apart = 0
    /\ carried = 0
    /\ total = 0

---------------------------------------------------------------------------
\* The migrations.

Step(m, from, to) ==
    /\ phase[m] = from
    /\ phase' = [phase EXCEPT ![m] = to]
    /\ UNCHANGED fold

\* The source starts sending, and passes on the open prepares it has. The second migration starts once
\* shard 2 owns the slot.
Begin(m) ==
    /\ owner = m
    /\ Step(m, "none", "shadow")
    /\ batch' = [batch EXCEPT !.open[m + 1] = IF Batches = 1 /\ batch.open[m] # "none" THEN "copy" ELSE @]
    /\ UNCHANGED <<records, veil, owner, row, last, latest, deletion>>

\* A drain, or the forwarding of one write, copies the row while the source still serves.
Copy(m) ==
    /\ phase[m] = "shadow"
    /\ row' = [row EXCEPT ![m + 1] = Import(m + 1, row[m])]
    /\ Logs
    /\ UNCHANGED <<migration, last, batch, latest, deletion>>

\* A fold backs out before its freeze. It leaves its copies, and may start again.
GiveUp ==
    /\ fold
    /\ Step(1, "shadow", "none")
    /\ veil' = TRUE
    /\ UNCHANGED <<records, owner, row, last, batch, latest, deletion>>

Freeze(m) ==
    /\ Step(m, "shadow", "frozen")
    /\ UNCHANGED <<records, veil, owner, row, last, batch, latest, deletion>>

\* Nothing by key can change the row on the source now. A range delete still can.
LastCopy(m) ==
    /\ Step(m, "frozen", "copied")
    /\ row' = [row EXCEPT ![m + 1] = Import(m + 1, row[m])]
    /\ Logs
    /\ UNCHANGED <<veil, owner, last, batch, latest, deletion>>

\* The survivor may serve the slot now. A row it held behind the seal is removed first if
\* the donor has none: the donor's delete was compacted in the meantime.
Reclaim ==
    /\ fold
    /\ Step(1, "copied", "reclaimed")
    /\ veil' = FALSE
    /\ row' = IF veil /\ row[2].live /\ row[1].at = 0
              THEN [row EXCEPT ![2] = [@ EXCEPT !.live = FALSE, !.copy = TRUE]]
              ELSE row
    /\ Logs
    /\ UNCHANGED <<owner, last, batch, latest, deletion>>

\* The fold compares the survivor's rows with the donor's, by stamp, and gives back what the survivor
\* has refused: over its own tombstone, or over what a batch has put in its place since (#7071). A
\* newer delete is given back like a newer value (#7069). A live row of the survivor's own stays.
GivenBack(r) ==
    IF r[2].at # 0 /\ (r[2].copy \/ ~r[2].live) /\ r[1].at > r[2].at
    THEN [r EXCEPT ![2] = [r[1] EXCEPT !.copy = TRUE]]
    ELSE r
Repair ==
    /\ fold
    /\ Step(1, "reclaimed", "repaired")
    /\ row' = GivenBack(row)
    /\ Logs
    /\ UNCHANGED <<veil, owner, last, batch, latest, deletion>>

\* The coordinator stops after the map has changed and before it has noted that, and starts its swap over.
\* It sees that the map has changed, and does nothing more: the new owner has taken writes, and may have
\* handed the slot on (#7067).
SwapAgain(m) ==
    /\ phase[m] = "moved"
    /\ UNCHANGED vars

\* The map gives the slot to the new owner.
Move(m) ==
    /\ Step(m, IF m = 1 /\ fold THEN "repaired" ELSE "copied", "moved")
    /\ owner' = m + 1
    /\ UNCHANGED <<records, veil, row, last, batch, latest, deletion>>

\* The source sends every row once more. A receiver that is giving the slot away itself,
\* or has done so, passes a tombstone on and nothing else, and only if it has taken it: a row it
\* wrote itself is newer, whatever the stamps say, also in a slot it has given away since (#7067).
\* If the tombstone does not get there, the source sends every row again. Where the receiver passes
\* nothing on, that changes nothing. A fold's donor is then cleared.
ImportLate(s, r) == IF row[s].at # 0 /\ ~row[s].copy /\ s \notin foreign THEN row[s] ELSE Import(s, r)
Finish(m, whole) ==
    /\ phase[m] = "moved"
    /\ whole \/ (m = 1 /\ phase[2] # "none")
    /\ phase' = [phase EXCEPT ![m] = IF whole THEN "done" ELSE @]
    /\ UNCHANGED fold
    /\ LET now == ImportLate(m + 1, row[m])
           taken == now.at = row[m].at /\ now.live = row[m].live
           passedOn == m = 1 /\ phase[2] # "none" /\ row[1].at # 0 /\ ~row[1].live /\ taken
       IN row' = [s \in Shards |->
              CASE s = m + 1 -> now
                [] s = 3 /\ passedOn /\ whole -> Import(3, row[1])
                [] s = 1 /\ m = 1 /\ fold /\ whole -> None
                [] OTHER -> row[s]]
    /\ Logs
    /\ UNCHANGED <<veil, owner, last, batch, latest, deletion>>

\* A leaf of the survivor restarts. Its log gives it the rows the map assigns to its
\* shard. The copies are among them only once the fold has noted itself, which it does
\* before the freeze. A split's new shard is not in the map, and keeps them by itself. The
\* prepare of a batch is lost with them, and the commit then stores nothing there.
SurvivorRestarts ==
    /\ fold
    /\ owner = 1
    /\ LET forgets == phase[1] \in {"none", "shadow"}
       IN  /\ row' = [row EXCEPT ![2] = IF forgets THEN None ELSE @]
           /\ batch' = [batch EXCEPT !.open[2] = IF forgets THEN "none" ELSE @]
    /\ UNCHANGED <<records, migration, last, latest, deletion>>

\* A leaf that serves the slot reads the log, when it opens or while it runs. If its shard has
\* logged nothing for the key, it knows it from the other shards' records alone.
Newest(rs) == CHOOSE r \in rs : \A x \in rs : x.at <= r.at
ReadsOldRecords(s) ==
    /\ s = owner
    /\ row[s].at = 0 /\ said[s].at = 0
    /\ \E x \in Shards : said[x].at # 0
    /\ LET r == Newest({said[x] : x \in Shards})
       IN  row' = [row EXCEPT ![s] = IF logged \ {s} # {} /\ r.at < stamp
                                     THEN [at |-> stamp, live |-> FALSE, copy |-> r.copy] ELSE r]
    /\ foreign' = foreign \cup {s}
    /\ UNCHANGED <<migration, said, logged, last, batch, latest, deletion>>

\* A leaf that runs reads another shard's record of the range delete.
ReadsTheDelete(s) ==
    /\ logged \ {s} # {}
    /\ row[s].at # 0
    /\ row[s].at < stamp
    /\ s \in foreign
    /\ row' = [row EXCEPT ![s] = [at |-> stamp, live |-> FALSE, copy |-> row[s].copy]]
    /\ UNCHANGED <<migration, records, last, batch, latest, deletion>>

---------------------------------------------------------------------------
\* Clients and compaction.

\* A client writes or deletes the key at its owner. While a migration copies, the call also
\* sends the row to the new shard. It may fail to get there, and the last copy brings it. A
\* fold's delete is acknowledged only once it has, because scans read the survivor. A
\* split's new shard is not in the map, and no scan reads it. The write comes after the range
\* delete if that has ended, or if the client could already see that it had removed the key. It may
\* get the stamp just below the delete, if the leaf has seen neither that nor anything newer. Before
\* a fold has moved the slot no other shard may have either. Not after a batch that committed below
\* the delete: whoever sees it gone has seen the delete.
Unseen == \/ \A s \in Shards : row[s].at < stamp - 1
          \/ /\ fold => owner = 2
             /\ row[owner].at < stamp - 1
             /\ owner = 2 => row[3].at < stamp - 1
Behind ==
    IF /\ del # "idle" /\ latest.at < stamp - 1 /\ Unseen /\ batch.at # stamp - 1
       /\ ~(latest.at = batch.at /\ latest.when = "during")
    THEN {stamp - 1} ELSE {}
Write(v, sent, at) ==
    /\ Serving
    /\ at \in Behind \cup {last + 1}
    /\ at <= MaxStamp
    /\ last' = Max2(last, at)
    /\ LET new == [at |-> at, live |-> v, copy |-> FALSE]
           copying == owner \in Migrations /\ phase[owner] = "shadow"
           mirrored == copying /\ (sent \/ (~v /\ fold /\ owner = 1))
       IN row' = [s \in Shards |->
              CASE s = owner -> new
                [] s = owner + 1 /\ mirrored -> Import(s, new)
                [] OTHER -> row[s]]
    /\ latest' = [at |-> at, live |-> v, when |->
           IF del = "idle" THEN "before"
           ELSE IF \/ del # "walking"
                   \/ latest.when = "after"
                   \/ latest.live /\ ~Visible(owner)
                THEN "after"
                ELSE "during"]
    /\ Logs
    /\ UNCHANGED <<migration, batch, deletion>>

\* A batch of another cluster is prepared at its owner with the stamp it had there. While a
\* migration copies, the owner passes the prepare on, and there the value will count as a copy:
\* it has the same stamp on both shards, so what the source does with the key later goes first.
Prepare(v) ==
    /\ Batches = 1
    /\ batch.step = "none"
    /\ Serving
    /\ last < MaxStamp
    /\ last' = last + 1
    /\ LET copying == owner \in Migrations /\ phase[owner] = "shadow"
       IN batch' = [step |-> "prepared", at |-> last + 1, live |-> v, open |-> [s \in Shards |->
              CASE s = owner -> "own"
                [] s = owner + 1 /\ copying -> "copy"
                [] OTHER -> "none"]]
    /\ UNCHANGED <<migration, row, records, latest, deletion>>

\* It commits at the owner, and each other shard with the prepare stores the value later. A
\* newer row stays.
Settle(s) ==
    /\ Batches = 1
    /\ batch.open[s] # "none"
    /\ batch.step = "prepared" => s = owner /\ Serving
    /\ LET new == [at |-> batch.at, live |-> batch.live, copy |-> batch.open[s] = "copy"]
       IN  row' = IF row[s].at < batch.at THEN [row EXCEPT ![s] = new] ELSE row
    /\ batch' = [batch EXCEPT !.step = "committed", !.open[s] = "none"]
    /\ latest' = IF batch.step = "prepared" /\ latest.at < batch.at
                 THEN [at |-> batch.at, live |-> batch.live, when |-> IF del = "idle" THEN "before" ELSE "during"]
                 ELSE latest
    /\ Logs
    /\ UNCHANGED <<migration, last, deletion>>

\* A batch is decided for whose key no shard has the prepare. Its end brings the value, and the shard
\* that the map gives the slot to gets it first. "late": the range delete had ended by then.
EndComes ==
    /\ Batches = 2
    /\ batch.step = "none"
    /\ batch' = [step |-> IF del \in {"done", "failed"} THEN "late" ELSE "prepared", at |-> 0, live |-> TRUE,
                  open |-> [s \in Shards |-> IF s = owner THEN "value" ELSE "none"]]
    /\ UNCHANGED <<migration, row, records, last, latest, deletion>>

\* It stores the value with a stamp of its own, also if it has frozen the slot or given it away. Like a
\* client's write, a late one may get the stamp just below the range delete, but not on a shard that has
\* logged the delete: that has moved its clock.
EndStored(s, at) ==
    /\ batch.open[s] = "value"
    /\ batch.at = 0
    /\ LET unseen == batch.step = "late" /\ s \notin logged /\ row[s].at < stamp - 1 /\ latest.at < stamp - 1
       IN  at \in (IF unseen THEN {stamp - 1} ELSE {}) \cup {last + 1}
    /\ at <= MaxStamp
    /\ last' = Max2(last, at)
    /\ row' = [row EXCEPT ![s] = [at |-> at, live |-> TRUE, copy |-> FALSE]]
    /\ batch' = [batch EXCEPT !.at = at, !.open[s] = "own"]
    /\ Logs
    /\ UNCHANGED <<migration, latest, deletion>>

\* It answers with that stamp and says where the slot goes or has gone. The shard there gets the value
\* with the same stamp, as a copy, and answers in turn. There the stamps decide, also over a row that the
\* shard wrote itself: the batch is not answered yet, so it may count as before or after that write, but on
\* every shard alike. And a row that the shard knows only from another shard's records becomes its own.
\* After the last one the batch is answered. It is the newest write then, unless a newer one is there or the
\* range delete has removed the value, also if that tombstone has been compacted since.
EndPassedOn(s) ==
    /\ batch.open[s] # "none"
    /\ Arriving
    /\ LET goesOn == s \in Migrations /\ phase[s] # "none"
           value == [at |-> batch.at, live |-> TRUE, copy |-> TRUE]
           known == s + 1 \in foreign /\ (~row[s + 1].live \/ row[s + 1].at = batch.at)
           takes == goesOn /\ (batch.at > row[s + 1].at \/ known)
           there == row[IF Serving THEN owner ELSE s].at
           gone == there > batch.at \/ (there = 0 /\ del # "idle" /\ batch.at < stamp)
           newest == latest.at < batch.at /\ ~gone
       IN  /\ row' = IF takes THEN [row EXCEPT ![s + 1] = value] ELSE row
           /\ said' = IF takes THEN [said EXCEPT ![s + 1] = value] ELSE said
           /\ foreign' = IF takes THEN foreign \ {s + 1} ELSE foreign
           /\ batch' = [batch EXCEPT !.open = [x \in Shards |-> IF goesOn /\ x = s + 1 THEN "value" ELSE "none"],
                                     !.step = IF goesOn THEN @ ELSE "committed"]
           /\ latest' = IF goesOn \/ ~newest THEN latest
                        ELSE [at |-> batch.at, live |-> TRUE, when |->
                                 IF del = "idle" THEN "before" ELSE IF batch.step = "late" THEN "after" ELSE "during"]
    /\ UNCHANGED <<migration, logged, last, deletion>>

\* The migration into shard s has begun its last copy and not finished.
Receiving(s) == s # 1 /\ phase[s - 1] \in {"frozen", "copied", "reclaimed", "repaired", "moved"}

\* Compaction removes an old tombstone of a shard that is neither receiving nor giving
\* the slot, and never beside the range delete.
Compact ==
    /\ Serving
    /\ row[owner].at # 0
    /\ ~row[owner].live
    /\ ~Receiving(owner)
    /\ owner \in Migrations => phase[owner] = "none"
    /\ del # "walking"
    /\ \A s \in Shards : batch.open[s] = "none"
    /\ row' = [row EXCEPT ![owner] = None]
    /\ UNCHANGED <<records, migration, last, batch, latest, deletion>>

---------------------------------------------------------------------------
\* The range delete.

\* It checks the map and stamps itself above everything written so far, with one stamp left free
\* below it. The slot may move before the first walk.
DeleteStarts ==
    /\ del = "idle"
    /\ last + 1 < MaxStamp
    /\ last' = last + 2
    /\ stamp' = last + 2
    /\ began' = IF \A m \in Migrations : phase[m] \in {"none", "done"} THEN <<phase, veil>> ELSE <<>>
    /\ del' = "walking"
    /\ view' = owner
    /\ walk' = InMap(view')
    /\ UNCHANGED <<migration, row, records, batch, latest, sealedBy, pass, apart, carried, total>>

\* One shard deletes what it holds, frozen or not, and leaves a row newer than the stamp.
\* A fold's donor then sends the tombstone it holds to the survivor, in a second step. If that
\* fails, the walk is repeated: it finds no live row, and still sends the tombstone.
Walk(s, sent) ==
    /\ del = "walking"
    /\ s \in walk
    /\ LET hit == row[s].live /\ row[s].at < stamp
           mine == IF hit THEN [at |-> stamp, live |-> FALSE, copy |-> FALSE] ELSE row[s]
           mirrors == s = 1 /\ fold /\ phase[1] = "shadow" /\ mine.at # 0 /\ ~mine.live
       IN /\ sent \/ mirrors
          /\ walk' = IF sent THEN walk \ {s} ELSE walk
          /\ row' = [x \in Shards |->
                CASE x = s -> mine
                  [] x = 2 /\ mirrors /\ sent -> Import(2, mine)
                  [] OTHER -> row[x]]
          /\ pass' = IF hit /\ ~Sealed(s) THEN pass + 1 ELSE pass
          /\ apart' = IF hit /\ Frozen(s) /\ s = view THEN apart + 1 ELSE apart
    /\ sealedBy' = IF Frozen(s) /\ row[s].at # 0 THEN sealedBy \cup {s} ELSE sealedBy
    /\ logged' = logged \cup {s}
    /\ foreign' = foreign \ Changed
    /\ said' = [said EXCEPT ![2] = IF s = 1 /\ row'[2] # row[2] THEN row'[2] ELSE @]
    /\ UNCHANGED <<migration, last, batch, latest, del, stamp, began, view, carried, total>>

\* Every shard of the pass has been walked. The delete waits while a slot that was reported
\* frozen still belongs to the shard that reported it. It then walks the owner of a slot
\* that has moved, or is done.
PassEnds ==
    /\ del = "walking"
    /\ walk = {}
    /\ owner \notin sealedBy
    /\ total' = total + Max2(pass, carried)
    /\ carried' = apart
    /\ pass' = 0
    /\ apart' = 0
    /\ sealedBy' = {}
    /\ IF owner # view
       THEN view' = owner /\ walk' = {owner} /\ UNCHANGED <<del, stamp>>
       ELSE del' = "done" /\ UNCHANGED <<view, walk, stamp>>
    /\ UNCHANGED <<migration, row, records, last, batch, latest, began>>

\* The slots kept moving for too long: the delete fails, and says so.
DeleteFails ==
    /\ del = "walking"
    /\ walk = {}
    /\ owner \in sealedBy \/ owner # view
    /\ del' = "failed"
    /\ UNCHANGED <<migration, row, records, last, batch, latest, stamp, began, view, walk>>
    /\ UNCHANGED <<sealedBy, pass, apart, carried, total>>

Stutter == UNCHANGED vars

Next ==
    \/ \E m \in Migrations : Begin(m)
    \/ \E m \in Migrations : Copy(m)
    \/ GiveUp
    \/ \E m \in Migrations : Freeze(m)
    \/ \E m \in Migrations : LastCopy(m)
    \/ Reclaim
    \/ Repair
    \/ \E m \in Migrations : SwapAgain(m)
    \/ \E m \in Migrations : Move(m)
    \/ \E m \in Migrations, whole \in BOOLEAN : Finish(m, whole)
    \/ SurvivorRestarts
    \/ \E s \in Shards : ReadsOldRecords(s)
    \/ \E s \in Shards : ReadsTheDelete(s)
    \/ \E v, sent \in BOOLEAN, at \in 1..MaxStamp : Write(v, sent, at)
    \/ \E v \in BOOLEAN : Prepare(v)
    \/ \E s \in Shards : Settle(s)
    \/ EndComes
    \/ \E s \in Shards, at \in 1..MaxStamp : EndStored(s, at)
    \/ \E s \in Shards : EndPassedOn(s)
    \/ Compact
    \/ DeleteStarts
    \/ \E s \in Shards, sent \in BOOLEAN : Walk(s, sent)
    \/ PassEnds
    \/ DeleteFails
    \/ Stutter

\* A migration that has frozen the slot goes on to move it, and the delete goes on walking.
\* Nothing forces a migration to begin, to freeze or to finish, or the delete to fail.
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A m \in Migrations : WF_vars(LastCopy(m)) /\ WF_vars(Move(m))
    /\ WF_vars(Reclaim)
    /\ WF_vars(Repair)
    /\ \A s \in Shards : WF_vars(Walk(s, TRUE))
    /\ WF_vars(PassEnds)
====
