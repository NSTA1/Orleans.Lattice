---- MODULE OfflineSnapshot ----
EXTENDS Naturals

\* An offline snapshot beside an atomic batch (#7108, #7111).
\*
\* An offline snapshot locks every shard and then copies them one after the other. The lock refuses
\* calls that come later. It does not stop what is under way: a batch gets its outcome from the
\* registry, a leaf goes on dividing, and a leaf that is loaded again settles its batches by itself.
\* The copy must still hold the batch whole or not at all, and the newest row of every key.
\*
\* Four rules make that so.
\*   One answer. Once all shards are locked, the snapshot asks which open batches have committed, and
\*          copies every shard by that answer. It waits until all are decided, so that a leaf that is
\*          loaded later comes to the same result. And before it asks, every prepared write that a
\*          shard has let in must have landed: a batch that nobody saw is not waited for. A call can
\*          also fail while its leaf still works. Such a write can land later and is no harm: the batch
\*          commits only when every shard has confirmed, and a locked shard refuses the repeat.
\*   Prepares first. A division leaves a prepared value on the old leaf when its row moves. So the copy
\*          reads the prepares of each leaf before its rows, and counts a committed one as a row.
\*   Deletes too. A page of rows does not show deletes. So the copy asks for them where one can be newer
\*          than what it has: the leaf before, while that one is dividing into this one, and the leaf
\*          that owns the key of a prepare found earlier. That holds for a prepare that was outdated
\*          when it was read as well: its leaf shows it again once the newer row has moved away.
\*   Read again. A leaf can begin to divide between two calls. It names its new leaf before a row moves,
\*          and narrows its range at the end, so the copy compares both.
\*
\* Two shards and a batch with one key on each. The first key has a single leaf. The leaf of the second
\* one can divide, and its new leaf again.
\*
\* See RefinementOfflineSnapshot.md.
CONSTANTS MaxLoads

Leaves == {"old", "new", "newest"}   \* of the second key, in the order of the chain
Donors == {"old", "new"}
Shards == {"first", "second"}
Behind(l) == IF l = "old" THEN "new" ELSE "newest"
None == "none"

VARIABLES
    \* fixed at the start
    delB,     \* the batch deletes the second key
    delL,     \* the later write is a delete
    \* the clients and the batch. Versions of the second key: 1 before, 2 the batch's, 3 written later
    dec,      \* the batch: "open", "committed" or "aborted"
    must,     \* it committed before the lock
    sent,     \* the prepared write of the second key is let in and has not landed
    plain,    \* the first key's prepare: "none", "sent", "held" or "gone"
    calls,    \* the call to each shard: "none", "running", "failed" or "ended"
    prow,     \* the first key's row: 1 before the batch, 2 its value
    holds,    \* the leaves that hold the second key's prepare
    rows,     \* the version that each leaf has as a row, or 0
    wrote,    \* the second key was written or deleted after the prepare
    phase,    \* a division: "whole", "naming" from when the leaf names its new one, "ended"
    loads,    \* how often a leaf was loaded again
    \* the snapshot
    locked,   \* the snapshot has locked the shards
    pc,       \* "start", "locked", "collected" or "copying"
    seen,     \* it has seen the batch open
    ans,      \* its one answer: the batch has committed
    todo,     \* the shard it copies: "plain" or "moving", then "none"
    copyP,    \* what it has copied of the first key, or 0
    copyM,    \* what it has copied of the second key, or 0
    at,       \* the leaf it reads
    stage,    \* what it does there
    earlier,  \* the leaf before, if that one was dividing into this one
    early,    \* an earlier leaf had a prepare of the key
    known,    \* the leaf before had one
    found,    \* it has found a prepare that counts
    dels,     \* the newest delete it was told of
    ents,     \* the rows it has taken
    pg        \* the page it was given: the row it shows, the next leaf, and whether the range excludes the key

world == <<delB, delL>>
batch == <<dec, must, sent, plain, calls, prow, holds, wrote>>
walk == <<at, stage, earlier, early, known, found, dels, ents, pg>>
answer == <<pc, seen, ans>>
copy == <<todo, copyP, copyM>>
vars == <<world, batch, rows, phase, loads, locked, answer, copy, walk>>

Max2(x, y) == IF x >= y THEN x ELSE y
Newest == Max2(rows["old"], Max2(rows["new"], rows["newest"]))
Max(set) == IF set = {} THEN 0 ELSE CHOOSE v \in set : \A w \in set : w <= v

IsDelete(v) == (v = 2 /\ delB) \/ (v = 3 /\ delL)
Shows(v) == IF IsDelete(v) THEN 0 ELSE v

Phase(l) == IF l = "newest" THEN "whole" ELSE phase[l]
Born(l) == l = "old" \/ (l = "new" /\ phase["old"] # "whole") \/ (l = "newest" /\ phase["new"] # "whole")
Quiet == \A l \in Donors : phase[l] # "naming"
\* The leaf that declares the second key, and the one a leaf names as the next.
Owner == IF phase["old"] # "ended" THEN "old" ELSE IF phase["new"] # "ended" THEN "new" ELSE "newest"
Names(l) == IF Phase(l) = "whole" THEN None ELSE Behind(l)
Excludes(l) == Phase(l) = "ended"

\* A shard is unlocked as soon as it is copied.
FirstLocked == locked /\ copyP = 0
SecondLocked == locked /\ stage # "done"

NoPage == [row |-> 0, next |-> None, out |-> FALSE]

TypeOK ==
    /\ delB \in BOOLEAN /\ delL \in BOOLEAN
    /\ dec \in {"open", "committed", "aborted"}
    /\ must \in BOOLEAN /\ sent \in BOOLEAN /\ wrote \in BOOLEAN
    /\ plain \in {"none", "sent", "held", "gone"}
    /\ calls \in [Shards -> {"none", "running", "failed", "ended"}]
    /\ prow \in {1, 2}
    /\ holds \subseteq Leaves
    /\ rows \in [Leaves -> 0..3]
    /\ phase \in [Donors -> {"whole", "naming", "ended"}]
    /\ loads \in 0..MaxLoads
    /\ locked \in BOOLEAN
    /\ pc \in {"start", "locked", "collected", "copying"}
    /\ seen \in BOOLEAN /\ ans \in BOOLEAN
    /\ todo \in {"plain", "moving", "none"}
    /\ copyP \in 0..2 /\ copyM \in 0..3
    /\ at \in Leaves
    /\ stage \in {"prepares", "page", "earlier", "again", "owner", "changed", "take", "end", "done"}
    /\ earlier \in {"old", "new", None}
    /\ early \in BOOLEAN /\ known \in BOOLEAN /\ found \in BOOLEAN
    /\ dels \in {0, 2, 3}
    /\ ents \subseteq 1..3
    /\ pg \in [row : 0..3, next : {"new", "newest", None}, out : BOOLEAN]

\* The copy has the batch on both keys or on none.
WholeBatch ==
    (stage = "done" /\ copyP # 0 /\ ~wrote) => copyM = IF copyP = 2 THEN Shows(2) ELSE 1
\* What was written or deleted after the prepare is in the copy: no older value, and no deleted key.
NewestIsCopied == (stage = "done" /\ wrote) => copyM = Shows(3)
\* A batch that has not committed is not in the copy.
OnlyTheCommitted == copyP = 2 => dec = "committed"
\* One that had committed before the snapshot began is.
CommittedIsCopied == (copyP # 0 /\ must) => copyP = 2

\* A snapshot that has locked the shards ends.
SnapshotEnds == locked ~> todo = "none"

Init ==
    /\ delB \in BOOLEAN /\ delL \in BOOLEAN
    /\ dec = "open" /\ must = FALSE /\ sent = FALSE
    /\ plain = "none" /\ prow = 1
    /\ calls = [s \in Shards |-> "none"]
    /\ holds = {}
    /\ rows = [l \in Leaves |-> IF l = "old" THEN 1 ELSE 0]
    /\ wrote = FALSE
    /\ phase = [l \in Donors |-> "whole"]
    /\ loads = 0
    /\ locked = FALSE
    /\ pc = "start" /\ seen = FALSE /\ ans = FALSE
    /\ todo \in {"plain", "moving"}
    /\ copyP = 0 /\ copyM = 0
    /\ at = "old" /\ stage = "prepares" /\ earlier = None
    /\ early = FALSE /\ known = FALSE /\ found = FALSE
    /\ dels = 0 /\ ents = {} /\ pg = NoPage

---------------------------------------------------------------------------
\* The clients and the batch.

\* Both shards let the batch's prepared writes in.
SendPrepares ==
    /\ plain = "none"
    /\ dec = "open"
    /\ ~locked
    /\ plain' = "sent"
    /\ sent' = TRUE
    /\ calls' = [s \in Shards |-> "running"]
    /\ UNCHANGED <<dec, must, prow, holds, wrote>>
    /\ UNCHANGED <<world, rows, phase, loads, locked, answer, copy, walk>>

\* The shard confirms a write that has landed, unless its call has failed before.
Ended(s) == IF calls[s] = "running" THEN [calls EXCEPT ![s] = "ended"] ELSE calls

\* They land when their log records are written, whatever the lock says by then.
PrepareFirst ==
    /\ plain = "sent"
    /\ plain' = "held"
    /\ calls' = Ended("first")
    /\ UNCHANGED prow
    /\ UNCHANGED <<dec, must, sent, holds, wrote>>
    /\ UNCHANGED <<world, rows, phase, loads, locked, answer, copy, walk>>

\* On the leaf that declares the key. One that is dividing lets the write wait.
PrepareSecond ==
    /\ sent
    /\ Quiet
    /\ sent' = FALSE
    /\ holds' = holds \cup {Owner}
    /\ calls' = Ended("second")
    /\ UNCHANGED rows
    /\ UNCHANGED <<dec, must, plain, prow, wrote>>
    /\ UNCHANGED <<world, phase, loads, locked, answer, copy, walk>>

\* A call fails while the leaf still works on the write.
CallTimesOut(s) ==
    /\ dec = "open"
    /\ calls[s] = "running"
    /\ calls' = [calls EXCEPT ![s] = "failed"]
    /\ UNCHANGED <<dec, must, sent, plain, prow, holds, wrote>>
    /\ UNCHANGED <<world, rows, phase, loads, locked, answer, copy, walk>>

\* The batch repeats it, and a shard that is not locked confirms. In production it repeats all its
\* writes in one call, so this allows more.
RepeatFirst ==
    /\ dec = "open"
    /\ calls["first"] = "failed"
    /\ ~FirstLocked
    /\ plain' = "held"
    /\ calls' = [calls EXCEPT !["first"] = "ended"]
    /\ UNCHANGED <<dec, must, sent, prow, holds, wrote>>
    /\ UNCHANGED <<world, rows, phase, loads, locked, answer, copy, walk>>

RepeatSecond ==
    /\ dec = "open"
    /\ calls["second"] = "failed"
    /\ ~SecondLocked
    /\ Quiet
    /\ sent' = FALSE
    /\ holds' = holds \cup {Owner}
    /\ calls' = [calls EXCEPT !["second"] = "ended"]
    /\ UNCHANGED <<dec, must, plain, prow, wrote>>
    /\ UNCHANGED <<world, rows, phase, loads, locked, answer, copy, walk>>

\* The registry records the outcome. No lock holds that up. A batch commits once every shard has
\* confirmed, and aborts when it chooses to while no call is running.
Commit ==
    /\ dec = "open"
    /\ \A s \in Shards : calls[s] = "ended"
    /\ dec' = "committed"
    /\ must' = ~locked
    /\ UNCHANGED <<sent, plain, calls, prow, holds, wrote>>
    /\ UNCHANGED <<world, rows, phase, loads, locked, answer, copy, walk>>

Abort ==
    /\ dec = "open"
    /\ \A s \in Shards : calls[s] \in {"failed", "ended"}
    /\ dec' = "aborted"
    /\ UNCHANGED <<must, sent, plain, calls, prow, holds, wrote>>
    /\ UNCHANGED <<world, rows, phase, loads, locked, answer, copy, walk>>

\* The second key is written again, or deleted, after its prepare.
WriteLater ==
    /\ ~locked
    /\ holds # {}
    /\ ~wrote
    /\ rows[Owner] = 1
    /\ Quiet
    /\ wrote' = TRUE
    /\ rows' = [rows EXCEPT ![Owner] = 3]
    /\ UNCHANGED <<dec, must, sent, plain, calls, prow, holds>>
    /\ UNCHANGED <<world, phase, loads, locked, answer, copy, walk>>

\* The committed batch is carried out on a shard. The lock waits for that, and a locked shard refuses it.
SettleFirst ==
    /\ ~FirstLocked
    /\ dec = "committed"
    /\ plain = "held"
    /\ plain' = "gone"
    /\ prow' = 2
    /\ UNCHANGED <<dec, must, sent, calls, holds, wrote>>
    /\ UNCHANGED <<world, rows, phase, loads, locked, answer, copy, walk>>

\* A value that is older than the row that has just moved away is left out. Production sends it to the
\* row's new leaf (#7047), except in a tree that v10.6.0 has divided wrongly (#7087).
Lands(r, l) == r[l] # 0 \/ \A m \in Leaves : r[m] <= 2

\* The value goes to the leaf that declares the key, and then the prepare goes.
SettleSecond ==
    /\ ~SecondLocked
    /\ dec = "committed"
    /\ holds # {}
    /\ Lands(rows, Owner)
    /\ holds' = {}
    /\ rows' = [rows EXCEPT ![Owner] = Max2(@, 2)]
    /\ UNCHANGED <<dec, must, sent, plain, calls, prow, wrote>>
    /\ UNCHANGED <<world, phase, loads, locked, answer, copy, walk>>

\* The abort is carried out.
DropPrepares ==
    /\ ~FirstLocked /\ ~SecondLocked
    /\ dec = "aborted"
    /\ plain = "held" \/ holds # {}
    /\ plain' = "gone"
    /\ holds' = {}
    /\ UNCHANGED prow
    /\ UNCHANGED <<dec, must, sent, calls, wrote>>
    /\ UNCHANGED <<world, rows, phase, loads, locked, answer, copy, walk>>

---------------------------------------------------------------------------
\* The leaves of the second key.

\* A leaf begins to divide and names its new leaf. It has waited for the writes that were let in before.
\* A new leaf waits for the division that made it (#7084).
NameNext(l) ==
    /\ phase[l] = "whole"
    /\ ~sent
    /\ l = "new" => phase["old"] = "ended"
    /\ phase' = [phase EXCEPT ![l] = "naming"]
    /\ UNCHANGED <<world, batch, rows, loads, locked, answer, copy, walk>>

\* The row is on the new leaf before it leaves the old one. The prepare stays.
CopyRow(l) ==
    /\ phase[l] = "naming"
    /\ rows[l] > rows[Behind(l)]
    /\ rows' = [rows EXCEPT ![Behind(l)] = rows[l]]
    /\ UNCHANGED <<world, batch, phase, loads, locked, answer, copy, walk>>

RemoveRow(l) ==
    /\ phase[l] = "naming"
    /\ rows[l] # 0
    /\ rows[Behind(l)] >= rows[l]
    /\ rows' = [rows EXCEPT ![l] = 0]
    /\ UNCHANGED <<world, batch, phase, loads, locked, answer, copy, walk>>

\* With no row left the leaf narrows its range.
Narrow(l) ==
    /\ phase[l] = "naming"
    /\ rows[l] = 0
    /\ phase' = [phase EXCEPT ![l] = "ended"]
    /\ UNCHANGED <<world, batch, rows, loads, locked, answer, copy, walk>>

\* A leaf is loaded again, after idling or a lost silo, and settles a batch that is decided by itself.
LoadFirst ==
    /\ loads < MaxLoads
    /\ plain = "held"
    /\ dec # "open"
    /\ plain' = "gone"
    /\ prow' = IF dec = "committed" THEN 2 ELSE prow
    /\ loads' = loads + 1
    /\ UNCHANGED <<dec, must, sent, calls, holds, wrote>>
    /\ UNCHANGED <<world, rows, phase, locked, answer, copy, walk>>

\* It reads the log for the range it declares, so it finds the newest row and the prepare there, whichever
\* leaf logged them. It has the prepare of a key that has moved on record, and passes its value on.
LoadSecond(l) ==
    /\ loads < MaxLoads
    /\ Born(l)
    /\ LET read == IF Phase(l) = "naming" THEN [rows EXCEPT ![l] = Newest] ELSE rows
           has == l \in holds \/ (l = Owner /\ holds # {})
           to == IF Excludes(l) THEN Owner ELSE l
           settles == has /\ dec = "committed"
       IN  /\ settles => Lands(read, to)
           /\ rows' = IF settles THEN [read EXCEPT ![to] = Max2(@, 2)] ELSE read
           /\ holds' = IF ~has THEN holds ELSE IF dec = "open" THEN holds \cup {l} ELSE holds \ {l}
    /\ <<rows', holds'>> # <<rows, holds>>
    /\ loads' = loads + 1
    /\ UNCHANGED <<dec, must, sent, plain, calls, prow, wrote>>
    /\ UNCHANGED <<world, phase, locked, answer, copy, walk>>

---------------------------------------------------------------------------
\* The snapshot asks for the batches.

Lock ==
    /\ pc = "start"
    /\ pc' = "locked"
    /\ locked' = TRUE
    /\ UNCHANGED <<seen, ans>>
    /\ UNCHANGED <<world, batch, rows, phase, loads, copy, walk>>

\* It reads the prepares of all shards, once every call that was let in has come to an end.
CollectOpen ==
    /\ pc = "locked"
    /\ \A s \in Shards : calls[s] # "running"
    /\ pc' = "collected"
    /\ seen' = (plain = "held" \/ holds # {})
    /\ UNCHANGED ans
    /\ UNCHANGED <<world, batch, rows, phase, loads, locked, copy, walk>>

\* It waits until the batch is decided. In production it gives up after five seconds (see the note).
TakeAnswer ==
    /\ pc = "collected"
    /\ seen => dec # "open"
    /\ pc' = "copying"
    /\ ans' = (seen /\ dec = "committed")
    /\ UNCHANGED seen
    /\ UNCHANGED <<world, batch, rows, phase, loads, locked, copy, walk>>

\* What the leaves and the snapshot take for the batch's outcome while they copy.
Said == ans

---------------------------------------------------------------------------
\* It copies the two shards, in either order.

CopyFirst ==
    /\ pc = "copying"
    /\ todo = "plain"
    /\ copyP' = IF plain = "held" /\ Said THEN 2 ELSE prow
    /\ todo' = IF stage = "done" THEN "none" ELSE "moving"
    /\ UNCHANGED copyM
    /\ UNCHANGED <<world, batch, rows, phase, loads, locked, answer, walk>>

Reads(s) == pc = "copying" /\ todo = "moving" /\ stage = s
Rest == <<world, batch, rows, phase, loads, locked, answer>>

\* The prepares of a leaf. One counts if the leaf's row is not newer. An outdated one is remembered.
ReadPrepares ==
    /\ Reads("prepares")
    /\ found' = (found \/ (at \in holds /\ rows[at] < 2))
    /\ early' = (early \/ known)
    /\ known' = (at \in holds)
    /\ stage' = "page"
    /\ UNCHANGED <<at, earlier, dels, ents, pg>>
    /\ UNCHANGED <<Rest, copy>>

\* The live rows of a leaf. It shows the value of a committed prepare unless it has a newer row itself.
PageOf(l) ==
    [row |-> Shows(IF l \in holds /\ rows[l] < 2 /\ Said THEN 2 ELSE rows[l]),
     next |-> Names(l),
     out |-> Excludes(l)]
AfterPage(p) == IF early /\ ~p.out THEN "owner" ELSE "take"

ReadPage ==
    /\ Reads("page")
    /\ pg' = PageOf(at)
    /\ stage' = IF earlier # None THEN "earlier" ELSE AfterPage(pg')
    /\ UNCHANGED <<at, earlier, early, known, found, dels, ents>>
    /\ UNCHANGED <<Rest, copy>>

DeleteAt(l) == IF IsDelete(rows[l]) THEN rows[l] ELSE 0

\* The leaf before is dividing into this one. It is asked for its deletes, and this one is read again.
AskEarlierLeaf ==
    /\ Reads("earlier")
    /\ dels' = Max2(dels, DeleteAt(earlier))
    /\ stage' = "again"
    /\ UNCHANGED <<at, earlier, early, known, found, ents, pg>>
    /\ UNCHANGED <<Rest, copy>>

ReadPageAgain ==
    /\ Reads("again") \/ Reads("changed")
    /\ pg' = PageOf(at)
    /\ stage' = IF stage = "again" THEN AfterPage(pg') ELSE "take"
    /\ UNCHANGED <<at, earlier, early, known, found, dels, ents>>
    /\ UNCHANGED <<Rest, copy>>

\* An earlier leaf had a prepare of a key that is this leaf's, so this one is asked for its deletes. If it
\* names another leaf by then, or has narrowed its range, it is read again.
Unchanged == pg.out = Excludes(at) /\ pg.next = Names(at)
AskOwner ==
    /\ Reads("owner")
    /\ dels' = Max2(dels, DeleteAt(at))
    /\ stage' = IF Unchanged THEN "take" ELSE "changed"
    /\ UNCHANGED <<at, earlier, early, known, found, ents, pg>>
    /\ UNCHANGED <<Rest, copy>>

\* A row outside the leaf's range is left out, and so is one with a newer delete.
TakePage ==
    /\ Reads("take")
    /\ ents' = IF pg.row # 0 /\ ~pg.out /\ pg.row > dels THEN ents \cup {pg.row} ELSE ents
    /\ earlier' = IF pg.next # None /\ ~pg.out THEN at ELSE None
    /\ at' = IF pg.next # None THEN pg.next ELSE at
    /\ stage' = IF pg.next # None THEN "prepares" ELSE "end"
    /\ pg' = NoPage
    /\ UNCHANGED <<early, known, found, dels>>
    /\ UNCHANGED <<Rest, copy>>

\* The committed prepare counts as a row or as a delete, and what is deleted goes. The newest is left.
EndCopy ==
    /\ Reads("end")
    /\ LET counts == found /\ Said
           deleted == IF counts /\ delB THEN Max2(dels, 2) ELSE dels
           all == IF counts /\ ~delB THEN ents \cup {2} ELSE ents
       IN  copyM' = Max({v \in all : v > deleted})
    /\ todo' = IF copyP # 0 THEN "none" ELSE "plain"
    /\ stage' = "done"
    /\ at' = "old" /\ earlier' = None
    /\ early' = FALSE /\ known' = FALSE /\ found' = FALSE
    /\ dels' = 0 /\ ents' = {}
    /\ UNCHANGED <<pg, copyP>>
    /\ UNCHANGED Rest

Stutter == UNCHANGED vars

Landing == PrepareFirst \/ PrepareSecond
Decides == Commit \/ Abort
Divides == \E l \in Donors : CopyRow(l) \/ RemoveRow(l) \/ Narrow(l)
Snapshot ==
    \/ CollectOpen
    \/ TakeAnswer
    \/ CopyFirst
    \/ ReadPrepares
    \/ ReadPage
    \/ AskEarlierLeaf
    \/ ReadPageAgain
    \/ AskOwner
    \/ TakePage
    \/ EndCopy

Next ==
    \/ SendPrepares
    \/ PrepareFirst
    \/ PrepareSecond
    \/ \E s \in Shards : CallTimesOut(s)
    \/ RepeatFirst
    \/ RepeatSecond
    \/ Commit
    \/ Abort
    \/ WriteLater
    \/ SettleFirst
    \/ SettleSecond
    \/ DropPrepares
    \/ \E l \in Donors : NameNext(l)
    \/ \E l \in Donors : CopyRow(l)
    \/ \E l \in Donors : RemoveRow(l)
    \/ \E l \in Donors : Narrow(l)
    \/ LoadFirst
    \/ \E l \in Leaves : LoadSecond(l)
    \/ Lock
    \/ CollectOpen
    \/ TakeAnswer
    \/ CopyFirst
    \/ ReadPrepares
    \/ ReadPage
    \/ AskEarlierLeaf
    \/ ReadPageAgain
    \/ AskOwner
    \/ TakePage
    \/ EndCopy
    \/ Stutter

\* A write that was let in lands, a batch is decided, a division and a snapshot go on.
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(Landing)
    /\ WF_vars(Decides)
    /\ WF_vars(Divides)
    /\ WF_vars(Snapshot)
====
