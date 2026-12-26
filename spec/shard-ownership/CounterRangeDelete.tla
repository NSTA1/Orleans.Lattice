---- MODULE CounterRangeDelete ----
EXTENDS Naturals

\* A counter is increased while a range delete is on its way to it, and is copied meanwhile, by a shard
\* split or an online resize (#7033).
\*
\* A range delete gets its stamp once, at the router, and then goes from shard to shard. An increase that
\* lands before it arrives makes the counter's row newer than the delete. The row then also holds what was
\* in it before the delete began. In v10.6.0 the delete left such a row alone and was successful, so the
\* deleted amount stayed.
\*
\* The rules.
\* 1. The leaf leaves a newer counter alone and reports it. It chooses no stamp, neither on the shard that
\*    serves the key nor on the one that gets a copy.
\* 2. If all that is in the row is known to have come after a delete at least as new as this one, the leaf
\*    does not report it: the delete has taken effect there already.
\* 3. The router deletes a reported counter with an ordinary delete, on the shard that was asked. That gives
\*    the stamp, and every copy gets this delete the way it gets any other.
\* 4. If that shard no longer serves the key, the router does not go on to the next one. The range delete
\*    visits the key's new shard as well, and that one answers for its own row.
\* 5. The range delete is successful only once no reported counter is left.
\* 6. If the caller has given up, the router deletes nothing more. What was added after that stays.
\* 7. A copy that arrives where the delete has been is noted with that delete, as ShardOwnershipCounterBase
\*    has it, although it can hold older amounts. Such a row is marked with what the copy itself stands on,
\*    and is reported.
\*
\* Only a merge of two shards needs rule 7 (OnlyAMergeHasMarks): its range deletes visit the surviving shard
\* before it serves the key. A split's new shard and a resize's new copy are not visited, they get the
\* deletes that the owner has made. The mark is in memory. A leaf that opens during a merge loses it, and
\* what is left of the deleted amount then stays. That is a known gap, and the mutation LeafOpensDuringAMerge
\* shows it.
\*
\* One counter, one range delete, and one other place the counter moves to. The changes are single
\* increases. See RefinementCounterRangeDelete.md.
CONSTANTS
    MaxChanges,
    CopyIsWalked  \* TRUE: a merge of two shards, whose range deletes visit both of them

Changes == 1..MaxChanges
Places == {"owner", "copy"}

VARIABLES
    n,        \* the changes so far
    ts,       \* their stamps
    last,     \* the newest stamp issued
    row,      \* the counter's row in each place: its stamp, the newest delete noted under it, the changes it
              \* holds, and the newest delete that they all came after, which is the mark if it is another
              \* one. Without changes it is a tombstone, or there is no row (stamp 0)
    serving,  \* the place that clients use
    phase,    \* the range delete: "idle", "walking" or "answered"
    stamp,    \* its stamp
    walked,   \* it has visited the place that serves the key now
    left,     \* the place that has reported a newer counter which is not deleted yet, or "none"
    quit,     \* the router knows that nobody waits any more
    opened,   \* the leaves have opened again
    before,   \* ghost: how many changes there were when the delete began
    over,     \* ghost: whether the caller has an answer or has given up, and how many there were by then
    possible  \* ghost: what the counter can hold according to all that clients have seen, and whether the
              \* range delete has taken effect by then

rows == <<last, row>>
delete == <<phase, stamp, walked, left, quit, before, over>>
vars == <<n, ts, rows, serving, delete, possible, opened>>

NoRow == [ts |-> 0, on |-> 0, has |-> {}, all |-> 0]
Max(x, y) == IF x > y THEN x ELSE y
Min(x, y) == IF x < y THEN x ELSE y

TypeOK ==
    /\ n \in 0..MaxChanges
    /\ ts \in [Changes -> Nat]
    /\ last \in 0..(2 * MaxChanges + 3)
    /\ \A p \in Places : /\ row[p].ts \in 0..last /\ row[p].on \in 0..last
                         /\ row[p].has \subseteq 1..n /\ row[p].all \in 0..row[p].on
    /\ serving \in Places
    /\ phase \in {"idle", "walking", "answered"}
    /\ stamp \in 0..last
    /\ walked \in BOOLEAN /\ quit \in BOOLEAN /\ opened \in BOOLEAN
    /\ left \in Places \cup {"none"}
    /\ before \in 0..n
    /\ over \in [is : BOOLEAN, at : 0..n]
    /\ possible \subseteq [holds : SUBSET Changes, taken : BOOLEAN]

\* The delete takes effect once, at some moment while it runs, and then removes all that is there. After the
\* caller has given up it can still take effect, but removes nothing that was added after that.
Upto == IF over.is THEN over.at ELSE n
Reach ==
    possible \cup
        (IF phase # "walking" THEN {}
         ELSE {[holds |-> p.holds \ (1..Upto), taken |-> TRUE] : p \in {q \in possible : ~q.taken}})

\* What clients have seen, and their answers, fit a delete that takes effect once.
TakesEffectOnce == Reach # {}

\* When the delete has been successful, nothing from before it is left.
DeletedAmountIsGone == phase = "answered" => row[serving].has \cap (1..before) = {}

\* What was added after the delete had been answered, or its caller had given up, is there.
LaterChangesStay == over.is => ((over.at + 1)..n) \subseteq row[serving].has

\* Outside a merge there is nothing that a leaf could forget.
OnlyAMergeHasMarks == ~CopyIsWalked => \A p \in Places : row[p].all = row[p].on

---------------------------------------------------------------------------
Under(r) == IF r.has = {} THEN Max(r.on, r.ts) ELSE r.on
Tomb(t) == [ts |-> t, on |-> t, has |-> {}, all |-> t]

\* Row b arrives where row a is. Each is one value: it counts as a whole or not at all, by the newest delete
\* noted under the two.
Joined(a, b) ==
    LET on == Max(Under(a), Under(b))
        alone == [b EXCEPT !.on = on, !.all = b.on]
    IN  IF b.has = {} THEN IF b.ts > a.ts THEN b ELSE a
        ELSE IF b.ts <= on THEN a
        ELSE IF a.ts <= on THEN alone
        ELSE [ts |-> Max(a.ts, b.ts), on |-> on, has |-> a.has \cup b.has, all |-> Min(a.all, b.on)]

Init ==
    /\ n = 0
    /\ ts = [c \in Changes |-> 0]
    /\ last = 0
    /\ row = [p \in Places |-> NoRow]
    /\ serving = "owner"
    /\ phase = "idle"
    /\ stamp = 0
    /\ walked = FALSE
    /\ left = "none"
    /\ quit = FALSE
    /\ before = 0
    /\ over = [is |-> FALSE, at |-> 0]
    /\ possible = {[holds |-> {}, taken |-> FALSE]}
    /\ opened = FALSE

\* A client increases the counter, and is told so.
Change ==
    /\ n < MaxChanges
    /\ n' = n + 1
    /\ last' = last + 1
    /\ ts' = [ts EXCEPT ![n + 1] = last + 1]
    /\ row' = [row EXCEPT ![serving] = [ts |-> last + 1, on |-> Under(@), has |-> @.has \cup {n + 1},
                                                 all |-> IF @.has = {} THEN Under(@) ELSE @.all]]
    /\ possible' = {[p EXCEPT !.holds = @ \cup {n + 1}] : p \in Reach}
    /\ UNCHANGED <<serving, delete, opened>>

\* A client reads it.
Read ==
    /\ possible' = {p \in Reach : p.holds = row[serving].has}
    /\ UNCHANGED <<n, ts, rows, serving, delete, opened>>

\* The copy gets the row, also again and again, as the split's drain and the resize's mirror send it.
Copy ==
    /\ serving = "owner"
    /\ Joined(row["copy"], row["owner"]) # row["copy"]
    /\ row' = [row EXCEPT !["copy"] = Joined(@, row["owner"])]
    /\ possible' = Reach
    /\ UNCHANGED <<n, ts, last, serving, delete, opened>>

\* Clients use the copy from now on. It has all that the owner had.
Switch ==
    /\ serving = "owner"
    /\ Joined(row["copy"], row["owner"]) = row["copy"]
    /\ serving' = "copy"
    /\ walked' = FALSE
    /\ possible' = Reach
    /\ UNCHANGED <<n, ts, rows, phase, stamp, left, quit, before, over, opened>>

\* A client's range delete gets its stamp.
Begin ==
    /\ phase = "idle"
    /\ n > 0
    /\ phase' = "walking"
    /\ stamp' = last + 1
    /\ last' = last + 1
    /\ before' = n
    /\ UNCHANGED <<n, ts, row, serving, walked, left, quit, over, possible, opened>>

\* It visits the shard that serves the key, and in a merge the copy as well. An older row goes. A newer one
\* stays, and is reported if it may hold something from before. The router acts only on what the shard says
\* that its map names as the key's owner.
Visit(p) ==
    /\ phase = "walking"
    /\ p = serving \/ CopyIsWalked
    /\ LET r == row[p]
           newer == r.has # {} /\ r.ts > stamp /\ r.all < stamp
       IN  /\ row' = IF r.has # {} /\ r.ts < stamp THEN [row EXCEPT ![p] = Tomb(stamp)] ELSE row
           /\ last' = last
           /\ left' = IF newer /\ p = serving THEN p ELSE left
    /\ walked' = (walked \/ p = serving)
    /\ possible' = Reach
    /\ UNCHANGED <<n, ts, serving, phase, stamp, quit, before, over, opened>>

\* The router deletes the reported counter, where it was reported.
DeleteIt ==
    /\ phase = "walking" /\ left # "none"
    /\ left = serving
    /\ ~quit
    /\ LET there == row[serving].has # {}
       IN  /\ row' = IF there THEN [row EXCEPT ![serving] = Tomb(last + 1)] ELSE row
           /\ last' = IF there THEN last + 1 ELSE last
    /\ left' = "none"
    /\ possible' = Reach
    /\ UNCHANGED <<n, ts, serving, phase, stamp, walked, quit, before, over, opened>>

\* The shard refuses, because the key has moved on. The key's new shard has to be visited.
Refused ==
    /\ phase = "walking" /\ left # "none" /\ left # serving
    /\ left' = "none"
    /\ walked' = FALSE
    /\ possible' = Reach
    /\ UNCHANGED <<n, ts, rows, serving, phase, stamp, quit, before, over, opened>>

Answer ==
    /\ phase = "walking"
    /\ walked
    /\ left = "none"
    /\ ~quit
    /\ phase' = "answered"
    /\ over' = [is |-> TRUE, at |-> n]
    /\ possible' = {p \in Reach : p.taken}
    /\ UNCHANGED <<n, ts, rows, serving, stamp, walked, left, quit, before, opened>>

\* The caller gives up, by a timeout. The router knows when.
GiveUp ==
    /\ phase = "walking" /\ ~over.is
    /\ quit' = TRUE
    /\ over' = [is |-> TRUE, at |-> n]
    /\ possible' = Reach
    /\ UNCHANGED <<n, ts, rows, serving, phase, stamp, walked, left, before, opened>>

\* The leaves open again. They know from the log and the snapshot what was noted, but not the marks.
Open ==
    /\ ~opened
    /\ ~CopyIsWalked
    /\ opened' = TRUE
    /\ row' = [p \in Places |-> [row[p] EXCEPT !.all = row[p].on]]
    /\ possible' = Reach
    /\ UNCHANGED <<n, ts, last, serving, delete>>

Stutter == UNCHANGED vars

Next ==
    \/ Change
    \/ Read
    \/ Copy
    \/ Switch
    \/ Begin
    \/ \E p \in Places : Visit(p)
    \/ DeleteIt
    \/ Refused
    \/ Answer
    \/ GiveUp
    \/ Open
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
