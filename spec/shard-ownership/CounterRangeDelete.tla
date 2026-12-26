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
\* 2. If the row is known to live on a delete that is at least as new as this one, the leaf does not report
\*    it: what is in it came after the delete had taken effect.
\* 3. The router deletes a reported counter with an ordinary delete, on the shard that was asked. That gives
\*    the stamp, and every copy gets this delete the way it gets any other.
\* 4. If that shard no longer serves the key, the router does not go on to the next one. The range delete
\*    visits the key's new shard as well, and that one answers for its own row.
\* 5. The range delete is successful only once no reported counter is left.
\* 6. If the caller has given up, the router deletes nothing more. What was added after that stays.
\*
\* One counter, one range delete, and one other place the counter moves to. The changes are single
\* increases. See RefinementCounterRangeDelete.md.
CONSTANT MaxChanges

Changes == 1..MaxChanges
Places == {"owner", "copy"}

VARIABLES
    n,        \* the changes so far
    ts,       \* their stamps
    last,     \* the newest stamp issued
    row,      \* the counter's row in each place: its stamp, the newest delete it is known to live on, and
              \* the changes it holds. Without any it is a tombstone, or there is no row (stamp 0)
    serving,  \* the place that clients use
    phase,    \* the range delete: "idle", "walking" or "answered"
    stamp,    \* its stamp
    walked,   \* it has visited the place that serves the key now
    left,     \* the place that has reported a newer counter which is not deleted yet, or "none"
    quit,     \* the router knows that nobody waits any more
    before,   \* ghost: how many changes there were when the delete began
    over,     \* ghost: whether the caller has an answer or has given up, and how many there were by then
    possible  \* ghost: what the counter can hold according to all that clients have seen, and whether the
              \* range delete has taken effect by then

rows == <<last, row>>
delete == <<phase, stamp, walked, left, quit, before, over>>
vars == <<n, ts, rows, serving, delete, possible>>

NoRow == [ts |-> 0, on |-> 0, has |-> {}]
Max(x, y) == IF x > y THEN x ELSE y

TypeOK ==
    /\ n \in 0..MaxChanges
    /\ ts \in [Changes -> Nat]
    /\ last \in 0..(2 * MaxChanges + 3)
    /\ \A p \in Places : /\ row[p].ts \in 0..last /\ row[p].on \in 0..last
                         /\ row[p].has \subseteq 1..n
    /\ serving \in Places
    /\ phase \in {"idle", "walking", "answered"}
    /\ stamp \in 0..last
    /\ walked \in BOOLEAN /\ quit \in BOOLEAN
    /\ left \in Places \cup {"none"}
    /\ before \in 0..n
    /\ over \in [is : BOOLEAN, at : 0..n]
    /\ possible \subseteq [holds : SUBSET Changes, taken : BOOLEAN]

\* The delete takes effect once, at some moment while it runs. It then removes all that was there before it
\* began, and of what was added beside it any part: each such increase can count as before or after it. An
\* increase that was made after the caller had given up is not beside it.
Beside == (before + 1)..(IF over.is THEN over.at ELSE n)
Reach ==
    possible \cup
        (IF phase # "walking" THEN {}
         ELSE {[holds |-> p.holds \ ((1..before) \cup some), taken |-> TRUE] :
                  p \in {q \in possible : ~q.taken}, some \in SUBSET Beside})

\* What clients have seen, and their answers, fit a delete that takes effect once.
TakesEffectOnce == Reach # {}

\* When the delete has been successful, nothing from before it is left.
DeletedAmountIsGone == phase = "answered" => row[serving].has \cap (1..before) = {}

\* What was added after the delete had been answered, or its caller had given up, is there.
LaterChangesStay == over.is => ((over.at + 1)..n) \subseteq row[serving].has

---------------------------------------------------------------------------
Under(r) == IF r.has = {} THEN Max(r.on, r.ts) ELSE r.on
Tomb(t) == [ts |-> t, on |-> t, has |-> {}]

\* Two rows of the counter are joined. What is older than the newest delete of either is gone.
Joined(a, b) ==
    LET on == Max(Under(a), Under(b))
        has == {c \in a.has \cup b.has : ts[c] > on}
    IN  IF has = {} THEN Tomb(on) ELSE [ts |-> Max(a.ts, b.ts), on |-> on, has |-> has]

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

\* A client increases the counter, and is told so.
Change ==
    /\ n < MaxChanges
    /\ n' = n + 1
    /\ last' = last + 1
    /\ ts' = [ts EXCEPT ![n + 1] = last + 1]
    /\ row' = [row EXCEPT ![serving] = [ts |-> last + 1, on |-> Under(@), has |-> @.has \cup {n + 1}]]
    /\ possible' = {[p EXCEPT !.holds = @ \cup {n + 1}] : p \in Reach}
    /\ UNCHANGED <<serving, delete>>

\* A client reads it.
Read ==
    /\ possible' = {p \in Reach : p.holds = row[serving].has}
    /\ UNCHANGED <<n, ts, rows, serving, delete>>

\* The copy gets the row, also again and again, as the split's drain and the resize's mirror send it.
Copy ==
    /\ serving = "owner"
    /\ Joined(row["copy"], row["owner"]) # row["copy"]
    /\ row' = [row EXCEPT !["copy"] = Joined(@, row["owner"])]
    /\ possible' = Reach
    /\ UNCHANGED <<n, ts, last, serving, delete>>

\* Clients use the copy from now on. It has all that the owner had.
Switch ==
    /\ serving = "owner"
    /\ Joined(row["copy"], row["owner"]) = row["copy"]
    /\ serving' = "copy"
    /\ walked' = FALSE
    /\ possible' = Reach
    /\ UNCHANGED <<n, ts, rows, phase, stamp, left, quit, before, over>>

\* A client's range delete gets its stamp.
Begin ==
    /\ phase = "idle"
    /\ n > 0
    /\ phase' = "walking"
    /\ stamp' = last + 1
    /\ last' = last + 1
    /\ before' = n
    /\ UNCHANGED <<n, ts, row, serving, walked, left, quit, over, possible>>

\* It visits a place, the copy also while the owner still serves the key: a resize passes it on. An older row
\* goes. A newer one stays, and is reported if it may hold something from before. What the copy reports then
\* is not asked for.
Visit(p) ==
    /\ phase = "walking"
    /\ LET r == row[p]
           newer == r.has # {} /\ r.ts > stamp /\ r.on < stamp
       IN  /\ row' = IF r.has # {} /\ r.ts < stamp THEN [row EXCEPT ![p] = Tomb(stamp)] ELSE row
           /\ last' = last
           /\ left' = IF newer /\ p = serving THEN p ELSE left
    /\ walked' = (walked \/ p = serving)
    /\ possible' = Reach
    /\ UNCHANGED <<n, ts, serving, phase, stamp, quit, before, over>>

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
    /\ UNCHANGED <<n, ts, serving, phase, stamp, walked, quit, before, over>>

\* The shard refuses, because the key has moved on. The key's new shard has to be visited.
Refused ==
    /\ phase = "walking" /\ left # "none" /\ left # serving
    /\ left' = "none"
    /\ walked' = FALSE
    /\ possible' = Reach
    /\ UNCHANGED <<n, ts, rows, serving, phase, stamp, quit, before, over>>

Answer ==
    /\ phase = "walking"
    /\ walked
    /\ left = "none"
    /\ ~quit
    /\ phase' = "answered"
    /\ over' = [is |-> TRUE, at |-> n]
    /\ possible' = {p \in Reach : p.taken}
    /\ UNCHANGED <<n, ts, rows, serving, stamp, walked, left, quit, before>>

\* The caller gives up, by a timeout. The router knows when.
GiveUp ==
    /\ phase = "walking" /\ ~over.is
    /\ quit' = TRUE
    /\ over' = [is |-> TRUE, at |-> n]
    /\ possible' = Reach
    /\ UNCHANGED <<n, ts, rows, serving, phase, stamp, walked, left, before>>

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
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
