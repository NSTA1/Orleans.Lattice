---- MODULE WalCopiedRow ----
EXTENDS Integers, FiniteSets, Sequences

\* A key that is copied, by a resize or a shard move, while atomic batches are open on it (#7131).
\*
\* A copy begins while the source goes on. From then on the source passes everything on (Mirror). The batches that were prepared before are passed on
\* once more (Sweep), and the row is read and sent in a page (ReadPage, SendPage), which can be late: calls and ends go on between the two.
\*
\* The order is that of the prepares, whichever batch is confirmed first. A batch's value or delete removes the changes that were prepared before it, and a
\* direct write or delete those that were confirmed before it. A row has one stamp for all that is in it, so the copy cannot tell from a row that it
\* is given which changes are not in it because something removed them, and which because their batch is still open. Hence three rules:
\*
\* 1. A row goes with the names of the changes that are open at the source. What is older than the row and not named is settled: in the row, or gone. That
\*    also ends a name that an earlier row brought. What is named counts once it ends, although it is older than the row.
\* 2. Before the source reads a row for the page it applies the batches that are decided, so that no name is of a batch whose end the copy has had.
\* 3. When the end of a batch leaves the row newer than its prepare, the source sends the row after it. The copy cannot raise the row itself.
\*
\* One key, one source leaf and one leaf of the copy. An end reaches the source first and then the copy, as a leaf passes it on. It brings what the batch did
\* to the key, as in every tree that declares no kind. See CopiedRowRefinement.md.
CONSTANTS
    MaxBatches,
    MaxDirect,  \* changes, writes and deletes without a batch
    MaxOpens,   \* how often the copy's leaf stops and opens again
    Resize      \* TRUE: a resize, whose page leaves out a deleted row. FALSE: a shard move

BatchKinds == {"change", "value", "removal"}
DirectKinds == {"add", "write", "delete"}
Adding == {"change", "add"}
MaxCalls == MaxBatches + MaxDirect

VARIABLES
    call,       \* each call in the order they began: its kind, its place (at), when it was decided (0: open), and whether its end has reached each side
    turn,       \* how many calls are decided
    clock,      \* the last stamp the source gave
    source,     \* the source's row, and the batches it holds
    copy,       \* the same of the copy, and the changes that are known to it by name only
    log,        \* what the copy's leaf has logged
    phase,      \* "before", "passing", "swept", "read", "sent"
    page,       \* the row that was read for the page, and the names that go with it
    opens

vars == <<call, turn, clock, source, copy, log, phase, page, opens>>

\* A leaf: the value or delete at the bottom of the row (0: none), what was added to it, the stamp up to which the row has taken everything older, the
\* batches held open, those known by name only, and those whose end has come.
NewLeaf == [base |-> 0, adds |-> {}, under |-> 0, held |-> {}, named |-> {}, over |-> {}]
Row(s) == [base |-> s.base, adds |-> s.adds, under |-> s.under]
NoPage == [row |-> Row(NewLeaf), names |-> {}]
Max(x, y) == IF x > y THEN x ELSE y
Least(S) == CHOOSE x \in S : \A y \in S : x <= y

\* The rules read the calls from c, because an action that adds a call also passes it on.
Calls(c) == 1..Len(c)
At(c, i) == c[i].at
Removes(c, i) == c[i].kind \in {"value", "removal"}
Decided(c, i) == c[i].decided > 0
OpenChanges(c, s) == {h \in s.held : ~Removes(c, h)}
Valued(c, i) == IF i # 0 /\ c[i].kind \in {"value", "write"} THEN {i} ELSE {}
IsDeleted(c, r) == r.adds = {} /\ r.under > 0 /\ Valued(c, r.base) = {}

LeafType(s) ==
    /\ s.base \in 0..Len(call) /\ s.adds \subseteq Calls(call) /\ s.under \in Nat
    /\ s.held \subseteq Calls(call) /\ s.named \subseteq Calls(call) /\ s.over \subseteq Calls(call)
    /\ s.base # 0 => call[s.base].kind \notin Adding
    /\ \A i \in s.adds : call[i].kind \in Adding
TypeOK ==
    /\ Len(call) <= MaxCalls
    /\ \A i \in Calls(call) :
        /\ call[i].kind \in BatchKinds \cup DirectKinds /\ call[i].at \in 1..clock /\ call[i].decided \in 0..turn
        /\ call[i].atSource \in BOOLEAN /\ call[i].atCopy \in BOOLEAN /\ (call[i].atCopy => call[i].atSource)
    /\ turn \in 0..Len(call)
    /\ clock \in Nat
    /\ LeafType(source) /\ source.named = {}
    /\ LeafType(copy)
    /\ \A p \in 1..Len(log) : log[p].what \in {"prepare", "add", "end", "row"}
    /\ phase \in {"before", "passing", "swept", "read", "sent"}
    /\ page.names \subseteq Calls(call)
    /\ opens \in 0..MaxOpens

---------------------------------------------------------------------------
\* What the key has to show.

Replacers == {i \in Calls(call) : Decided(call, i) /\ call[i].kind \notin Adding}
Newest == IF Replacers = {} THEN 0 ELSE CHOOSE i \in Replacers : \A j \in Replacers : At(call, j) <= At(call, i)
Outlasts(c, r) == IF call[r].kind \in BatchKinds THEN At(call, c) > At(call, r) ELSE call[c].decided > call[r].decided
Counted == {c \in Calls(call) : Decided(call, c) /\ call[c].kind \in Adding /\ \A r \in Replacers : Outlasts(c, r)}
Right == Counted \cup Valued(call, Newest)
Shown(s) == s.adds \cup Valued(call, s.base)

---------------------------------------------------------------------------
\* The end of a batch.

\* A change is added if the leaf holds or knows it, or if it is newer than all that the row has taken. A value or delete takes the older changes with it,
\* also those that are open. What is newer stays on it, and the row is raised then.
End(c, s, b, t) ==
    IF Removes(c, b) THEN
        LET left == {a \in s.adds : At(c, a) > At(c, b)}
            isNewer == s.base = 0 \/ At(c, b) > At(c, s.base)
            isRaised == IF isNewer THEN left # {} \/ s.under > At(c, b) ELSE left # s.adds
        IN  [leaf |-> [base |-> IF isNewer THEN b ELSE s.base,
                       adds |-> left,
                       under |-> IF isRaised THEN t + 1 ELSE IF isNewer THEN At(c, b) ELSE s.under,
                       held |-> {h \in s.held \ {b} : Removes(c, h) \/ At(c, h) > At(c, b)},
                       named |-> {n \in s.named \ {b} : At(c, n) > At(c, b)},
                       over |-> s.over \cup {b}],
             clock |-> IF isRaised THEN t + 1 ELSE t]
    ELSE
        LET counts == b \in (s.held \cup s.named) \/ At(c, b) > s.under
        IN  [leaf |-> [s EXCEPT !.adds = IF counts THEN @ \cup {b} ELSE @, !.held = @ \ {b}, !.named = @ \ {b}, !.over = @ \cup {b}],
             clock |-> t]

\* The copy has no clock of the source's, so it leaves the row where it is. What is below it stays below.
EndOnCopy(c, s, b) ==
    IF b \in s.over THEN s
    ELSE LET after == End(c, s, b, 0).leaf
         IN  IF Removes(c, b) THEN [after EXCEPT !.under = Max(s.under, At(c, b))] ELSE after

\* The source applies what is decided before it writes or reads the row.
RECURSIVE Ahead(_, _, _)
Ahead(c, s, t) ==
    LET decided == {b \in s.held : Decided(c, b)}
    IN  IF decided = {} THEN [leaf |-> s, clock |-> t]
        ELSE LET next == End(c, s, Least(decided), t) IN Ahead(c, next.leaf, next.clock)

---------------------------------------------------------------------------
\* The copy's log, and what the copy does with what it is sent. A side is the copy's leaf with its log.

Record(what, b, s, names) ==
    [what |-> what, call |-> b, row |-> Row(s), open |-> s.held \cup s.named, names |-> names]
Side == [leaf |-> copy, log |-> log]

PassEnd(c, side, b) ==
    LET after == EndOnCopy(c, side.leaf, b)
        added == IF b \in after.adds \ side.leaf.adds THEN <<Record("add", b, NewLeaf, {})>> ELSE <<>>
    IN  IF b \in side.leaf.over THEN side
        ELSE [leaf |-> after, log |-> side.log \o added \o <<Record("end", b, NewLeaf, {})>>]

\* A row comes, with the names of the changes that are open at the source.
KeptBeside(c, s, row, names) ==
    IF row.under > s.under THEN {a \in s.adds : a \in names \/ At(c, a) > row.under} \cup row.adds
    ELSE IF row.under = s.under THEN s.adds \cup row.adds
    ELSE s.adds \cup {a \in row.adds : At(c, a) > s.under}
StillOpen(c, s, row, names) == {h \in s.held : Removes(c, h) \/ h \in names \/ At(c, h) >= row.under}
StillNamed(c, s, row, names) == {n \in s.named : n \in names \/ At(c, n) >= row.under}
NewNames(c, s, held, names) ==
    {b \in names \ (held \cup s.over \cup s.named) : ~\E v \in s.over : Removes(c, v) /\ At(c, v) > At(c, b)}
PassRow(c, side, row, names) ==
    LET s == side.leaf
        held == StillOpen(c, s, row, names)
        after == [base |-> IF row.under > s.under THEN row.base ELSE s.base,
                  adds |-> KeptBeside(c, s, row, names),
                  under |-> Max(s.under, row.under),
                  held |-> held,
                  named |-> StillNamed(c, s, row, names) \cup NewNames(c, s, held, names),
                  over |-> s.over]
    IN  IF row.under < s.under /\ KeptBeside(c, s, row, names) = s.adds THEN side
        ELSE [leaf |-> after, log |-> Append(side.log, Record("row", 0, after, names))]

\* An opening reads the log in order and applies the ends when it has read all, in any order.
Read(c, s, e) ==
    CASE e.what = "prepare" -> [s EXCEPT !.held = @ \cup {e.call}]
      [] e.what = "add" -> [s EXCEPT !.adds = @ \cup {e.call}, !.held = @ \ {e.call}, !.named = @ \ {e.call}, !.over = @ \cup {e.call}]
      [] e.what = "end" -> s
      [] e.what = "row" ->
            LET held == {h \in s.held : Removes(c, h) \/ At(c, h) > e.row.under \/ h \in e.open}
            IN  [base |-> e.row.base, adds |-> e.row.adds, under |-> e.row.under, held |-> held,
                 named |-> {n \in s.named : At(c, n) > e.row.under \/ n \in e.open} \cup (e.names \ (held \cup s.over)), over |-> s.over]

RECURSIVE ReadFrom(_, _, _, _)
ReadFrom(c, s, l, p) == IF p > Len(l) THEN s ELSE ReadFrom(c, Read(c, s, l[p]), l, p + 1)

RECURSIVE Settled(_, _, _)
Settled(c, s, ends) ==
    IF ends = {} THEN {s}
    ELSE UNION {Settled(c, IF Removes(c, b) \/ b \in s.held \cup s.named THEN EndOnCopy(c, s, b) ELSE s, ends \ {b}) : b \in ends}

EndsIn(l) == {l[p].call : p \in {q \in 1..Len(l) : l[q].what = "end"}}
Openings == {[s EXCEPT !.over = copy.over] : s \in Settled(call, ReadFrom(call, NewLeaf, log, 1), EndsIn(log))}

---------------------------------------------------------------------------
\* The properties: of the source, of the copy's leaf, and of a leaf of the copy that would open now.

CopyLeaves == IF phase = "sent" THEN {copy} \cup Openings ELSE {copy}
AllTold == \A i \in Calls(call) : Decided(call, i) => call[i].atCopy
SourceIsRight == AllTold => Shown(source) = Right
CopyIsRight == AllTold /\ phase = "sent" => \A s \in CopyLeaves : Shown(s) = Right

\* A batch whose end the copy has had is not waited for by its name: nothing would come any more.
WaitsForNothing == \A s \in CopyLeaves : \A b \in s.named : ~call[b].atCopy

Init ==
    /\ call = <<>>
    /\ turn = 0
    /\ clock = 0
    /\ source = NewLeaf
    /\ copy = NewLeaf
    /\ log = <<>>
    /\ phase = "before"
    /\ page = NoPage
    /\ opens = 0

---------------------------------------------------------------------------
Next1 == Len(call) + 1
Begun(kinds) == Cardinality({i \in Calls(call) : call[i].kind \in kinds})
IsPassing == phase # "before"
CopyIs(side) == copy' = side.leaf /\ log' = side.log

Prepare(kind) ==
    /\ Begun(BatchKinds) < MaxBatches
    /\ call' = Append(call, [kind |-> kind, at |-> clock + 1, decided |-> 0, atSource |-> FALSE, atCopy |-> FALSE])
    /\ clock' = clock + 1
    /\ source' = [source EXCEPT !.held = @ \cup {Next1}]
    /\ IF IsPassing
       THEN CopyIs([leaf |-> [copy EXCEPT !.held = @ \cup {Next1}], log |-> Append(log, Record("prepare", Next1, NewLeaf, {}))])
       ELSE UNCHANGED <<copy, log>>
    /\ UNCHANGED <<turn, phase, page, opens>>

\* Somebody changes, writes or deletes the key without a batch. The source passes the whole row on.
Direct(kind) ==
    /\ Begun(DirectKinds) < MaxDirect
    /\ LET ready == Ahead(call, source, clock)
           now == ready.clock + 1
           after == IF kind = "add" THEN [ready.leaf EXCEPT !.adds = @ \cup {Next1}]
                    ELSE [ready.leaf EXCEPT !.base = Next1, !.adds = {}, !.under = now]
           calls == Append(call, [kind |-> kind, at |-> now, decided |-> turn + 1, atSource |-> TRUE, atCopy |-> TRUE])
       IN  /\ call' = calls
           /\ clock' = now
           /\ source' = after
           /\ IF IsPassing THEN CopyIs(PassRow(calls, Side, Row(after), OpenChanges(calls, after))) ELSE UNCHANGED <<copy, log>>
    /\ turn' = turn + 1
    /\ UNCHANGED <<phase, page, opens>>

Decide(b) ==
    /\ ~Decided(call, b)
    /\ call' = [call EXCEPT ![b].decided = turn + 1]
    /\ turn' = turn + 1
    /\ UNCHANGED <<clock, source, copy, log, phase, page, opens>>

\* The end reaches the source. A source that does not pass on yet leaves nothing to tell.
EndAtSource(b) ==
    /\ Decided(call, b)
    /\ ~call[b].atSource
    /\ LET after == IF b \in source.held THEN End(call, source, b, clock) ELSE [leaf |-> source, clock |-> clock]
       IN  source' = after.leaf /\ clock' = after.clock
    /\ call' = [call EXCEPT ![b].atSource = TRUE, ![b].atCopy = ~IsPassing]
    /\ UNCHANGED <<turn, copy, log, phase, page, opens>>

\* Then the source passes it on, and after it the row, if the end has left that newer than the prepare.
SendsRowAfter(b) == source.under > At(call, b) \/ (Removes(call, b) /\ source.adds # {})
EndAtCopy(b) ==
    /\ call[b].atSource
    /\ ~call[b].atCopy
    /\ call' = [call EXCEPT ![b].atCopy = TRUE]
    /\ LET ended == PassEnd(call, Side, b)
       IN  CopyIs(IF SendsRowAfter(b) THEN PassRow(call, ended, Row(source), OpenChanges(call, source)) ELSE ended)
    /\ UNCHANGED <<turn, clock, source, phase, page, opens>>

\* The copy begins: from now on the source passes on what comes.
Mirror ==
    /\ phase = "before"
    /\ phase' = "passing"
    /\ UNCHANGED <<call, turn, clock, source, copy, log, page, opens>>

\* What was prepared before is passed on: a decided batch with its end, and then the open ones. For a coordinator of v10.6.0 the source
\* applies the decided ones first (applied).
RECURSIVE PassEnds(_, _, _)
PassEnds(c, side, bs) == IF bs = {} THEN side ELSE PassEnds(c, PassEnd(c, side, Least(bs)), bs \ {Least(bs)})
RECURSIVE PassPrepares(_, _)
PassPrepares(l, bs) == IF bs = {} THEN l ELSE PassPrepares(Append(l, Record("prepare", Least(bs), NewLeaf, {})), bs \ {Least(bs)})
\* A value or delete under a newer row is not passed on. A change is, unless the copy's row has settled it.
IsReplaced(c, s, b) == Removes(c, b) /\ (At(c, b) < s.under \/ \E a \in s.adds : At(c, a) > At(c, b))
Counts(c, s, b) == Removes(c, b) \/ b \in s.named \/ At(c, b) > s.under
Sweep(applied) ==
    /\ phase = "passing"
    /\ LET ready == IF applied THEN Ahead(call, source, clock) ELSE [leaf |-> source, clock |-> clock]
           swept == {b \in ready.leaf.held : ~IsReplaced(call, ready.leaf, b)}
           ended == PassEnds(call, Side, {b \in swept : Decided(call, b)})
           more == {b \in swept \ (ended.leaf.held \cup ended.leaf.over) : Counts(call, ended.leaf, b)}
       IN  /\ source' = ready.leaf
           /\ clock' = ready.clock
           /\ CopyIs([leaf |-> [ended.leaf EXCEPT !.held = @ \cup more, !.named = @ \ more], log |-> PassPrepares(ended.log, more)])
    /\ phase' = "swept"
    /\ UNCHANGED <<call, turn, page, opens>>

ReadPage ==
    /\ phase = "swept"
    /\ LET ready == Ahead(call, source, clock)
       IN  /\ source' = ready.leaf
           /\ clock' = ready.clock
           /\ page' = [row |-> Row(ready.leaf), names |-> OpenChanges(call, ready.leaf)]
    /\ phase' = "read"
    /\ UNCHANGED <<call, turn, copy, log, opens>>

\* The page of a resize leaves a deleted row out.
SendPage ==
    /\ phase = "read"
    /\ CopyIs(IF Resize /\ IsDeleted(call, page.row) THEN Side ELSE PassRow(call, Side, page.row, page.names))
    /\ phase' = "sent"
    /\ page' = NoPage
    /\ UNCHANGED <<call, turn, clock, source, opens>>

\* The copy's leaf stops and opens again.
Reopen ==
    /\ phase = "sent"
    /\ opens < MaxOpens
    /\ copy' \in Openings
    /\ opens' = opens + 1
    /\ UNCHANGED <<call, turn, clock, source, log, phase, page>>

Stutter == UNCHANGED vars

Next ==
    \/ \E kind \in BatchKinds : Prepare(kind)
    \/ \E kind \in DirectKinds : Direct(kind)
    \/ \E b \in Calls(call) : Decide(b)
    \/ \E b \in Calls(call) : EndAtSource(b)
    \/ \E b \in Calls(call) : EndAtCopy(b)
    \/ Mirror
    \/ \E applied \in BOOLEAN : Sweep(applied)
    \/ ReadPage
    \/ SendPage
    \/ Reopen
    \/ Stutter

Spec == Init /\ [][Next]_vars
====