---- MODULE DivisionTransfer ----
EXTENDS Integers, FiniteSets, Sequences

\* A counter that a division hands to a new leaf, and what that leaf shows when it opens again (#7080).
\*
\* The old leaf writes the whole row to the log once more, with the stamp the row had. The new leaf
\* starts to read at a position the old one could prove, which can lie before the last increases.
\* So it can read such an increase first, as a row with that one amount, and then the whole row with
\* the same stamp. The two were compared as plain values, where the larger bytes win, and the amounts
\* that only the whole row has were lost.
\*
\* The rule. The record of a division names the delete that lies under the row, and so does every
\* increase. A leaf that reads such a record drops it if what it holds was deleted since, and otherwise
\* joins it with its row, whatever the two stamps say. Each part is needed. The row can be newer than the
\* record without having all that it has: two increases can stand in the log in the other order. The
\* record can lack an increase that was still being logged when the old leaf had opened again. And the
\* new leaf can have read a deleted increase and not its delete, which looks just the same.
\*
\* One counter, one division. Before it the old leaf has the key, after it the new one. The calls and
\* the way a change is read are those of WalDeleteOrder, for one key and without batches. A row is
\* named by the increases it shows. See DivisionTransferRefinement.md.
CONSTANTS MaxCalls

Calls == 1..MaxCalls
Deletes == {"range", "delete"}
Transfer == 0   \* its record in the log; the others are the numbers of their calls

VARIABLES
    n,        \* the calls begun so far
    call,     \* per call: kind, phase, stamp, the delete a change names (0: none), and what it read
    clock,    \* the clock of the leaf that has the key
    row,      \* that leaf's row
    recent,   \* the newest delete it remembers, or 0
    under,    \* the delete its next change has to name, or 0
    below,    \* the newest delete below its live row that it knows of, or 0
    unsure,   \* up to this stamp it does not know whether the counter had been deleted
    wal,      \* the log, in its order
    sent,     \* the row the division has handed over
    divided,  \* the records in the log when it did, or -1
    proven,   \* how far the old leaf could prove then that it had read
    late,     \* the increase that was being logged when the old leaf opened again, or 0
    found,    \* a leaf has read it since
    named,    \* the delete under the row that was handed over, or 0
    wrong     \* ghost: with that row the new leaf did not show what it should

vars == <<n, call, clock, row, recent, under, below, unsure, wal, sent, divided, proven, late, found, named, wrong>>
known == <<recent, under, below, unsure>>
division == <<sent, divided, proven>>
gap == <<late, found, named, wrong>>

Next8(t) == ((t \div 8) + 1) * 8
Max(x, y) == IF x > y THEN x ELSE y
Empty == [ts |-> 0, deleted |-> FALSE, shows |-> {}]
Tomb(t) == [ts |-> t, deleted |-> TRUE, shows |-> {}]
Live(r) == r.shows # {}
Merge(r, v) == IF v.ts > r.ts THEN v ELSE r
NoCall == [kind |-> "none", phase |-> "new", ts |-> 0, on |-> 0, read |-> {}]

InFlight(i) == call[i].phase \in {"stamped", "logged"}
Quiet == \A i \in Calls : ~InFlight(i)
BeingDeleted == \E d \in Calls : InFlight(d) /\ call[d].kind \in Deletes

TypeOK ==
    /\ n \in 0..MaxCalls
    /\ \A i \in Calls : /\ call[i].kind \in {"none", "change"} \cup Deletes
                        /\ call[i].phase \in {"new", "stamped", "logged", "done"}
                        /\ call[i].on <= clock /\ call[i].read \subseteq 1..n
    /\ row.shows \subseteq 1..n /\ (row.deleted => row.shows = {}) /\ row.ts <= clock
    /\ recent <= clock /\ under <= clock /\ below <= clock /\ unsure <= clock
    /\ Len(wal) <= MaxCalls + 1
    /\ sent.shows \subseteq 1..n
    /\ divided \in -1..Len(wal) /\ proven \in 0..Len(wal)
    /\ late \in 0..n /\ found \in BOOLEAN

\* The delete that the next change has to name, and the one it then lies on.
DeleteUnder(r, mem, left) == IF r.deleted THEN r.ts ELSE IF r.ts = 0 /\ mem # 0 THEN mem ELSE left
Under(r, mem, old) == Max(old, IF r.deleted THEN r.ts ELSE IF r.ts = 0 THEN mem ELSE 0)

---------------------------------------------------------------------------
\* What an opening of the new leaf makes of the log.
New == [row |-> Empty, recent |-> 0, below |-> 0, unsure |-> 0]
Stored == [row |-> row, recent |-> 0, below |-> below, unsure |-> unsure]

Outdated(s, c) ==
    \/ c.ts < s.below /\ c.on < s.below
    \/ s.below = 0 /\ c.ts <= s.unsure /\ Live(s.row) /\ c.ts < s.row.ts
ReadChange(s, i) ==
    LET c == call[i]
        was == s.row
        mem == Max(s.recent, c.on)
    IN  IF Outdated(s, c) THEN [s EXCEPT !.below = Max(@, c.on)]
        ELSE IF c.ts < s.recent THEN [s EXCEPT !.row = Merge(@, Tomb(s.recent))]
        ELSE LET base == IF c.on # 0 /\ Live(was) /\ was.ts < c.on THEN Tomb(c.on) ELSE was
                 now == [ts |-> IF Live(base) /\ base.ts >= c.ts /\ i \notin base.shows THEN base.ts + 1 ELSE c.ts,
                         deleted |-> FALSE, shows |-> base.shows \cup {i}]
             IN  [s EXCEPT !.row = Merge(base, now), !.recent = mem, !.below = Under(base, mem, Max(@, c.on))]

\* A range delete touches only a row that is there, and is remembered.
ReadDelete(s, d) ==
    IF call[d].kind = "delete" THEN [s EXCEPT !.row = Merge(@, Tomb(call[d].ts))]
    ELSE [s EXCEPT !.row = IF @.ts # 0 THEN Merge(@, Tomb(call[d].ts)) ELSE @, !.recent = Max(@, call[d].ts)]

\* The record of the division. The joined row keeps the record's stamp, unless the leaf's own is as new.
Joined(r, v) == LET both == r.shows \cup v.shows
                IN  [ts |-> IF r.ts < v.ts THEN v.ts ELSE IF both = r.shows THEN r.ts ELSE r.ts + 1,
                     deleted |-> FALSE, shows |-> both]
MayJoin(r, v) == TRUE
Dropped(s) == Outdated(s, [ts |-> sent.ts, on |-> named])
OverDeleted(r) == IF r.ts = sent.ts /\ ~r.deleted THEN sent ELSE Merge(r, sent)
ReadTransfer(s) ==
    LET r == s.row
        base == IF named # 0 /\ Live(r) /\ r.ts < named THEN Tomb(named) ELSE r
    IN  IF sent.deleted THEN [s EXCEPT !.row = OverDeleted(r)]
        ELSE IF Dropped(s) THEN s
        ELSE [s EXCEPT !.row = IF Live(base) /\ MayJoin(base, sent) THEN Joined(base, sent) ELSE Merge(base, sent),
                       !.recent = Max(@, named), !.below = Max(@, named)]
\* The same row as it arrives on the new leaf, which can have read some of the log before. Without a row of
\* its own the leaf only stores it and notes the delete.
OverARow(s) == ReadTransfer(s)
Arrive(s) ==
    IF sent.deleted THEN [s EXCEPT !.row = OverDeleted(@)]
    ELSE IF s.row.ts = 0 THEN [s EXCEPT !.row = sent, !.below = Max(@, named)]
    ELSE OverARow(s)

KindOf(k) == IF wal[k] = Transfer THEN "transfer" ELSE call[wal[k]].kind
All == {"change", "delete", "range", "transfer"}
RECURSIVE Go(_, _, _, _)
\* Reads the records of these kinds from the k-th to the last.
Go(s, k, last, kinds) ==
    IF k > last THEN s
    ELSE Go(IF KindOf(k) \notin kinds THEN s
            ELSE IF KindOf(k) = "transfer" THEN ReadTransfer(s)
            ELSE IF KindOf(k) = "change" THEN ReadChange(s, wal[k]) ELSE ReadDelete(s, wal[k]),
            k + 1, last, kinds)
\* The range deletes lie in the counter's partition of the log and are read in place, or in another one
\* that has a position of its own and is read last.
InPlace(s, p) == Go(s, p + 1, Len(wal), All).row
ReadLast(s, p, q) == Go(Go(s, p + 1, Len(wal), All \ {"range"}), q + 1, Len(wal), {"range"}).row

\* A leaf that has not read the late increase has read no further than up to it.
Place(i) == CHOOSE k \in 1..Len(wal) : wal[k] = i
HasRead == IF late # 0 /\ ~found THEN Place(late) - 1 ELSE Len(wal)

\* Without a snapshot it starts at a position the old leaf could prove, and with one where that claims to
\* have read, which can be any place before.
Openings ==
    {InPlace(New, p) : p \in 0..proven} \cup {ReadLast(New, p, q) : p \in 0..proven, q \in 0..divided}
    \cup {InPlace(Stored, p) : p \in 0..HasRead}
    \cup {ReadLast(Stored, p, q) : p \in 0..HasRead, q \in 0..Len(wal)}

\* The row arrives on a leaf that shows no more and no less than it should.
ArrivalIsRight == ~wrong

\* The late increase counts, unless a newer delete has removed it.
Owed == IF late # 0 /\ \A d \in Calls : call[d].kind \in Deletes => call[d].ts < call[late].ts THEN {late} ELSE {}
LateIncreaseCounts == (Quiet /\ found) => Owed \subseteq row.shows

\* While no call is under way, the new leaf opens with every amount it had, and with no other.
NothingIsLost == (Quiet /\ divided >= 0) => \A r \in Openings : (row.shows \cup Owed) \subseteq r.shows
NothingComesBack == (Quiet /\ divided >= 0) => \A r \in Openings : r.shows \subseteq (row.shows \cup Owed)

Init ==
    /\ n = 0
    /\ call = [i \in Calls |-> NoCall]
    /\ clock = 0
    /\ row = Empty
    /\ recent = 0
    /\ under = 0
    /\ below = 0
    /\ unsure = 0
    /\ wal = <<>>
    /\ sent = Empty
    /\ divided = -1
    /\ proven = 0
    /\ late = 0
    /\ found = FALSE
    /\ named = 0
    /\ wrong = FALSE

---------------------------------------------------------------------------
\* The calls, on the leaf that has the key.

Begin(c) ==
    /\ n' = n + 1
    /\ call' = [call EXCEPT ![n + 1] = c]
    /\ clock' = Next8(clock)
    /\ UNCHANGED <<row, recent, below, unsure, wal, division, gap>>

\* A change waits while a delete is being logged, and names the delete under the row.
Names == Max(DeleteUnder(row, recent, under), below)
BeginChange ==
    /\ n < MaxCalls
    /\ ~BeingDeleted
    /\ LET on == Names
       IN  /\ Begin([kind |-> "change", phase |-> "stamped", ts |-> Next8(clock), on |-> on, read |-> row.shows])
           /\ under' = on

\* A delete that finds nothing ends at once and is left out.
BeginDelete(kind) ==
    /\ n < MaxCalls
    /\ Live(row)
    /\ Begin([NoCall EXCEPT !.kind = kind, !.phase = "stamped", !.ts = Next8(clock)])
    /\ UNCHANGED under

StoreRecord(i) ==
    /\ call[i].phase = "stamped"
    /\ call' = [call EXCEPT ![i].phase = "logged"]
    /\ wal' = Append(wal, i)
    /\ UNCHANGED <<n, clock, row, known, division, gap>>

\* The change is added to what the row holds now, or is deleted if a newer delete has come between.
LandChange(i) ==
    /\ call[i].kind = "change" /\ call[i].phase = "logged"
    /\ LET c == call[i]
           base == IF Live(row) THEN row.shows ELSE c.read
           t == IF ~Live(row) \/ row.ts < c.ts THEN c.ts ELSE IF BeingDeleted THEN row.ts ELSE Next8(clock)
       IN  /\ IF row.deleted /\ row.ts > c.ts THEN UNCHANGED <<row, clock>>
              ELSE IF c.ts < recent THEN row' = Merge(row, Tomb(recent)) /\ UNCHANGED clock
                   ELSE row' = [ts |-> t, deleted |-> FALSE, shows |-> base \cup {i}] /\ clock' = Max(clock, t)
           /\ under' = IF c.on # 0 /\ under = c.on THEN 0 ELSE under
           /\ below' = IF c.ts < recent THEN below ELSE Under(row, recent, Max(below, c.on))
    /\ call' = [call EXCEPT ![i].phase = "done"]
    /\ UNCHANGED <<n, recent, unsure, wal, division, gap>>

LandDelete(i) ==
    /\ call[i].kind \in Deletes /\ call[i].phase = "logged"
    /\ row' = Merge(row, Tomb(call[i].ts))
    /\ recent' = Max(recent, call[i].ts)
    /\ call' = [call EXCEPT ![i].phase = "done"]
    /\ UNCHANGED <<n, clock, under, below, unsure, wal, division, gap>>

\* The old leaf stops while an increase is being logged, and opens again before that is stored for good.
\* It has every other record. Nobody waits for the increase any more, but it is in the log.
Reopen(i) ==
    /\ divided = -1 /\ late = 0
    /\ call[i].kind = "change" /\ call[i].phase = "logged"
    /\ \A j \in Calls \ {i} : ~InFlight(j)
    /\ call' = [call EXCEPT ![i].phase = "done"]
    /\ late' = i
    /\ recent' = 0
    /\ under' = below
    /\ UNCHANGED <<n, clock, row, below, unsure, wal, division, found, named, wrong>>

\* The leaf that has the key reads on and finds it.
FindLate ==
    /\ late # 0 /\ ~found /\ Quiet
    /\ LET s == ReadChange([row |-> row, recent |-> recent, below |-> below, unsure |-> unsure], late)
       IN  /\ row' = s.row
           /\ recent' = s.recent
           /\ below' = s.below
           /\ clock' = Max(clock, s.row.ts)
    /\ found' = TRUE
    /\ UNCHANGED <<n, call, under, unsure, wal, division, late, named, wrong>>

\* The leaf divides. It waits for the calls it has admitted, and holds new ones back. The new leaf reads
\* the log from the position it was given, p, to the m-th record, and the range deletes in the other
\* partition from q on. Then the row arrives, with the delete under it and with the limit up to which the
\* old leaf did not know the deletes.
LimitOfNewLeaf == unsure
ReadBefore(p, m) == {Go(New, p + 1, m, All)}
    \cup {Go(Go(New, p + 1, m, All \ {"range"}), q + 1, Len(wal), {"range"}) : q \in 0..Len(wal)}
Divide ==
    /\ divided = -1
    /\ Quiet
    /\ row.ts # 0
    /\ divided' = Len(wal)
    /\ proven' = HasRead
    /\ sent' = row
    /\ named' = IF row.deleted THEN 0 ELSE below
    /\ wal' = Append(wal, Transfer)
    /\ \E p \in 0..HasRead : \E m \in p..Len(wal) : \E before \in ReadBefore(p, m) :
          LET s == Arrive(before)'
              reads == late # 0 /\ (found \/ m >= Place(late))
          IN  /\ recent' = s.recent
              /\ row' = s.row
              /\ below' = s.below
              /\ clock' = Max(clock, s.row.ts)
              /\ found' = reads
              /\ wrong' = (s.row.shows # row.shows \cup (IF reads THEN Owed ELSE {}))
    /\ under' = 0
    /\ unsure' = LimitOfNewLeaf
    /\ UNCHANGED <<n, call, late>>

Stutter == UNCHANGED vars

Next ==
    \/ BeginChange
    \/ \E kind \in Deletes : BeginDelete(kind)
    \/ \E i \in Calls : StoreRecord(i)
    \/ \E i \in Calls : LandChange(i)
    \/ \E i \in Calls : LandDelete(i)
    \/ \E i \in Calls : Reopen(i)
    \/ FindLate
    \/ Divide
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
