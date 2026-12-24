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
\* The rule. The record a division writes holds all that the old leaf had at its stamp. It is never
\* weighed by its bytes against a row with the same stamp.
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
    divided   \* the records in the log when it did, or -1

vars == <<n, call, clock, row, recent, under, below, unsure, wal, sent, divided>>
known == <<recent, under, below, unsure>>
division == <<sent, divided>>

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
    /\ divided \in -1..Len(wal)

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

\* The record of the division meets a row with the same stamp, both live.
SameStamp(r, v) == [v EXCEPT !.shows = @ \cup r.shows]
ReadTransfer(s) ==
    LET r == s.row
    IN  [s EXCEPT !.row = IF sent.ts # r.ts THEN Merge(r, sent)
                          ELSE IF r.deleted THEN r ELSE IF sent.deleted THEN sent ELSE SameStamp(r, sent)]

IsRange(k) == wal[k] # Transfer /\ call[wal[k]].kind = "range"
ReadRecord(s, k) ==
    IF wal[k] = Transfer THEN ReadTransfer(s)
    ELSE IF call[wal[k]].kind = "change" THEN ReadChange(s, wal[k]) ELSE ReadDelete(s, wal[k])
RECURSIVE Read(_, _, _, _)
\* ranges: "with" the other records, "without" them, or "only" them.
Read(s, from, k, ranges) ==
    IF k > Len(wal) THEN s
    ELSE Read(IF k <= from \/ (IsRange(k) /\ ranges = "without") \/ (~IsRange(k) /\ ranges = "only") THEN s
              ELSE ReadRecord(s, k), from, k + 1, ranges)
\* The range deletes lie in the counter's partition of the log and are read in place, or in another one
\* that has a position of its own and is read last.
InPlace(s, p) == Read(s, p, 1, "with").row
ReadLast(s, p, q) == Read(Read(s, p, 1, "without"), q, 1, "only").row

\* Without a snapshot it starts where the old leaf could prove that it had read, and with one where that
\* claims to have read, which can be any place.
Openings ==
    {InPlace(New, p) : p \in 0..divided} \cup {ReadLast(New, p, q) : p \in 0..divided, q \in 0..divided}
    \cup {InPlace(Stored, p) : p \in 0..Len(wal)}
    \cup {ReadLast(Stored, p, q) : p \in 0..Len(wal), q \in 0..Len(wal)}

\* While no call is under way, the new leaf opens with every amount it had, and with no other.
NothingIsLost == (Quiet /\ divided >= 0) => \A r \in Openings : row.shows \subseteq r.shows
NothingComesBack == (Quiet /\ divided >= 0) => \A r \in Openings : r.shows \subseteq row.shows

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

---------------------------------------------------------------------------
\* The calls, on the leaf that has the key.

Begin(c) ==
    /\ n' = n + 1
    /\ call' = [call EXCEPT ![n + 1] = c]
    /\ clock' = Next8(clock)
    /\ UNCHANGED <<row, recent, below, unsure, wal, division>>

\* A change waits while a delete is being logged, and names the delete it is made on.
BeginChange ==
    /\ n < MaxCalls
    /\ ~BeingDeleted
    /\ LET on == DeleteUnder(row, recent, under)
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
    /\ UNCHANGED <<n, clock, row, known, division>>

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
    /\ UNCHANGED <<n, recent, unsure, wal, division>>

LandDelete(i) ==
    /\ call[i].kind \in Deletes /\ call[i].phase = "logged"
    /\ row' = Merge(row, Tomb(call[i].ts))
    /\ recent' = Max(recent, call[i].ts)
    /\ call' = [call EXCEPT ![i].phase = "done"]
    /\ UNCHANGED <<n, clock, under, below, unsure, wal, division>>

\* The leaf divides. It waits for the calls it has admitted, and holds new ones back. The new leaf gets
\* the row and the clock, but not what the old one knew of deletes.
Divide ==
    /\ divided = -1
    /\ Quiet
    /\ row.ts # 0
    /\ divided' = Len(wal)
    /\ sent' = row
    /\ wal' = Append(wal, Transfer)
    /\ recent' = 0
    /\ under' = 0
    /\ below' = 0
    /\ unsure' = row.ts
    /\ UNCHANGED <<n, call, clock, row>>

Stutter == UNCHANGED vars

Next ==
    \/ BeginChange
    \/ \E kind \in Deletes : BeginDelete(kind)
    \/ \E i \in Calls : StoreRecord(i)
    \/ \E i \in Calls : LandChange(i)
    \/ \E i \in Calls : LandDelete(i)
    \/ Divide
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
