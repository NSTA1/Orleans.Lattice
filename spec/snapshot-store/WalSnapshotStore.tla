---- MODULE WalSnapshotStore ----
EXTENDS Integers, FiniteSets

\* A leaf saves its rows as a snapshot, and the log below the snapshot is then trimmed. The
\* snapshot is kept by a store grain with a memory of its own (#6999, #7000).
\*
\* Two things went wrong. When a write of the snapshot failed, the store left the new
\* snapshot in memory. A leaf that opened again took it for a stored one and gave the log up
\* to it free. And when the store was replaced in the middle of a snapshot that is sent in
\* several calls, the new store counted from zero. The save was then stored as whole, without
\* its first part.
\*
\* The rules. After a failed write the store goes back to the snapshot it had, and reads the
\* stored row again before it answers or saves, because the write may have landed after all.
\* Parts that such a write names are not written over. And the leaf compares the place at which
\* each part was stored with the one it expects, and gives the save up if they differ.
\*
\* One leaf, one store, one part of the log. Every write is a new row, and its number is its
\* place in the log. See Refinement.md.
CONSTANTS MaxWrites, MaxRuns, MaxEnds

VARIABLES
    head,     \* writes in the log so far
    trim,     \* the log up to here is gone
    pin,      \* the log up to here may go. It never comes down
    row,      \* the stored snapshot
    parts,    \* per run: the stored parts
    late,     \* a failed write that may still land. If it is not fresh, the row has changed since
    up,       \* the store grain is active
    known,    \* its memory says what is stored
    man,      \* the snapshot in its memory
    unsure,   \* runs that a failed write names
    run,      \* the run it is taking parts for, or 0
    count,    \* the parts it has counted in that run
    leaf,     \* the leaf is open
    cov,      \* what the leaf takes for stored
    phase,    \* "idle", or "sending" while it sends a snapshot in parts
    want,     \* what that snapshot covers
    cut,      \* where its first part ends
    next,     \* the part to send next
    ends      \* times the store grain has gone away

log == <<head, trim, pin>>
stored == <<row, parts, late>>
store == <<up, known, man, unsure, run, count>>
send == <<phase, want, cut, next>>
vars == <<log, stored, store, leaf, cov, send, ends>>

Runs == 1..MaxRuns
Rows == 1..MaxWrites
Nothing == [cov |-> 0, run |-> 0, count |-> 0, rows |-> {}]
NoWrite == [snap |-> Nothing, fresh |-> FALSE]
NoParts == [i \in 0..1 |-> {}]
Snapshots == [cov : 0..MaxWrites, run : 0..MaxRuns, count : 0..2, rows : SUBSET Rows]

\* The rows of a snapshot: they are in it, or in its parts.
RowsOf(m) == IF m.count = 0 THEN m.rows ELSE UNION {parts[m.run][i] : i \in 0..(m.count - 1)}

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
\* The newest run that a snapshot has named, stored or not.
Newest == Max({man.run} \cup unsure)
Answers == up /\ known

---------------------------------------------------------------------------
TypeOK ==
    /\ head \in 0..MaxWrites
    /\ trim \in 0..MaxWrites
    /\ pin \in 0..MaxWrites
    /\ row \in Snapshots
    /\ parts \in [Runs -> [0..1 -> SUBSET Rows]]
    /\ late \in [snap : Snapshots, fresh : BOOLEAN]
    /\ up \in BOOLEAN
    /\ known \in BOOLEAN
    /\ man \in Snapshots
    /\ unsure \subseteq Runs
    /\ run \in 0..MaxRuns
    /\ count \in 0..2
    /\ leaf \in BOOLEAN
    /\ cov \in 0..MaxWrites
    /\ phase \in {"idle", "sending"}
    /\ want \in 0..MaxWrites
    /\ cut \in 0..MaxWrites
    /\ next \in 0..2
    /\ ends \in 0..MaxEnds

\* The stored snapshot and the log together have every write: no gap lies between them, and
\* the snapshot claims no write that is still to come.
StoredReachesTheLog == trim <= row.cov /\ row.cov <= head

\* A snapshot has every row that it claims, as stored and as the store answers with it.
SnapshotIsWhole ==
    /\ RowsOf(row) = 1..row.cov
    /\ Answers => RowsOf(man) = 1..man.cov

\* The store never answers with a snapshot that is not stored.
AnswerIsStored == Answers => man.cov <= row.cov

\* A leaf that opens finds a snapshot that reaches the log. Otherwise it refuses every call.
LeafCanOpen == Answers => trim <= man.cov

\* The log is given free only up to the stored snapshot.
PinIsCovered == pin <= row.cov

SendingEnds == phase = "sending" ~> phase = "idle"

---------------------------------------------------------------------------
Init ==
    /\ head = 0
    /\ trim = 0
    /\ pin = 0
    /\ row = Nothing
    /\ parts = [r \in Runs |-> NoParts]
    /\ late = NoWrite
    /\ up = FALSE
    /\ known = TRUE
    /\ man = Nothing
    /\ unsure = {}
    /\ run = 0
    /\ count = 0
    /\ leaf = TRUE
    /\ cov = 0
    /\ phase = "idle"
    /\ want = 0
    /\ cut = 0
    /\ next = 0
    /\ ends = 0

---------------------------------------------------------------------------
\* The log.

Write ==
    /\ leaf
    /\ head < MaxWrites
    /\ head' = head + 1
    /\ UNCHANGED <<trim, pin, stored, store, leaf, cov, send, ends>>

\* The leaf gives the log free up to what it takes for stored.
PublishPin ==
    /\ leaf
    /\ cov > pin
    /\ pin' = cov
    /\ UNCHANGED <<head, trim, stored, store, leaf, cov, send, ends>>

Trim ==
    /\ trim < pin
    /\ trim' = pin
    /\ UNCHANGED <<head, pin, stored, store, leaf, cov, send, ends>>

---------------------------------------------------------------------------
\* The store.

\* The store writes snapshot m, and the write may fail. A write that is stored retires the
\* parts of the snapshot before it and those that failed writes name. A failed write has
\* landed all the same, or has not, or lands later. One write at a time is left to land.
Retired(m) == {r \in Runs : r \in unsure \cup {man.run} /\ ~(r = m.run /\ m.count > 0)}
Changed == [late EXCEPT !.fresh = FALSE]
WriteSucceeds(m) ==
    /\ row' = m
    /\ man' = m
    /\ known' = TRUE
    /\ unsure' = {}
    /\ late' = Changed
    /\ parts' = [r \in Runs |-> IF r \in Retired(m) THEN NoParts ELSE parts[r]]
WriteFails(m) ==
    /\ \/ row' = row /\ late' = late
       \/ row' = m /\ late' = Changed
       \/ row' = row /\ late = NoWrite /\ late' = [snap |-> m, fresh |-> TRUE]
    /\ man' = man
    /\ known' = FALSE
    /\ unsure' = unsure \cup (IF m.count > 0 THEN {m.run} ELSE {})
    /\ parts' = parts

StoreStarts ==
    /\ ~up
    /\ up' = TRUE
    /\ known' = TRUE
    /\ man' = row
    /\ unsure' = {}
    /\ run' = 0
    /\ count' = 0
    /\ UNCHANGED <<log, stored, leaf, cov, send, ends>>

\* It goes away between two calls, and its memory with it. The next call starts another one.
\* By then a write that failed has landed or never will (see the deliberate gaps). Parts that
\* no snapshot names stay behind and are never read, so the model drops them.
StoreEnds ==
    /\ up
    /\ ends < MaxEnds
    /\ ~late.fresh
    /\ up' = FALSE
    /\ ends' = ends + 1
    /\ parts' = [r \in Runs |-> IF r = row.run /\ row.count > 0 THEN parts[r] ELSE NoParts]
    /\ known' = TRUE
    /\ man' = Nothing
    /\ unsure' = {}
    /\ run' = 0
    /\ count' = 0
    /\ UNCHANGED <<log, row, late, leaf, cov, send>>

\* It reads the row again before it does anything else. While that fails, its calls fail.
StoreReadsAgain ==
    /\ up
    /\ ~known
    /\ known' = TRUE
    /\ man' = row
    /\ unsure' = {r \in unsure : r > row.run}
    /\ UNCHANGED <<log, stored, up, run, count, leaf, cov, send, ends>>

\* A write that was reported as failed is stored, if the row has not changed since.
LateWriteLands ==
    /\ late # NoWrite
    /\ row' = IF late.fresh THEN late.snap ELSE row
    /\ late' = NoWrite
    /\ UNCHANGED <<log, parts, store, leaf, cov, send, ends>>

---------------------------------------------------------------------------
\* The leaf.

\* It takes what the store answers with for stored, and reads the log from there.
LeafOpens ==
    /\ ~leaf
    /\ Answers
    /\ trim <= man.cov
    /\ leaf' = TRUE
    /\ cov' = man.cov
    /\ UNCHANGED <<log, stored, store, send, ends>>

LeafCloses ==
    /\ leaf
    /\ leaf' = FALSE
    /\ cov' = 0
    /\ phase' = "idle"
    /\ want' = 0
    /\ cut' = 0
    /\ next' = 0
    /\ UNCHANGED <<log, stored, store, ends>>

\* A snapshot in one piece.
Save ==
    /\ leaf
    /\ phase = "idle"
    /\ Answers
    /\ head > cov
    /\ LET m == [cov |-> head, run |-> Newest, count |-> 0, rows |-> 1..head]
       IN \/ WriteSucceeds(m) /\ cov' = head
          \/ WriteFails(m) /\ cov' = cov
    /\ UNCHANGED <<log, up, run, count, leaf, send, ends>>

\* A snapshot in two parts. The store first drops a run that an earlier save left open.
BeginSending ==
    /\ leaf
    /\ phase = "idle"
    /\ Answers
    /\ head > cov
    /\ head > 1
    /\ Newest < MaxRuns
    /\ phase' = "sending"
    /\ want' = head
    /\ cut' \in 1..(head - 1)
    /\ next' = 0
    /\ run' = 0
    /\ count' = 0
    /\ parts' = IF run = 0 THEN parts ELSE [parts EXCEPT ![run] = NoParts]
    /\ UNCHANGED <<log, row, late, up, known, man, unsure, leaf, cov, ends>>

\* The store puts the part at the next place of its run, and says at which. Without a run it
\* starts a new one. The leaf gives the save up if the place is not the one it expects.
SendPart ==
    /\ phase = "sending"
    /\ next < 2
    /\ Answers
    /\ LET r == IF run = 0 THEN Newest + 1 ELSE run
           place == IF run = 0 THEN 0 ELSE count
           part == IF next = 0 THEN 1..cut ELSE (cut + 1)..want
       IN /\ parts' = [parts EXCEPT ![r][place] = part]
          /\ run' = r
          /\ count' = place + 1
          /\ IF place = next
             THEN next' = next + 1 /\ UNCHANGED <<phase, want, cut>>
             ELSE phase' = "idle" /\ want' = 0 /\ cut' = 0 /\ next' = 0
    /\ UNCHANGED <<log, row, late, up, known, man, unsure, leaf, cov, ends>>

\* The store writes the snapshot over the parts it has counted. Without a run it refuses.
Commit ==
    /\ phase = "sending"
    /\ next = 2
    /\ Answers
    /\ LET m == [cov |-> want, run |-> run, count |-> count, rows |-> {}]
       IN \/ run = 0 /\ UNCHANGED <<row, man, known, unsure, late, parts, cov>>
          \/ run # 0 /\ WriteSucceeds(m) /\ cov' = want
          \/ run # 0 /\ WriteFails(m) /\ cov' = cov
    /\ run' = 0
    /\ count' = 0
    /\ phase' = "idle"
    /\ want' = 0
    /\ cut' = 0
    /\ next' = 0
    /\ UNCHANGED <<log, up, leaf, ends>>

\* A call fails, and the leaf gives the save up. The store may keep its run open.
SendingFails ==
    /\ phase = "sending"
    /\ phase' = "idle"
    /\ want' = 0
    /\ cut' = 0
    /\ next' = 0
    /\ UNCHANGED <<log, stored, store, leaf, cov, ends>>

Stutter == UNCHANGED vars

Next ==
    \/ Write
    \/ PublishPin
    \/ Trim
    \/ StoreStarts
    \/ StoreEnds
    \/ StoreReadsAgain
    \/ LateWriteLands
    \/ LeafOpens
    \/ LeafCloses
    \/ Save
    \/ BeginSending
    \/ SendPart
    \/ Commit
    \/ SendingFails
    \/ Stutter

\* The next step of a save, and of a store that is called, is fair. Everything else may stop.
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(StoreStarts) /\ WF_vars(StoreReadsAgain)
    /\ WF_vars(SendPart) /\ WF_vars(Commit)
====
