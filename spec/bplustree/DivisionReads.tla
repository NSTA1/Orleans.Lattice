---- MODULE DivisionReads ----
EXTENDS Naturals

\* What reads and conditional writes see while a leaf division moves a key (#6951).
\*
\* A division moves the upper half of a donor leaf's rows to a new sibling. Until
\* the parent is linked it still routes a moved key to the donor, which no longer
\* holds it. Two rules keep the answer right:
\*   Reads. A leaf looks at its own rows first, and a tombstone is an answer. On a
\*          miss it asks the leaf that covers the key: the sibling once the donor's
\*          chain pointer names it, and never before.
\*   Conditional writes. The leaf that commits is the leaf that decides, so the
\*          whole operation is forwarded, once the donor has narrowed.
\*
\* A write may be forwarded while the narrow is only in memory. A donor that then
\* crashes declares the key again, but the write-ahead log is shared: it replays
\* every record of a key it declares, whichever leaf appended it.
\*
\* A division of the inner node above has the same gap one level up (#6977). Until its
\* link lands, a key past the donor's range is routed to the donor, which passes the
\* read on to the right. The cache in front of it must pass that miss on too, although
\* the donor itself may never have divided.
\*
\* One donor, one sibling, a leaf to the right of both, one key that moves, one that
\* stays and one past the donor's range, one division, a leaf cache in front of the
\* donor, and donor crashes.
CONSTANTS MaxVersion, MaxCrashes

Versions == 0..MaxVersion \* 0 is no row

VARIABLES
    phase,    \* the donor's division in memory: "idle", "intent", "narrowed"
    durable,  \* the same, as persisted
    run,      \* a turn is running the division and holds the split gate
    born,     \* the sibling's birth row exists
    chained,  \* the donor's chain pointer names the sibling, in memory
    chainDur, \* and as persisted
    linked,   \* the parent routes the moved key to the sibling
    drow,     \* the donor's row for the moved key
    log,      \* the newest record of it in the shared log, whoever appended it
    srow,     \* the sibling's row for it
    copied,   \* the version the transfer has copied and not yet removed
    last,     \* the newest version written
    acked,    \* the newest version acknowledged
    tombs,    \* the versions that are deletes
    wst,      \* a writer: "idle", "admitted" by the donor, "forward" to the sibling,
              \* or "orphan", a forward whose donor crashed and which no one acknowledges
    rst,      \* a reader: "idle", or the place it reads next
    rkey,     \* the key it reads
    rfloor,   \* what was acknowledged when it started
    cst,      \* a conditional writer: "idle", its next step, or "orphan"
    cseen,    \* the version it decided on
    cfloor,   \* what was acknowledged when it started
    crashes,
    absent,   \* ghost: a read returned absent for an acknowledged key
    older,    \* ghost: a read returned less than was acknowledged
    blind,    \* ghost: a conditional write replaced a value it had not seen
    unborn    \* ghost: a read or a write reached the sibling before its birth

division == <<phase, durable, run, born, chained, chainDur, linked>>
rows == <<drow, log, srow, copied>>
clock == <<last, acked, tombs>>
reader == <<rst, rkey, rfloor>>
cond == <<cst, cseen, cfloor>>
ghosts == <<absent, older, blind, unborn>>
vars == <<division, rows, clock, wst, reader, cond, crashes, ghosts>>

Max2(x, y) == IF x >= y THEN x ELSE y
Live(v) == v # 0 /\ v \notin tombs

TypeOK ==
    /\ phase \in {"idle", "intent", "narrowed"}
    /\ durable \in {"idle", "intent", "narrowed"}
    /\ run \in BOOLEAN
    /\ born \in BOOLEAN
    /\ chained \in BOOLEAN
    /\ chainDur \in BOOLEAN
    /\ linked \in BOOLEAN
    /\ drow \in Versions
    /\ log \in Versions
    /\ srow \in Versions
    /\ copied \in Versions
    /\ last \in Versions
    /\ acked \in Versions
    /\ tombs \subseteq Versions
    /\ wst \in {"idle", "admitted", "forward", "orphan"}
    /\ rst \in {"idle", "cache", "donor", "sibling", "right"}
    /\ rkey \in {"moved", "stays", "past"}
    /\ rfloor \in Versions
    /\ cst \in {"idle", "donor", "commit", "sibling", "orphan"}
    /\ cseen \in Versions
    /\ cfloor \in Versions
    /\ crashes \in 0..MaxCrashes
    /\ absent \in BOOLEAN
    /\ older \in BOOLEAN
    /\ blind \in BOOLEAN
    /\ unborn \in BOOLEAN

\* A read that starts after a write is acknowledged never finds the key absent,
\* unless a delete at least as new removed it.
AcknowledgedKeyNeverAbsent == ~absent

\* Such a read returns the acknowledged version or a newer one.
ReadNotOlderThanAcknowledged == ~older

\* GetOrSet and a create-only SetIfVersion never replace a value acknowledged
\* before they started that the deciding leaf did not see.
ConditionalDecidesOnCurrentRow == ~blind

\* Nothing reaches the sibling before its birth row exists (#4654, #4775).
SiblingNeverReadBeforeBirth == ~unborn

\* A read completes, wherever it was sent.
ReadCompletes == rst # "idle" ~> rst = "idle"

Init ==
    /\ phase = "idle"
    /\ durable = "idle"
    /\ run = FALSE
    /\ born = FALSE
    /\ chained = FALSE
    /\ chainDur = FALSE
    /\ linked = FALSE
    /\ drow \in {0, 1} \* a key never written, or written once
    /\ log = drow
    /\ srow = 0
    /\ copied = 0
    /\ last = drow
    /\ acked = drow
    /\ tombs = {}
    /\ wst = "idle"
    /\ rst = "idle"
    /\ rkey = "moved"
    /\ rfloor = 0
    /\ cst = "idle"
    /\ cseen = 0
    /\ cfloor = 0
    /\ crashes = 0
    /\ absent = FALSE
    /\ older = FALSE
    /\ blind = FALSE
    /\ unborn = FALSE

---------------------------------------------------------------------------
\* The division.

\* The donor persists its intent, which names the sibling.
Begin ==
    /\ phase = "idle"
    /\ phase' = "intent"
    /\ durable' = "intent"
    /\ run' = TRUE
    /\ UNCHANGED <<born, chained, chainDur, linked>>
    /\ UNCHANGED <<rows, clock, wst, reader, cond, crashes, ghosts>>

\* A division a crash interrupted is resumed from its durable intent.
Resume ==
    /\ phase = "intent"
    /\ ~run
    /\ run' = TRUE
    /\ UNCHANGED <<phase, durable, born, chained, chainDur, linked>>
    /\ UNCHANGED <<rows, clock, wst, reader, cond, crashes, ghosts>>

Birth ==
    /\ run
    /\ phase = "intent"
    /\ ~born
    /\ born' = TRUE
    /\ UNCHANGED <<phase, durable, run, chained, chainDur, linked>>
    /\ UNCHANGED <<rows, clock, wst, reader, cond, crashes, ghosts>>

\* The chain pointer names the sibling only after its birth.
Chain ==
    /\ run
    /\ phase = "intent"
    /\ born
    /\ ~chained
    /\ chained' = TRUE
    /\ UNCHANGED <<phase, durable, run, born, chainDur, linked>>
    /\ UNCHANGED <<rows, clock, wst, reader, cond, crashes, ghosts>>

ChainPersisted ==
    /\ run
    /\ chained
    /\ ~chainDur
    /\ chainDur' = TRUE
    /\ UNCHANGED <<phase, durable, run, born, chained, linked>>
    /\ UNCHANGED <<rows, clock, wst, reader, cond, crashes, ghosts>>

\* The transfer, or the sweep for rows that landed during it, copies the moved
\* row to the sibling, which merges it by version.
Copy ==
    /\ run
    /\ phase = "intent"
    /\ chainDur
    /\ copied = 0
    /\ drow # 0
    /\ srow' = Max2(srow, drow)
    /\ copied' = drow
    /\ UNCHANGED <<drow, log>>
    /\ UNCHANGED <<division, clock, wst, reader, cond, crashes, ghosts>>

\* Only then is it removed from the donor, unless a newer one has landed there.
Remove ==
    /\ run
    /\ copied # 0
    /\ drow' = IF drow = copied THEN 0 ELSE drow
    /\ copied' = 0
    /\ UNCHANGED <<log, srow>>
    /\ UNCHANGED <<division, clock, wst, reader, cond, crashes, ghosts>>

\* Nothing is left to move: the donor stops declaring the moved range, in memory.
Narrow ==
    /\ run
    /\ phase = "intent"
    /\ chainDur
    /\ copied = 0
    /\ drow = 0
    /\ phase' = "narrowed"
    /\ UNCHANGED <<durable, run, born, chained, chainDur, linked>>
    /\ UNCHANGED <<rows, clock, wst, reader, cond, crashes, ghosts>>

\* The narrow is persisted, and the division releases the split gate.
NarrowPersisted ==
    /\ run
    /\ phase = "narrowed"
    /\ durable' = "narrowed"
    /\ run' = FALSE
    /\ UNCHANGED <<phase, born, chained, chainDur, linked>>
    /\ UNCHANGED <<rows, clock, wst, reader, cond, crashes, ghosts>>

Link ==
    /\ durable = "narrowed"
    /\ ~linked
    /\ linked' = TRUE
    /\ UNCHANGED <<phase, durable, run, born, chained, chainDur>>
    /\ UNCHANGED <<rows, clock, wst, reader, cond, crashes, ghosts>>

---------------------------------------------------------------------------
\* Writes.

\* The donor admits a write for a key it declares. A division in flight holds it
\* back until the donor has narrowed, durably or not. From there it is forwarded.
WriteArrives ==
    /\ wst = "idle"
    /\ last < MaxVersion
    /\ \/ linked /\ wst' = "forward"
       \/ ~linked /\ phase = "idle" /\ wst' = "admitted"
       \/ ~linked /\ phase = "narrowed" /\ wst' = "forward"
    /\ UNCHANGED <<division, rows, clock, reader, cond, crashes, ghosts>>

\* A new version is stored, a value or a delete, and acknowledged. The donor
\* checks its span again: a row that no longer belongs to it goes to the sibling.
StoreAtDonor(del) ==
    /\ last' = last + 1
    /\ acked' = last + 1
    /\ tombs' = IF del THEN tombs \cup {last + 1} ELSE tombs
    /\ log' = last + 1
    /\ IF phase = "narrowed"
       THEN srow' = last + 1 /\ UNCHANGED drow
       ELSE drow' = last + 1 /\ UNCHANGED srow
    /\ UNCHANGED copied

\* The sibling appends to the same log.
StoreAtSibling(del, answered) ==
    /\ last' = last + 1
    /\ acked' = IF answered THEN last + 1 ELSE acked
    /\ tombs' = IF del THEN tombs \cup {last + 1} ELSE tombs
    /\ srow' = last + 1
    /\ log' = last + 1
    /\ UNCHANGED <<drow, copied>>

WriteLands(del) ==
    /\ wst = "admitted"
    /\ last < MaxVersion
    /\ StoreAtDonor(del)
    /\ wst' = "idle"
    /\ UNCHANGED <<division, reader, cond, crashes, ghosts>>

WriteForwarded(del) ==
    /\ wst \in {"forward", "orphan"}
    /\ last < MaxVersion
    /\ StoreAtSibling(del, wst = "forward")
    /\ wst' = "idle"
    /\ unborn' = (unborn \/ ~born)
    /\ UNCHANGED <<division, reader, cond, crashes, absent, older, blind>>

---------------------------------------------------------------------------
\* Reads.

\* A read is routed by the parent: to the sibling once it is linked, and until
\* then to the donor, directly or through the leaf cache in front of it. A read of the
\* key past the donor's range comes this way only while a division of the inner node
\* above waits for its link, which may be at any time.
ReadStarts(k) ==
    /\ rst = "idle"
    /\ rkey' = k
    /\ rfloor' = IF k = "moved" THEN acked ELSE 1
    /\ IF k = "moved" /\ linked THEN rst' = "sibling" ELSE rst' \in {"cache", "donor"}
    /\ UNCHANGED <<division, rows, clock, wst, cond, crashes, ghosts>>

\* The read returns version v of the row it found, 0 for none.
Answer(v) ==
    /\ rst' = "idle"
    /\ rfloor' = 0
    /\ absent' = (absent \/ (~Live(v) /\ v < rfloor))
    /\ older' = (older \/ v < rfloor)
    /\ UNCHANGED <<rkey, blind>>

\* The cache mirrors the donor's rows, but drops the moved ones as soon as a
\* division names its split key. It passes a miss on such a key to the donor, and a
\* miss on a key past the donor's range.
ReadAtCache ==
    /\ rst = "cache"
    /\ IF rkey = "past" \/ (rkey = "moved" /\ phase # "idle")
       THEN rst' = "donor" /\ UNCHANGED <<rkey, rfloor, absent, older, blind>>
       ELSE Answer(IF rkey = "moved" THEN drow ELSE 1)
    /\ UNCHANGED unborn
    /\ UNCHANGED <<division, rows, clock, wst, cond, crashes>>

\* The donor answers from its own row, a tombstone included. A miss goes to the
\* sibling once the chain names it; before that no row has moved. A key past its range
\* goes to the leaf its chain names, whichever that is.
MovedAway == phase = "narrowed" \/ (phase = "intent" /\ chained)

ReadAtDonor ==
    /\ rst = "donor"
    /\ IF rkey = "past"
       THEN /\ rst' = IF chained THEN "sibling" ELSE "right"
            /\ UNCHANGED <<rkey, rfloor, absent, older, blind>>
       ELSE IF rkey = "moved" /\ drow = 0 /\ MovedAway
       THEN rst' = "sibling" /\ UNCHANGED <<rkey, rfloor, absent, older, blind>>
       ELSE Answer(IF rkey = "moved" THEN drow ELSE 1)
    /\ UNCHANGED unborn
    /\ UNCHANGED <<division, rows, clock, wst, cond, crashes>>

ReadAtSibling ==
    /\ rst = "sibling"
    /\ unborn' = (unborn \/ ~born)
    /\ IF rkey = "past"
       THEN rst' = "right" /\ UNCHANGED <<rkey, rfloor, absent, older, blind>>
       ELSE Answer(IF rkey = "moved" THEN srow ELSE 0)
    /\ UNCHANGED <<division, rows, clock, wst, cond, crashes>>

\* The leaf to the right holds the key past the donor's range throughout.
ReadAtRight ==
    /\ rst = "right"
    /\ Answer(IF rkey = "past" THEN 1 ELSE 0)
    /\ UNCHANGED unborn
    /\ UNCHANGED <<division, rows, clock, wst, cond, crashes>>

---------------------------------------------------------------------------
\* Conditional writes: they write only if they find no live row.

ConditionalStarts ==
    /\ cst = "idle"
    /\ last < MaxVersion
    /\ cst' = IF linked THEN "sibling" ELSE "donor"
    /\ cfloor' = acked
    /\ UNCHANGED cseen
    /\ UNCHANGED <<division, rows, clock, wst, reader, crashes, ghosts>>

\* A live row the donor still holds is an answer, division or not: it is the newest
\* one, and nothing is written. Otherwise the donor waits for a division. It then
\* decides on its own row for a key it still declares, and forwards the whole
\* operation for one it does not.
ConditionalAtDonor ==
    /\ cst = "donor"
    /\ phase \in {"idle", "narrowed"} \/ Live(drow)
    /\ IF phase = "narrowed"
       THEN cst' = "sibling" /\ UNCHANGED <<cseen, cfloor>>
       ELSE IF Live(drow)
            THEN cst' = "idle" /\ cseen' = 0 /\ cfloor' = 0
            ELSE cst' = "commit" /\ cseen' = drow /\ UNCHANGED cfloor
    /\ UNCHANGED <<division, rows, clock, wst, reader, crashes, ghosts>>

\* The version it decided on is older than one acknowledged before it started.
Blind(v) == v < cfloor

ConditionalCommits ==
    /\ cst = "commit"
    /\ last < MaxVersion
    /\ StoreAtDonor(FALSE)
    /\ blind' = (blind \/ Blind(cseen))
    /\ cst' = "idle"
    /\ cseen' = 0
    /\ cfloor' = 0
    /\ UNCHANGED <<division, wst, reader, crashes, absent, older, unborn>>

ConditionalAtSibling ==
    /\ cst \in {"sibling", "orphan"}
    /\ last < MaxVersion
    /\ unborn' = (unborn \/ ~born)
    /\ IF Live(srow)
       THEN UNCHANGED <<rows, clock, blind>>
       ELSE StoreAtSibling(FALSE, cst = "sibling") /\ blind' = (blind \/ Blind(srow))
    /\ cst' = "idle"
    /\ cseen' = 0
    /\ cfloor' = 0
    /\ UNCHANGED <<division, wst, reader, crashes, absent, older>>

---------------------------------------------------------------------------
\* The donor's activation is lost. It comes back with its durable division and its
\* chain pointer, and replays the log for the range it still declares. Its snapshot
\* may already cover the newest record, but then it was taken after the row had been
\* removed, and the donor comes back without one. Calls in the donor fail, a forward
\* it was waiting for may still land but is not acknowledged, and a read is sent
\* again.
Crash(replayed) ==
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ phase' = durable
    /\ chained' = chainDur
    /\ run' = FALSE
    /\ copied' = 0
    /\ replayed \/ durable = "narrowed" \/ srow >= log
    /\ drow' = IF durable = "narrowed" \/ ~replayed THEN 0 ELSE log
    /\ wst' = CASE wst = "admitted" -> "idle"
                [] wst = "forward" /\ durable # "narrowed" -> "orphan"
                [] OTHER -> wst
    /\ cst' = CASE cst \in {"donor", "commit"} -> "idle"
                [] cst = "sibling" /\ durable # "narrowed" -> "orphan"
                [] OTHER -> cst
    /\ cseen' = 0
    /\ cfloor' = IF cst \in {"donor", "commit"} THEN 0 ELSE cfloor
    /\ UNCHANGED <<durable, born, chainDur, linked, log, srow>>
    /\ UNCHANGED <<clock, reader, ghosts>>

Stutter == UNCHANGED vars

Next ==
    \/ Begin
    \/ Resume
    \/ Birth
    \/ Chain
    \/ ChainPersisted
    \/ Copy
    \/ Remove
    \/ Narrow
    \/ NarrowPersisted
    \/ Link
    \/ WriteArrives
    \/ \E del \in BOOLEAN : WriteLands(del)
    \/ \E del \in BOOLEAN : WriteForwarded(del)
    \/ \E k \in {"moved", "stays", "past"} : ReadStarts(k)
    \/ ReadAtCache
    \/ ReadAtDonor
    \/ ReadAtSibling
    \/ ReadAtRight
    \/ ConditionalStarts
    \/ ConditionalAtDonor
    \/ ConditionalCommits
    \/ ConditionalAtSibling
    \/ \E replayed \in BOOLEAN : Crash(replayed)
    \/ Stutter

\* Only a read's own steps on the leaves are fair: it waits for no division, no
\* write and no gate.
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(ReadAtCache)
    /\ WF_vars(ReadAtDonor)
    /\ WF_vars(ReadAtSibling)
    /\ WF_vars(ReadAtRight)
====
