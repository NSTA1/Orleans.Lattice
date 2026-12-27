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
\* A batch that is settled hands the leaf the key's value. No division waits for that: the leaf
\* looks whether it has the key, waits for the log, and stores the value. If a division has taken the
\* key meanwhile, or its row while it is still running, the value goes to the key's new leaf (#7041, #7047).
\*
\* A batch that is not settled yet stays out of sight. A leaf that holds its prepared value asks how
\* the batch has ended, and a conditional write decides on what a read returns: the row while the
\* batch is open or if it aborted, and the prepared value once it has committed. If no one can tell,
\* it fails and writes nothing. The question is a wait, and a division or a write may come in
\* between. So the leaf then looks again whether it is still the one to decide, and at the row.
\*
\* A division leaves the prepared value where it is. It marks the key at the sibling instead, before
\* the donor narrows and whether the key has a row or not. A marked key is refused there once the
\* batch has committed, until the value has come. A plain write may be newer than the prepared
\* value, and its row may have moved: the donor then asks the sibling and takes the newer one.
\*
\* The sibling is told at its birth of a batch that has ended before, for each key that moves (#4545). It passes the
\* value of such a batch over, since the row will bring it. So a donor that is lost before it has copied the row,
\* and reads the batch from the log again, must keep the value itself.
\*
\* A division of the inner node above has the same gap one level up (#6977). Until its
\* link lands, a key past the donor's range is routed to the donor, which passes the
\* read on to the right. The cache in front of it must pass that miss on too, although
\* the donor itself may never have divided.
\*
\* One donor, one sibling, a leaf to the right of both, one key that moves, one that
\* stays and one past the donor's range, one division, one batch, a leaf cache in front
\* of the donor, and donor crashes.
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
    given,    \* "settled" if the key's only record is that of a batch the donor has settled, "told" if the
              \* sibling was told of that batch at its birth, or "no"
    last,     \* the newest version written
    acked,    \* the newest version acknowledged
    tombs,    \* the versions that are deletes
    wst,      \* a writer: "idle", "admitted" by the donor, "forward" to the sibling,
              \* or "orphan", a forward whose donor crashed and which no one acknowledges
    rst,      \* a reader: "idle", or the place it reads next
    rkey,     \* the key it reads
    rfloor,   \* what was acknowledged when it started
    cst,      \* a conditional writer: "idle", its next step, "asked" while the donor waits to
              \* hear how the batch has ended, or "orphan". The sibling waits likewise.
    cseen,    \* the version it decided on
    cfloor,   \* what was acknowledged when it started
    bst,      \* the batch: "idle", "held" while a leaf holds its prepared value, "checked" or
              \* "logged" at the donor, "forward" to the sibling, or "done"
    bver,     \* the version the log has given its value, or 0
    dheld,    \* the donor holds the prepared value
    sheld,    \* the sibling holds it
    marked,   \* the sibling knows that the donor held it
    dec,      \* how the batch has ended: "none" for one without a prepared value or one that is
              \* over, "open", "committed" or "aborted"
    masked,   \* its commit can no longer be told. An abort stays on record (#7114)
    crashes,
    absent,   \* ghost: a read returned absent for an acknowledged key
    older,    \* ghost: a read returned less than was acknowledged
    blind,    \* ghost: a conditional write replaced a value it had not seen
    unborn    \* ghost: a read or a write reached the sibling before its birth

division == <<phase, durable, run, born, chained, chainDur, linked>>
rows == <<drow, log, srow, copied, given>>
clock == <<last, acked, tombs>>
reader == <<rst, rkey, rfloor>>
cond == <<cst, cseen, cfloor>>
batch == <<bst, bver, dheld, sheld, marked, dec, masked>>
ghosts == <<absent, older, blind, unborn>>
vars == <<division, rows, clock, wst, reader, cond, batch, crashes, ghosts>>

Max2(x, y) == IF x >= y THEN x ELSE y
Live(v) == v # 0 /\ v \notin tombs

\* A prepared value counts only as long as the leaf's row is older.
HeldAtDonor == dheld /\ (drow = 0 \/ drow < bver)
HeldAtSibling == sheld /\ (srow = 0 \/ srow < bver)

\* The mark counts as long as the sibling has no row or an older one.
Marked == marked /\ dec # "none" /\ srow < bver

\* What a read that starts now returns at least. A committed value counts before it is stored.
Shown == IF dec = "committed" THEN Max2(acked, bver) ELSE acked

\* The donor may have given the row away. If it has none now, a value that is stored belongs to the
\* sibling: a newer row may be there, and a read would find the donor's first (#7047). Not before the
\* chain pointer is stored: no row has moved until then, and a donor that is lost first would come back
\* without knowing whom to ask.
MovedAway == phase = "narrowed" \/ (phase = "intent" /\ chained)
Left == phase = "narrowed" \/ (phase = "intent" /\ chainDur /\ drow = 0)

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
    /\ given \in {"no", "settled", "told"}
    /\ last \in Versions
    /\ acked \in Versions
    /\ tombs \subseteq Versions
    /\ wst \in {"idle", "admitted", "forward", "orphan"}
    /\ rst \in {"idle", "cache", "donor", "sibling", "right"}
    /\ rkey \in {"moved", "stays", "past"}
    /\ rfloor \in Versions
    /\ cst \in {"idle", "donor", "asked", "commit", "sibling", "siblingAsked", "orphan", "orphanAsked"}
    /\ cseen \in Versions
    /\ cfloor \in Versions
    /\ bst \in {"idle", "held", "checked", "logged", "forward", "done"}
    /\ bver \in Versions
    /\ dheld \in BOOLEAN
    /\ sheld \in BOOLEAN
    /\ marked \in BOOLEAN
    /\ dec \in {"none", "open", "committed", "aborted"}
    /\ masked \in BOOLEAN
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

\* GetOrSet and a create-only SetIfVersion decide on what a read returns. They never
\* replace a value a read returned before they started that the deciding leaf did not see,
\* nor one acknowledged by the time it decides.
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
    /\ given = "no"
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
    /\ bst = "idle"
    /\ bver = 0
    /\ dheld = FALSE
    /\ sheld = FALSE
    /\ marked = FALSE
    /\ dec = "none"
    /\ masked = FALSE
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
    /\ UNCHANGED <<rows, clock, wst, reader, cond, batch, crashes, ghosts>>

\* A division a crash interrupted is resumed from its durable intent.
Resume ==
    /\ phase = "intent"
    /\ ~run
    /\ run' = TRUE
    /\ UNCHANGED <<phase, durable, born, chained, chainDur, linked>>
    /\ UNCHANGED <<rows, clock, wst, reader, cond, batch, crashes, ghosts>>

Birth ==
    /\ run
    /\ phase = "intent"
    /\ ~born
    /\ born' = TRUE
    /\ UNCHANGED <<phase, durable, run, chained, chainDur, linked>>
    /\ given' = IF given = "settled" THEN "told" ELSE given
    /\ UNCHANGED <<drow, log, srow, copied>>
    /\ UNCHANGED <<clock, wst, reader, cond, batch, crashes, ghosts>>

\* The chain pointer names the sibling only after its birth.
Chain ==
    /\ run
    /\ phase = "intent"
    /\ born
    /\ ~chained
    /\ chained' = TRUE
    /\ UNCHANGED <<phase, durable, run, born, chainDur, linked>>
    /\ UNCHANGED <<rows, clock, wst, reader, cond, batch, crashes, ghosts>>

ChainPersisted ==
    /\ run
    /\ chained
    /\ ~chainDur
    /\ chainDur' = TRUE
    /\ UNCHANGED <<phase, durable, run, born, chained, linked>>
    /\ UNCHANGED <<rows, clock, wst, reader, cond, batch, crashes, ghosts>>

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
    /\ UNCHANGED <<drow, log, given>>
    /\ UNCHANGED <<division, clock, wst, reader, cond, batch, crashes, ghosts>>

\* Only then is it removed from the donor, unless a newer one has landed there.
Remove ==
    /\ run
    /\ copied # 0
    /\ drow' = IF drow = copied THEN 0 ELSE drow
    /\ copied' = 0
    /\ UNCHANGED <<log, srow, given>>
    /\ UNCHANGED <<division, clock, wst, reader, cond, batch, crashes, ghosts>>

\* The donor marks the key at the sibling if it holds a prepared value of it.
MarkPrepared ==
    /\ run
    /\ phase = "intent"
    /\ chainDur
    /\ dheld
    /\ ~marked
    /\ marked' = TRUE
    /\ UNCHANGED <<bst, bver, dheld, sheld, dec, masked>>
    /\ UNCHANGED <<division, rows, clock, wst, reader, cond, crashes, ghosts>>

\* Nothing is left to move or to mark: the donor stops declaring the moved range, in memory.
Narrow ==
    /\ run
    /\ phase = "intent"
    /\ chainDur
    /\ dheld => marked
    /\ copied = 0
    /\ drow = 0
    /\ phase' = "narrowed"
    /\ UNCHANGED <<durable, run, born, chained, chainDur, linked>>
    /\ UNCHANGED <<rows, clock, wst, reader, cond, batch, crashes, ghosts>>

\* The narrow is persisted, and the division releases the split gate.
NarrowPersisted ==
    /\ run
    /\ phase = "narrowed"
    /\ durable' = "narrowed"
    /\ run' = FALSE
    /\ UNCHANGED <<phase, born, chained, chainDur, linked>>
    /\ UNCHANGED <<rows, clock, wst, reader, cond, batch, crashes, ghosts>>

Link ==
    /\ durable = "narrowed"
    /\ ~linked
    /\ linked' = TRUE
    /\ UNCHANGED <<phase, durable, run, born, chained, chainDur>>
    /\ UNCHANGED <<rows, clock, wst, reader, cond, batch, crashes, ghosts>>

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
    /\ UNCHANGED <<division, rows, clock, reader, cond, batch, crashes, ghosts>>

\* A new version is stored, a value or a delete, and acknowledged. The donor looks again where the
\* row belongs: one of a key that has left it goes to the sibling.
StoreAtDonor(del) ==
    /\ last' = last + 1
    /\ acked' = last + 1
    /\ tombs' = IF del THEN tombs \cup {last + 1} ELSE tombs
    /\ log' = last + 1
    /\ IF Left
       THEN srow' = last + 1 /\ UNCHANGED drow
       ELSE drow' = last + 1 /\ UNCHANGED srow
    /\ given' = "no"
    /\ UNCHANGED copied

\* The sibling appends to the same log.
StoreAtSibling(del, answered) ==
    /\ last' = last + 1
    /\ acked' = IF answered THEN last + 1 ELSE acked
    /\ tombs' = IF del THEN tombs \cup {last + 1} ELSE tombs
    /\ srow' = last + 1
    /\ log' = last + 1
    /\ given' = "no"
    /\ UNCHANGED <<drow, copied>>

WriteLands(del) ==
    /\ wst = "admitted"
    /\ last < MaxVersion
    /\ StoreAtDonor(del)
    /\ wst' = "idle"
    /\ UNCHANGED <<division, reader, cond, batch, crashes, ghosts>>

WriteForwarded(del) ==
    /\ wst \in {"forward", "orphan"}
    /\ last < MaxVersion
    /\ StoreAtSibling(del, wst = "forward")
    /\ wst' = "idle"
    /\ unborn' = (unborn \/ ~born)
    /\ UNCHANGED <<division, reader, cond, batch, crashes, absent, older, blind>>

---------------------------------------------------------------------------
\* A batch prepares its value, ends, and is settled.

\* The leaf that declares the key logs the value and holds it aside. The prepared write waits for a
\* division, as any write does.
PrepareLands ==
    /\ bst = "idle"
    /\ last < MaxVersion
    /\ linked \/ phase # "intent"
    /\ bst' = "held"
    /\ dec' = "open"
    /\ last' = last + 1
    /\ bver' = last + 1
    /\ dheld' = ~(linked \/ phase = "narrowed")
    /\ sheld' = (linked \/ phase = "narrowed")
    /\ UNCHANGED <<marked, masked, acked, tombs>>
    /\ UNCHANGED <<division, rows, wst, reader, cond, crashes, ghosts>>

\* The outcome is recorded before any leaf hears of it.
BatchCommits ==
    /\ bst = "held"
    /\ dec = "open"
    /\ dec' = "committed"
    /\ UNCHANGED <<bst, bver, dheld, sheld, marked, masked>>
    /\ UNCHANGED <<division, rows, clock, wst, reader, cond, crashes, ghosts>>

BatchAborts ==
    /\ bst = "held"
    /\ dec = "open"
    /\ dec' = "aborted"
    /\ UNCHANGED acked
    /\ UNCHANGED <<bst, bver, dheld, sheld, marked, masked, last, tombs>>
    /\ UNCHANGED <<division, rows, wst, reader, cond, crashes, ghosts>>

\* Some time later the commit is no longer reported, whether the leaves have heard of it or not.
DecisionMasked ==
    /\ dec = "committed"
    /\ ~masked
    /\ masked' = TRUE
    /\ UNCHANGED dec
    /\ UNCHANGED <<bst, bver, dheld, sheld, marked>>
    /\ UNCHANGED <<division, rows, clock, wst, reader, cond, crashes, ghosts>>

\* The batch is over. It is forgotten if no leaf holds its value and the mark no longer counts.
Over(dh, sh) ==
    /\ bst' = "done"
    /\ dheld' = dh
    /\ sheld' = sh
    /\ IF dh \/ sh \/ (marked /\ dec = "committed" /\ srow' < bver)
       THEN UNCHANGED <<bver, marked, dec, masked>>
       ELSE bver' = 0 /\ marked' = FALSE /\ dec' = "none" /\ masked' = FALSE

\* An abort removes the prepared value, or goes to the leaf that does not hold it.
AbortSettles(reached) ==
    /\ bst = "held"
    /\ dec = "aborted"
    /\ UNCHANGED drow
    /\ UNCHANGED <<log, srow, copied, given>>
    /\ Over(dheld /\ ~reached, sheld /\ ~reached)
    /\ UNCHANGED <<division, clock, wst, reader, cond, crashes, ghosts>>

\* The value of a committed batch goes to the leaf that has the key, whether that leaf holds the
\* prepared value or never had it.
SettleArrives ==
    /\ \/ bst = "idle" /\ last < MaxVersion
       \/ bst = "held" /\ dec = "committed"
    /\ bst' = IF linked \/ Left THEN "forward" ELSE "checked"
    /\ UNCHANGED <<bver, dheld, sheld, marked, dec, masked>>
    /\ UNCHANGED <<division, rows, clock, wst, reader, cond, crashes, ghosts>>

\* The donor logs the value, or the outcome of a batch whose value is in the log already.
SettleLogs ==
    /\ bst = "checked"
    /\ IF bver # 0
       THEN log' = Max2(log, bver) /\ UNCHANGED <<last, bver>>
       ELSE /\ last < MaxVersion
            /\ last' = last + 1
            /\ log' = last + 1
            /\ bver' = last + 1
    /\ bst' = "logged"
    /\ UNCHANGED <<dheld, sheld, marked, dec, masked>>
    /\ UNCHANGED <<drow, srow, copied, given, acked, tombs>>
    /\ UNCHANGED <<division, wst, reader, cond, crashes, ghosts>>

\* It looks again whether the key is still here, and stores the value or sends it to the sibling.
\* The value can be older than a row that has moved meanwhile.
SettleLands ==
    /\ bst = "logged"
    /\ given' = IF Left \/ drow # 0 THEN "no" ELSE "settled"
    /\ UNCHANGED <<log, srow, copied, last, tombs>>
    /\ IF Left
       THEN bst' = "forward" /\ UNCHANGED <<drow, acked>>
            /\ UNCHANGED <<bver, dheld, sheld, marked, dec, masked>>
       ELSE /\ drow' = Max2(drow, bver)
            /\ acked' = Max2(acked, bver)
            /\ Over(FALSE, sheld)
    /\ UNCHANGED <<division, wst, reader, cond, crashes, ghosts>>

\* The sibling stores it, at the version the log has given it if there is one. A value that the
\* parent sends there does not pass the donor, which keeps the prepared one.
SettleForwarded ==
    /\ bst = "forward"
    /\ IF bver = 0
       THEN last < MaxVersion /\ StoreAtSibling(FALSE, TRUE)
       ELSE /\ srow' = Max2(srow, bver)
            /\ acked' = Max2(acked, bver)
            /\ log' = Max2(log, bver)
            /\ UNCHANGED <<drow, copied, given, last, tombs>>
    /\ Over(dheld /\ linked, FALSE)
    /\ unborn' = (unborn \/ ~born)
    /\ UNCHANGED <<division, wst, reader, cond, crashes, absent, older, blind>>

---------------------------------------------------------------------------
\* Reads.

\* A read is routed by the parent: to the sibling once it is linked, and until
\* then to the donor, directly or through the leaf cache in front of it. A read of the
\* key past the donor's range comes this way only while a division of the inner node
\* above waits for its link, which may be at any time.
ReadStarts(k) ==
    /\ rst = "idle"
    /\ rkey' = k
    /\ rfloor' = IF k = "moved" THEN Shown ELSE 1
    /\ IF k = "moved" /\ linked THEN rst' = "sibling" ELSE rst' \in {"cache", "donor"}
    /\ UNCHANGED <<division, rows, clock, wst, cond, batch, crashes, ghosts>>

\* The read returns version v of the row it found, 0 for none.
Answer(v) ==
    /\ rst' = "idle"
    /\ rkey' = "moved"
    /\ rfloor' = 0
    /\ absent' = (absent \/ (~Live(v) /\ v < rfloor))
    /\ older' = (older \/ v < rfloor)
    /\ UNCHANGED blind

\* The read ends without an answer.
Refused ==
    /\ rst' = "idle"
    /\ rkey' = "moved"
    /\ rfloor' = 0
    /\ UNCHANGED <<absent, older, blind>>

\* The cache mirrors the donor's rows, but drops the moved ones as soon as a
\* division names its split key. It passes a miss on such a key to the donor, and a
\* miss on a key past the donor's range. It never answers a key the donor holds a prepared value of.
ReadAtCache ==
    /\ rst = "cache"
    /\ IF rkey = "past" \/ (rkey = "moved" /\ (phase # "idle" \/ dheld))
       THEN rst' = "donor" /\ UNCHANGED <<rkey, rfloor, absent, older, blind>>
       ELSE Answer(IF rkey = "moved" THEN drow ELSE 1)
    /\ UNCHANGED unborn
    /\ UNCHANGED <<division, rows, clock, wst, cond, batch, crashes>>

\* The donor answers from its own row, a tombstone included. A miss goes to the
\* sibling once the chain names it; before that no row has moved. A key past its range
\* goes to the leaf its chain names, whichever that is. A prepared value is the answer once its batch
\* has committed. If that cannot be told, the read ends without an answer. If the donor has no row
\* any more, the one that has moved may be newer than the prepared value, so the donor asks for it.
AsksForNewer == rkey = "moved" /\ HeldAtDonor /\ dec = "committed" /\ ~masked /\ drow = 0 /\ MovedAway

ReadAtDonor ==
    /\ rst = "donor"
    /\ IF rkey = "past"
       THEN /\ rst' = IF chained THEN "sibling" ELSE "right"
            /\ UNCHANGED <<rkey, rfloor, absent, older, blind>>
       ELSE IF rkey = "moved" /\ HeldAtDonor /\ masked
       THEN Refused
       ELSE IF AsksForNewer
       THEN Answer(Max2(bver, srow))
       ELSE IF rkey = "moved" /\ HeldAtDonor /\ dec = "committed"
       THEN Answer(bver)
       ELSE IF rkey = "moved" /\ drow = 0 /\ MovedAway
       THEN rst' = "sibling" /\ UNCHANGED <<rkey, rfloor, absent, older, blind>>
       ELSE Answer(IF rkey = "moved" THEN drow ELSE 1)
    /\ unborn' = (unborn \/ (AsksForNewer /\ ~born))
    /\ UNCHANGED <<division, rows, clock, wst, cond, batch, crashes>>

\* The sibling does the same for a value it holds. It refuses a marked key once the batch has
\* committed, with or without a row: the value is still on its way.
ReadAtSibling ==
    /\ rst = "sibling"
    /\ unborn' = (unborn \/ ~born)
    /\ IF rkey = "past"
       THEN rst' = "right" /\ UNCHANGED <<rkey, rfloor, absent, older, blind>>
       ELSE IF HeldAtSibling /\ masked
       THEN Refused
       ELSE IF HeldAtSibling /\ dec = "committed"
       THEN Answer(bver)
       ELSE IF rkey = "moved" /\ Marked /\ dec = "committed"
       THEN Refused
       ELSE Answer(IF rkey = "moved" THEN srow ELSE 0)
    /\ UNCHANGED <<division, rows, clock, wst, cond, batch, crashes>>

\* The leaf to the right holds the key past the donor's range throughout.
ReadAtRight ==
    /\ rst = "right"
    /\ Answer(IF rkey = "past" THEN 1 ELSE 0)
    /\ UNCHANGED unborn
    /\ UNCHANGED <<division, rows, clock, wst, cond, batch, crashes>>

---------------------------------------------------------------------------
\* Conditional writes: they write only if they find no live row.

ConditionalStarts ==
    /\ cst = "idle"
    /\ last < MaxVersion
    /\ cst' = IF linked THEN "sibling" ELSE "donor"
    /\ cfloor' = Shown
    /\ UNCHANGED cseen
    /\ UNCHANGED <<division, rows, clock, wst, reader, batch, crashes, ghosts>>

ConditionalEnds == cst' = "idle" /\ cseen' = 0 /\ cfloor' = 0

\* The version it decides on is older than one acknowledged by now.
Stale(v) == v < acked

\* A live row the donor still holds is an answer, division or not: it is the newest
\* one, and nothing is written. Otherwise the donor waits for a division. It then
\* decides on its own row for a key it still declares, and forwards the whole
\* operation for one it does not. If it holds a prepared value it asks how the batch has
\* ended. A committed value is an answer, and an outcome no one can tell fails the call.
ConditionalAtDonor ==
    /\ cst = "donor"
    /\ phase \in {"idle", "narrowed"} \/ Live(drow)
    /\ IF phase = "narrowed"
       THEN cst' = "sibling" /\ UNCHANGED <<cseen, cfloor>>
       ELSE IF HeldAtDonor
       THEN IF masked \/ dec = "committed"
            THEN ConditionalEnds
            ELSE cst' = "asked" /\ cseen' = drow /\ UNCHANGED cfloor
       ELSE IF Live(drow)
            THEN ConditionalEnds
            ELSE cst' = "commit" /\ cseen' = drow /\ UNCHANGED cfloor
    /\ blind' = (blind \/ (cst' = "commit" /\ Stale(cseen')))
    /\ UNCHANGED <<division, rows, clock, wst, reader, batch, crashes, absent, older, unborn>>

\* The answer comes back: the batch is open or has aborted, so the row counts. If a division has
\* started meanwhile, or the row has changed, the call starts over.
ConditionalAnswered ==
    /\ cst = "asked"
    /\ IF phase # "idle"
       THEN cst' = "donor" /\ cseen' = 0 /\ UNCHANGED cfloor
       ELSE IF drow # cseen
       THEN cst' = "donor" /\ cseen' = 0 /\ UNCHANGED cfloor
       ELSE IF Live(cseen)
       THEN ConditionalEnds
       ELSE cst' = "commit" /\ UNCHANGED <<cseen, cfloor>>
    /\ blind' = (blind \/ (cst' = "commit" /\ Stale(cseen')))
    /\ UNCHANGED <<division, rows, clock, wst, reader, batch, crashes, absent, older, unborn>>

\* The version it decided on is older than one a read returned before it started.
Blind(v) == v < cfloor

ConditionalCommits ==
    /\ cst = "commit"
    /\ last < MaxVersion
    /\ StoreAtDonor(FALSE)
    /\ blind' = (blind \/ Blind(cseen))
    /\ cst' = "idle"
    /\ cseen' = 0
    /\ cfloor' = 0
    /\ UNCHANGED <<division, wst, reader, batch, crashes, absent, older, unborn>>

\* The sibling asks about a value it holds, and about a marked key.
ConditionalAtSibling ==
    /\ cst \in {"sibling", "orphan"}
    /\ unborn' = (unborn \/ ~born)
    /\ IF HeldAtSibling \/ Marked
       THEN /\ IF masked \/ dec = "committed"
               THEN ConditionalEnds
               ELSE /\ cst' = IF cst = "sibling" THEN "siblingAsked" ELSE "orphanAsked"
                    /\ cseen' = srow
                    /\ UNCHANGED cfloor
            /\ UNCHANGED <<rows, clock, blind>>
       ELSE /\ last < MaxVersion
            /\ ConditionalEnds
            /\ IF Live(srow)
               THEN UNCHANGED <<rows, clock, blind>>
               ELSE /\ StoreAtSibling(FALSE, cst = "sibling")
                    /\ blind' = (blind \/ Blind(srow) \/ (cst = "sibling" /\ Stale(srow)))
    /\ UNCHANGED <<division, wst, reader, batch, crashes, absent, older>>

\* The answer comes back, as at the donor. No division follows in this model.
ConditionalAnsweredAtSibling ==
    /\ cst \in {"siblingAsked", "orphanAsked"}
    /\ IF srow # cseen
       THEN /\ cst' = IF cst = "siblingAsked" THEN "sibling" ELSE "orphan"
            /\ cseen' = 0
            /\ UNCHANGED cfloor
            /\ UNCHANGED <<rows, clock, blind>>
       ELSE /\ ConditionalEnds
            /\ IF Live(cseen)
               THEN UNCHANGED <<rows, clock, blind>>
               ELSE /\ last < MaxVersion
                    /\ StoreAtSibling(FALSE, cst = "siblingAsked")
                    /\ blind' = (blind \/ Blind(cseen) \/ (cst = "siblingAsked" /\ Stale(cseen)))
    /\ UNCHANGED <<division, wst, reader, batch, crashes, absent, older, unborn>>

---------------------------------------------------------------------------
\* The donor's activation is lost. It comes back with its durable division and its
\* chain pointer, and replays the log for the range it still declares. If its snapshot
\* covered the newest record and was taken after the row had been removed, it would come
\* back without one. Calls in the donor fail, a forward
\* it was waiting for may still land but is not acknowledged, and a read is sent
\* again. It also finds a prepared value, unless the log says how the batch has ended: of a key it
\* declares whichever leaf logged it, and of one that has moved if it held it, for it has it on
\* record. A batch whose end was on its way is told again.
\*
\* What the log says of a batch that has ended is stored at the donor like any other record. Handed on, it would be
\* lost if the sibling was told of the batch at its birth. Such a value can be older than the sibling's row. So no
\* snapshot is taken while rows may be away: without one, the donor reads the newer record back as well.
\* The donor goes by its stored row: it takes snapshots again once that no longer says that a division is on.
HandsOnWhileOpening == FALSE
SnapshotWhileRowsAreAway == FALSE

SnapshotLacksTheRow ==
    \/ durable = "narrowed"
    \/ durable = "idle" /\ phase # "idle" /\ srow >= log
    \/ SnapshotWhileRowsAreAway /\ srow >= log

Crash(replayed) ==
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ phase' = durable
    /\ chained' = chainDur
    /\ run' = FALSE
    /\ copied' = 0
    /\ replayed \/ SnapshotLacksTheRow
    /\ drow' = IF durable = "narrowed" THEN 0
                ELSE IF ~replayed THEN IF bst = "logged" THEN bver ELSE 0
                ELSE IF HandsOnWhileOpening /\ given = "told" /\ chainDur THEN 0
                ELSE log
    /\ wst' = CASE wst = "admitted" -> "idle"
                [] wst = "forward" /\ durable # "narrowed" -> "orphan"
                [] OTHER -> wst
    /\ cst' = CASE cst \in {"donor", "asked", "commit"} -> "idle"
                [] cst \in {"sibling", "siblingAsked"} /\ durable # "narrowed" -> "orphan"
                [] OTHER -> cst
    /\ cseen' = IF cst' \in {"siblingAsked", "orphanAsked"} THEN cseen ELSE 0
    /\ cfloor' = IF cst \in {"donor", "asked", "commit"} THEN 0 ELSE cfloor
    /\ bst' = IF bst \in {"checked", "logged"} \/ (bst = "forward" /\ durable # "narrowed")
              THEN IF dec = "none" THEN "done" ELSE "held"
              ELSE bst
    /\ dheld' = ((durable # "narrowed" \/ dheld) /\ dec # "none" /\ bst \notin {"logged", "done"})
    /\ UNCHANGED sheld
    /\ IF bst' = "done" /\ ~dheld' /\ ~sheld /\ ~(marked /\ dec = "committed" /\ srow < bver)
       THEN bver' = 0 /\ marked' = FALSE /\ dec' = "none" /\ masked' = FALSE
       ELSE UNCHANGED <<bver, marked, dec, masked>>
    /\ UNCHANGED <<durable, born, chainDur, linked, log, srow, given>>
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
    \/ MarkPrepared
    \/ Narrow
    \/ NarrowPersisted
    \/ Link
    \/ WriteArrives
    \/ \E del \in BOOLEAN : WriteLands(del)
    \/ \E del \in BOOLEAN : WriteForwarded(del)
    \/ PrepareLands
    \/ BatchCommits
    \/ BatchAborts
    \/ DecisionMasked
    \/ \E reached \in BOOLEAN : AbortSettles(reached)
    \/ SettleArrives
    \/ SettleLogs
    \/ SettleLands
    \/ SettleForwarded
    \/ \E k \in {"moved", "stays", "past"} : ReadStarts(k)
    \/ ReadAtCache
    \/ ReadAtDonor
    \/ ReadAtSibling
    \/ ReadAtRight
    \/ ConditionalStarts
    \/ ConditionalAtDonor
    \/ ConditionalAnswered
    \/ ConditionalCommits
    \/ ConditionalAtSibling
    \/ ConditionalAnsweredAtSibling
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
