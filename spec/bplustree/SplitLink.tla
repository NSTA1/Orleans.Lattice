---- MODULE SplitLink ----
\* Leaf split followed by the shard root linking the new sibling into its parent
\* (issue #4795). The leaf completes the split (birth, chain, row transfer,
\* SplitInFlight cleared) and returns a SplitResult in memory. The shard root
\* persists a PendingChildLink intent only afterwards, then links.
\*
\* The fix: completing the split also persists an unacknowledged-split marker on
\* the donor. Recovery entry points re-surface the result while the marker is
\* set, and the root acknowledges it only once the link intent is durable.
\*
\* Asynchronous completion (issue #5847, AsyncCompletion): under concurrent load
\* the write that finds the leaf over capacity offers the division to the shard
\* root, which takes it (drive) and the write is acknowledged at once. The root
\* then has the donor divide and holds the result as it holds one a write returns,
\* so the root, not the triggering write, drives the division and its link. A
\* lone writer's offer is declined and that write divides inline, so in this mode
\* a division is started either by a write (not fair) or by the root's drive
\* (fair). A drive that declines to start - the drain of commits admitted before
\* the heads does not finish - keeps the request and runs again, so a taken
\* division completes and is linked with no further write. With AsyncCompletion
\* FALSE every division runs inside the triggering write, as before.
EXTENDS Naturals, FiniteSets

CONSTANTS Keys, SplitKey, MaxCrashes, AsyncCompletion

VARIABLES rowsD, rowsS, acked, phase, born, chained, held, pending, linked, marker, crashes, drive

vars == <<rowsD, rowsS, acked, phase, born, chained, held, pending, linked, marker, crashes, drive>>

Moving == {k \in Keys : k >= SplitKey}

TypeOK ==
    /\ rowsD \subseteq Keys /\ rowsS \subseteq Keys /\ acked \subseteq Keys
    /\ phase \in {"idle", "intent", "moving", "done"}
    /\ born \in BOOLEAN /\ chained \in BOOLEAN
    /\ held \in BOOLEAN /\ pending \in BOOLEAN /\ linked \in BOOLEAN
    /\ marker \in BOOLEAN
    /\ crashes \in 0..MaxCrashes
    /\ drive \in BOOLEAN
    /\ (drive => AsyncCompletion)

\* No acknowledged key is ever lost or duplicated across the two halves.
NoKeyLostOrDuplicated ==
    /\ acked = rowsD \cup rowsS
    /\ rowsD \cap rowsS = {}

\* Once the split is complete and unlinked, some DURABLE record of the
\* obligation exists. The in-memory result (held) does not count.
LinkObligationDurable ==
    (phase = "done" /\ ~linked) => (pending \/ marker)

\* The root records a link intent only for a split the donor has completed, and
\* retires it when the link lands.
IntentOnlyForCompleteSplit == pending => phase = "done"
LinkedClearsIntent == linked => ~pending

\* The sibling is born before it is chained, and only for a split in flight.
ChainedImpliesBorn == chained => born
BornImpliesIntent == born => phase # "idle"

\* Only a leaf holding an acknowledged key divides.
SplitOnlyOfNonEmptyLeaf == phase # "idle" => acked # {}

Init ==
    /\ rowsD = {} /\ rowsS = {} /\ acked = {}
    /\ phase = "idle" /\ born = FALSE /\ chained = FALSE
    /\ held = FALSE /\ pending = FALSE /\ linked = FALSE /\ marker = FALSE
    /\ crashes = 0 /\ drive = FALSE

Write(k) ==
    /\ k \notin acked
    /\ acked' = acked \cup {k}
    /\ IF linked /\ k >= SplitKey
          THEN /\ rowsS' = rowsS \cup {k} /\ UNCHANGED rowsD
          ELSE /\ rowsD' = rowsD \cup {k} /\ UNCHANGED rowsS
    /\ UNCHANGED <<phase, born, chained, held, pending, linked, marker, crashes, drive>>

\* The shard root takes a division off a write: a write that leaves the leaf over
\* capacity while the root has another write in flight, the donor's re-request
\* after a back-off, or an activation finding durable split state. One request
\* is outstanding at a time (single-flight).
Request ==
    /\ AsyncCompletion /\ ~drive
    /\ drive' = TRUE
    /\ UNCHANGED <<rowsD, rowsS, acked, phase, born, chained, held, pending, linked, marker, crashes>>

\* The root's drive finds nothing to divide and the request is retired.
NothingToDo ==
    /\ drive /\ phase = "idle" /\ rowsD = {}
    /\ drive' = FALSE
    /\ UNCHANGED <<rowsD, rowsS, acked, phase, born, chained, held, pending, linked, marker, crashes>>

\* The root's drive finds the donor declining to start the division (the drain
\* of commits admitted before the heads did not finish, or another turn holds
\* the split gate). Nothing is persisted; the request is kept and re-driven.
Decline ==
    /\ drive /\ phase = "idle" /\ rowsD # {}
    /\ drive' = TRUE
    /\ UNCHANGED <<rowsD, rowsS, acked, phase, born, chained, held, pending, linked, marker, crashes>>

\* A division starts: inside a write (inline, or a lone writer whose offer the
\* root declined), or on the root's drive.
SplitIntent ==
    /\ phase = "idle" /\ rowsD # {}
    /\ phase' = "intent"
    /\ UNCHANGED <<rowsD, rowsS, acked, born, chained, held, pending, linked, marker, crashes, drive>>

Birth ==
    /\ phase = "intent" /\ ~born
    /\ born' = TRUE
    /\ UNCHANGED <<rowsD, rowsS, acked, phase, chained, held, pending, linked, marker, crashes, drive>>

Chain ==
    /\ phase = "intent" /\ born /\ ~chained
    /\ chained' = TRUE /\ phase' = "moving"
    /\ UNCHANGED <<rowsD, rowsS, acked, born, held, pending, linked, marker, crashes, drive>>

MoveRow(k) ==
    /\ phase = "moving" /\ k \in rowsD /\ k \in Moving
    /\ rowsS' = rowsS \cup {k} /\ rowsD' = rowsD \ {k}
    /\ UNCHANGED <<acked, phase, born, chained, held, pending, linked, marker, crashes, drive>>

\* The donor completes the division and sets its marker. The result is returned
\* to the root that drove it: up the triggering write inline, or to the root's
\* own drive.
FinishSplit ==
    /\ phase = "moving" /\ \A k \in rowsD : k \notin Moving
    /\ phase' = "done" /\ held' = TRUE /\ marker' = TRUE
    /\ UNCHANGED <<rowsD, rowsS, acked, born, chained, pending, linked, crashes, drive>>

\* The root persists the link intent for a result it holds.
RecordPending ==
    /\ phase = "done" /\ held /\ ~pending /\ ~linked
    /\ pending' = TRUE
    /\ UNCHANGED <<rowsD, rowsS, acked, phase, born, chained, held, linked, marker, crashes, drive>>

\* The root acknowledges the donor once the intent is durable (or the link is done).
Acknowledge ==
    /\ marker /\ (pending \/ linked)
    /\ marker' = FALSE
    /\ UNCHANGED <<rowsD, rowsS, acked, phase, born, chained, held, pending, linked, crashes, drive>>

\* The donor hands a still-marked result to the root: a recovery entry point of a
\* later call, or the root's drive, which finds the unlinked division on its next
\* pass whenever the link has not landed.
Resurface ==
    /\ marker /\ ~held /\ ~pending /\ ~linked
    /\ held' = TRUE
    /\ UNCHANGED <<rowsD, rowsS, acked, phase, born, chained, pending, linked, marker, crashes, drive>>

Link ==
    /\ phase = "done" /\ (pending \/ held) /\ ~linked
    /\ linked' = TRUE /\ pending' = FALSE /\ held' = FALSE
    /\ UNCHANGED <<rowsD, rowsS, acked, phase, born, chained, marker, crashes, drive>>

\* The shard root loses its in-memory result. Durable state survives.
Crash ==
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1 /\ held' = FALSE
    /\ UNCHANGED <<rowsD, rowsS, acked, phase, born, chained, pending, linked, marker, drive>>

Stutter == acked = Keys /\ phase = "done" /\ linked /\ ~marker /\ UNCHANGED vars

Next ==
    \/ \E k \in Keys : Write(k)
    \/ Request
    \/ NothingToDo
    \/ Decline
    \/ SplitIntent
    \/ Birth
    \/ Chain
    \/ \E k \in Keys : MoveRow(k)
    \/ FinishSplit
    \/ RecordPending
    \/ Acknowledge
    \/ Resurface
    \/ Link
    \/ Crash
    \/ Stutter

\* A division the root has taken starts on its drive, so that start is fair: no
\* further write is needed. A division started inside a write is not fair, as
\* before.
Spec == Init /\ [][Next]_vars
        /\ WF_vars(drive /\ SplitIntent)
        /\ WF_vars(Birth) /\ WF_vars(Chain) /\ WF_vars(FinishSplit)
        /\ WF_vars(RecordPending) /\ WF_vars(Acknowledge)
        /\ WF_vars(Resurface) /\ WF_vars(Link)
        /\ \A k \in Keys : WF_vars(MoveRow(k))

SplitEventuallyLinked == (phase = "done") ~> linked

\* A division the root has taken, of a leaf with rows to divide, completes and is
\* linked with no further write (issue #5847). Writes are not fair, so the
\* property holds only if the root's drive starts the division and links it.
SplitCompletesWithoutWrite == (drive /\ rowsD # {}) ~> (phase = "done" /\ linked)
====
