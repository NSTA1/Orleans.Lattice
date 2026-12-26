---- MODULE BulkLoadParts ----
EXTENDS Integers, FiniteSets

\* What a bulk load makes before its new tree is published, when it breaks off (#7139).
\*
\* A load into an empty shard makes its leaves and their parent first, and only then names them as the
\* shard's tree. If it breaks off before that and is not made again, nothing names them, and every leaf
\* holds the log of the whole tree back.
\*
\* The rule. The load notes itself in the shard's row before it makes the first part. The write that
\* publishes the tree takes the note away. A note that stays belongs to a load that broke off: its parts
\* are cleared, and then the note. A purge clears them at any time.
\*
\* The new root is shown before it is stored. A write goes into it only once it is stored. Otherwise a
\* crash would take an acknowledged write away with the tree, because nothing leads to that tree then.
\*
\* One shard, one load that can be made again, one write. See BulkLoadPartsRefinement.md.
CONSTANTS
    MaxAttempts,
    MaxCrashes

Leaves == {"left", "right"}
Parts == Leaves \cup {"parent"}
Roots == {"none", "first", "loaded"}

VARIABLES
    root,     \* the root in the shard's row: none, the first leaf that any call makes, or the loaded tree
    note,     \* whether the row has the note
    shown,    \* the root that calls see
    job,      \* what the shard's turn does: "idle", "making" or "clearing"
    made,     \* the parts of the load that exist
    inFirst,  \* whether the first leaf has it
    inLoaded, \* whether the loaded tree has it
    wrote,    \* ghost: the write is acknowledged
    purged,   \* the shard has been purged
    attempts, \* how often the load has begun
    crashes

shard == <<root, note, shown>>
write == <<inFirst, inLoaded, wrote>>
bounds == <<attempts, crashes>>
vars == <<shard, job, made, write, purged, bounds>>

TypeOK ==
    /\ root \in Roots
    /\ note \in BOOLEAN
    /\ shown \in Roots
    /\ job \in {"idle", "making", "clearing"}
    /\ made \subseteq Parts
    /\ inFirst \in BOOLEAN
    /\ inLoaded \in BOOLEAN
    /\ wrote \in BOOLEAN
    /\ purged \in BOOLEAN
    /\ attempts \in 0..MaxAttempts
    /\ crashes \in 0..MaxCrashes

\* A tree that calls see has all its parts.
TreeIsWhole == shown = "loaded" => made = Parts

\* Whatever exists is named by the shard's row: by the note or as its tree.
EveryPartIsNamed == made # {} => note \/ root = "loaded"

\* The write is where a new activation of the shard finds it.
WriteStays ==
    wrote /\ ~purged => \/ root = "first" /\ inFirst
                        \/ root = "loaded" /\ inLoaded

\* The loaded tree shows a write from the first leaf, and one of its own.
WriteIsShown == wrote /\ ~purged /\ shown = "loaded" => inLoaded

\* A purge leaves nothing behind.
PurgeLeavesNothing == purged => made = {}

\* The parts are the shard's tree, or they go.
NothingIsLeftOver == []<>(made = {} \/ shown = "loaded")

Init ==
    /\ root = "none"
    /\ note = FALSE
    /\ shown = "none"
    /\ job = "idle"
    /\ made = {}
    /\ inFirst = FALSE
    /\ inLoaded = FALSE
    /\ wrote = FALSE
    /\ purged = FALSE
    /\ attempts = 0
    /\ crashes = 0

---------------------------------------------------------------------------
\* The load.

Begin ==
    /\ job = "idle"
    /\ ~purged
    /\ shown # "loaded"
    /\ attempts < MaxAttempts
    /\ attempts' = attempts + 1
    /\ note' = TRUE
    /\ job' = "making"
    /\ UNCHANGED <<root, shown, made, write, purged, crashes>>

\* A part of an earlier attempt is used again. The parent comes last.
Make(part) ==
    /\ job = "making"
    /\ part \notin made
    /\ part = "parent" => Leaves \subseteq made
    /\ made' = made \cup {part}
    /\ UNCHANGED <<shard, job, write, purged, bounds>>

\* The rows of the first leaf go into the loaded tree.
Publish ==
    /\ job = "making"
    /\ made = Parts
    /\ shown' = "loaded"
    /\ inLoaded' = inFirst
    /\ job' = "idle"
    /\ UNCHANGED <<root, note, made, inFirst, wrote, purged, bounds>>

\* The load's own write, or the shard's next one if that fails.
Store ==
    /\ shown = "loaded"
    /\ root # "loaded"
    /\ root' = "loaded"
    /\ note' = FALSE
    /\ UNCHANGED <<shown, job, made, write, purged, bounds>>

BreaksOff ==
    /\ job = "making"
    /\ job' = "idle"
    /\ UNCHANGED <<shard, made, write, purged, bounds>>

Crash ==
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ shown' = root
    /\ job' = "idle"
    /\ inLoaded' = (inLoaded /\ root = "loaded")
    /\ UNCHANGED <<root, note, made, inFirst, wrote, purged, attempts>>

---------------------------------------------------------------------------
\* Other calls.

\* The first call of a shard without a root makes the first leaf. It can run beside the load.
FirstLeaf ==
    /\ shown = "none"
    /\ ~purged
    /\ root' = "first"
    /\ shown' = "first"
    /\ UNCHANGED <<note, job, made, write, purged, bounds>>

\* A call that meets a tree which is not stored yet stores it first, or fails.
Write ==
    /\ ~wrote
    /\ ~purged
    /\ shown # "none"
    /\ shown = root
    /\ wrote' = TRUE
    /\ inFirst' = (shown = "first")
    /\ inLoaded' = (shown = "loaded")
    /\ UNCHANGED <<shard, job, made, purged, bounds>>

---------------------------------------------------------------------------
\* The clean-up. It never shares a turn with the load.

ClearBegins ==
    /\ job = "idle"
    /\ note
    /\ ~purged
    /\ shown # "loaded"
    /\ job' = "clearing"
    /\ UNCHANGED <<shard, made, write, purged, bounds>>

ClearPart(part) ==
    /\ job = "clearing"
    /\ part \in made
    /\ made' = made \ {part}
    /\ UNCHANGED <<shard, job, write, purged, bounds>>

ClearEnds ==
    /\ job = "clearing"
    /\ made = {}
    /\ note' = FALSE
    /\ job' = "idle"
    /\ UNCHANGED <<root, shown, made, write, purged, bounds>>

\* The purge finds the parts by the note, or as the shard's tree.
Purge ==
    /\ job = "idle"
    /\ ~purged
    /\ purged' = TRUE
    /\ made' = IF note \/ shown = "loaded" THEN {} ELSE made
    /\ root' = "none"
    /\ shown' = "none"
    /\ note' = FALSE
    /\ UNCHANGED <<job, write, bounds>>

Stutter == UNCHANGED vars

Next ==
    \/ Begin
    \/ \E part \in Parts : Make(part)
    \/ Publish
    \/ Store
    \/ BreaksOff
    \/ Crash
    \/ FirstLeaf
    \/ Write
    \/ ClearBegins
    \/ \E part \in Parts : ClearPart(part)
    \/ ClearEnds
    \/ Purge
    \/ Stutter

LoadGoesOn == (\E part \in Parts : Make(part)) \/ Publish
ClearGoesOn == ClearBegins \/ (\E part \in Parts : ClearPart(part)) \/ ClearEnds

Spec == Init /\ [][Next]_vars /\ WF_vars(LoadGoesOn) /\ WF_vars(ClearGoesOn)
====
