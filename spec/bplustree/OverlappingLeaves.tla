---- MODULE OverlappingLeaves ----
EXTENDS Naturals

\* A leaf that v10.6.0 left with a range that overlaps the next one's (#7087).
\*
\* In v10.6.0 a counter write could divide a leaf a second time beside a division under way. If the second
\* one chose a higher key, the leaf ended there again, above where its next leaf begins. Reads by key never
\* go to it for the keys between. But it holds rows of them again as soon as it has opened, and a scan that
\* has read them there takes the next leaf for one it has passed, and leaves that one's keys out.
\*
\* Such a row can be an old copy. It can also be the only copy of a write, for a moment during the second
\* division. The leaf cannot tell. Handed on, an old copy can bring a deleted key back.
\*
\* The rules.
\* 1. Before the leaf answers a scan, a count or a copy, it asks its next leaf where that begins, and ends
\*    there. If the next leaf is the second division's, which has no keys at all, that is where it ends.
\* 2. It does not ask while it divides: the new leaf then begins below the leaf's end by rights.
\* 3. The rows from there on are set aside. No read sees them, nobody gets them, and every snapshot keeps them.
\* 4. An opening skips what the log holds of keys the leaf does not claim. So the lower end is stored only
\*    once a snapshot has these rows.
\* 5. A leaf that has rows set aside does not take over the range they are in.
\*
\* One key that both leaves claim, the leaf, and the next one. See OverlappingLeavesRefinement.md.

VARIABLES
    kind,    \* the tree: "twice" divided, "divides" now for the first time, or "sound"
    first,   \* the version of the key in the old leaf's row, 0 for none. 1 is what the next leaf got as well,
             \* 2 is a write that only the old leaf has
    twin,    \* the second new leaf, which has no keys, is still in the chain
    end,     \* where the old leaf ends: "right" below the key, or "high" above it
    up,      \* the old leaf is open
    asked,   \* it knows its end
    here,    \* its row of the key, as reads see it
    aside,   \* the same, set aside
    snap,    \* the same, in the stored snapshot
    log,     \* its log still has the record of that row
    owned,   \* the version in the next leaf's row, 0 for none
    ver,     \* the newest version by a call for the key
    gone,    \* that is a delete
    moved,   \* the division has moved the row
    taken    \* the leaf has taken over the next one's range

old == <<end, up, asked, here, aside>>
stored == <<snap, log>>
owner == <<owned, ver, gone>>
vars == <<kind, first, twin, old, stored, owner, moved, taken>>

Max(x, y) == IF x > y THEN x ELSE y

TypeOK ==
    /\ kind \in {"twice", "divides", "sound"}
    /\ first \in 0..2
    /\ end \in {"right", "high"}
    /\ up \in BOOLEAN
    /\ here \in 0..2 /\ aside \in 0..2 /\ snap \in 0..2 /\ owned \in 0..2 /\ ver \in 1..2
    /\ twin \in BOOLEAN /\ asked \in BOOLEAN /\ log \in BOOLEAN /\ gone \in BOOLEAN
    /\ moved \in BOOLEAN /\ taken \in BOOLEAN

Damaged == kind = "twice" /\ ~taken
\* What the leaf would read if it opened now.
Readable == IF snap # 0 THEN snap ELSE IF log /\ end = "high" THEN first ELSE 0

\* A scan and a count have of the key what a read by key has: they pass the old leaf and see nothing of it there.
ScansSayWhatReadsSay == Damaged /\ up /\ asked => end = "right" /\ here = 0

\* The old leaf still has the row, whatever it was.
NothingIsThrownAway ==
    Damaged => IF up THEN first \in {here, aside} ELSE Readable = first

\* The owner of the key has its newest version, or nothing after the delete has been cleaned up.
Current(v) == v = ver \/ (v = 0 /\ gone)
TheOwnerIsCurrent ==
    IF taken THEN up => here = 0
    ELSE kind # "divides" \/ end = "right" => Current(owned)

\* A tree without the damage is left alone.
SoundTreesAreLeftAlone ==
    /\ kind = "sound" => end = "high" /\ aside = 0
    /\ kind = "divides" /\ end = "high" => aside = 0

\* The row of a division under way is on one of the two leaves.
NoMovedRowIsLost ==
    kind = "divides" /\ owned = 0 /\ ~gone => 1 = IF up THEN here ELSE Readable

Closed(k, f, t, s, o) ==
    /\ kind = k /\ first = f /\ twin = t /\ snap = (IF s THEN f ELSE 0) /\ log = (~s /\ f # 0) /\ owned = o
Init ==
    /\ \/ \E f \in 0..2, t \in BOOLEAN, s \in BOOLEAN : (f = 0 => ~s) /\ Closed("twice", f, t, s, 1)
       \/ \E s \in BOOLEAN : Closed("divides", 1, FALSE, s, 0)
       \/ Closed("sound", 0, FALSE, FALSE, 1)
    /\ end = "high"
    /\ up = FALSE
    /\ asked = FALSE
    /\ here = 0 /\ aside = 0
    /\ ver = 1 /\ gone = FALSE
    /\ moved = FALSE /\ taken = FALSE

---------------------------------------------------------------------------
\* The old leaf stops, at any moment.
Crash ==
    /\ up
    /\ up' = FALSE
    /\ asked' = FALSE
    /\ here' = 0 /\ aside' = 0
    /\ moved' = FALSE
    /\ UNCHANGED <<kind, first, twin, end, stored, owner, taken>>

\* It opens: from its snapshot, and then the log, of which it reads the keys it claims. If it has ended where
\* the next leaf begins before, the snapshot can still have the row.
Open ==
    /\ ~up
    /\ up' = TRUE
    /\ asked' = (end = "right")
    /\ here' = IF end = "right" THEN 0 ELSE Readable
    /\ aside' = IF end = "right" THEN Readable ELSE 0
    /\ UNCHANGED <<kind, first, twin, end, stored, owner, moved, taken>>

\* It asks its next leaf. Without keys, that one names where it ends, which is where the one behind it begins.
\* If it gets no answer, or cannot store the row, it goes on as before.
NextBegins == IF kind = "sound" \/ taken THEN "high" ELSE "right"
Ask ==
    /\ up /\ end = "high" /\ ~asked
    /\ kind # "divides"
    /\ NextBegins = "right" /\ here # 0 => snap = here
    /\ end' = NextBegins
    /\ asked' = TRUE
    /\ aside' = IF NextBegins = "right" THEN here ELSE aside
    /\ here' = IF NextBegins = "right" THEN 0 ELSE here
    /\ UNCHANGED <<kind, first, twin, up, stored, owner, moved, taken>>

\* It stores a snapshot.
Snapshot ==
    /\ up
    /\ snap # Max(here, aside)
    /\ snap' = Max(here, aside)
    /\ UNCHANGED <<kind, first, twin, old, log, owner, moved, taken>>

\* The log is trimmed: what a snapshot has, or what no leaf claims any more.
Trim ==
    /\ log
    /\ snap = first \/ end = "right"
    /\ log' = FALSE
    /\ UNCHANGED <<kind, first, twin, old, snap, owner, moved, taken>>

---------------------------------------------------------------------------
\* The key is written or deleted by a call. The parent sends it to the next leaf.
Write(del) ==
    /\ ~taken
    /\ kind = "divides" => end = "right"
    /\ ver = 1 /\ owned = 1
    /\ ver' = 2 /\ gone' = del
    /\ owned' = 2
    /\ UNCHANGED <<kind, first, twin, old, stored, moved, taken>>

\* A deleted row is cleaned up, a day after its delete by default.
CleanUp ==
    /\ gone /\ owned = 2
    /\ owned' = 0
    /\ UNCHANGED <<kind, first, twin, old, stored, ver, gone, moved, taken>>

\* The leaf without keys is taken out of the chain. Its range adds nothing to the old leaf's.
TakeEmpty ==
    /\ twin /\ up
    /\ twin' = FALSE
    /\ UNCHANGED <<kind, first, old, stored, owner, moved, taken>>

\* The next leaf has become empty, and the old one takes over its range.
TakeNext ==
    /\ Damaged /\ ~twin /\ up /\ end = "right"
    /\ gone /\ owned = 0
    /\ aside = 0
    /\ taken' = TRUE
    /\ end' = "high"
    /\ log' = FALSE
    /\ UNCHANGED <<kind, first, twin, up, asked, here, aside, snap, owner, moved>>

\* A division moves the row, and the leaf then ends below the key.
Move ==
    /\ kind = "divides" /\ up /\ end = "high" /\ ~moved
    /\ moved' = TRUE
    /\ owned' = Max(owned, here)
    /\ here' = 0
    /\ UNCHANGED <<kind, first, twin, end, up, asked, aside, stored, ver, gone, taken>>

EndDivision ==
    /\ kind = "divides" /\ up /\ end = "high" /\ moved
    /\ end' = "right"
    /\ UNCHANGED <<kind, first, twin, up, asked, here, aside, stored, owner, moved, taken>>

Stutter == UNCHANGED vars

Next ==
    \/ Crash
    \/ Open
    \/ Ask
    \/ Snapshot
    \/ Trim
    \/ \E del \in BOOLEAN : Write(del)
    \/ CleanUp
    \/ TakeEmpty
    \/ TakeNext
    \/ Move
    \/ EndDivision
    \/ Stutter

Spec == Init /\ [][Next]_vars
====
