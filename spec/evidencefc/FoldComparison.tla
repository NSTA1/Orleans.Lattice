---- MODULE FoldComparison ----
EXTENDS Naturals, FiniteSets

\* A shard merge that removes forgotten keys, while a leaf of the retiring shard divides (#7098).
\*
\* The retiring shard, the donor, hands its rows to the survivor. The survivor still holds old copies of
\* keys that a split had moved to the donor. If the donor has deleted such a key and compaction has
\* removed that delete, nothing arrives for it, and the old copy would be live again. So the last copy
\* compares: what the survivor holds and the donor does not is deleted.
\*
\* The donor is frozen for clients, but a leaf of it can be dividing. That leaf declares its old range,
\* and some of its rows are on its new leaf already. The parent learns of the new leaf only later.
\*
\* The rules. After a leaf is read, the comparison goes no further than to where the next leaf begins.
\* Before a key is deleted the donor is asked for it once more, and the question follows the chain: from
\* a leaf that does not hold the key to the next one, if that begins at the key or before. If no leaf
\* says that it covers the key, the key stays.
\*
\* Either rule alone keeps a plain row of the new leaf from being deleted, and yet both are needed. The
\* survivor can have the value of a batch already whose prepare the donor still holds. No copy brings
\* that, so only the second rule sees it. And a range delete that was issued before the donor's newest
\* write can land on the survivor late, and its tombstone refuses the copy. The comparison notes it, and
\* the donor's row is given back at the end. That works only if a key is compared after it was copied.
\*
\* See RefinementFoldComparison.md.
CONSTANT Gap      \* the donor's chain does not name the new leaf: v10.6.0 can have left that

Keys == 1..3
End == 4
Split == 2                        \* the first key of the new leaf
Kinds == {"same", "newer", "batch", "dead"}

VARIABLES
    kind,     \* what the donor has for each key: the row that the survivor has a copy of, a newer one,
              \* the prepare of a batch whose value the survivor has already, or nothing
    div,      \* the division of leaf A: "none", "open" (B is born and linked) or "ended"
    at,       \* the leaf that holds each row or prepare, or "none"
    knows,    \* the parent knows B
    surv,     \* the survivor's row: the "old" one from before the last copy, the "new" one from the donor,
              \* a range delete's "own" tombstone, or the merge's "tomb"
    late,     \* range deletes that have landed late
    cur,      \* the leaf that the last copy reads next, or "end"
    page,     \* the leaf read last: where its range ends, and the next leaf it names
    upTo,     \* the key up to which the two shards are compared
    cand,     \* the keys that are to be deleted if the donor does not hold them
    ask,      \* the question to the donor: the key, or 0, and the leaf that is asked
    refused,  \* the keys whose own tombstone was noted
    retired

donor == <<kind, div, at, knows>>
walk == <<cur, page, upTo, cand, ask, refused>>
vars == <<donor, surv, late, walk, retired>>

Min(x, y) == IF x < y THEN x ELSE y
Alive == {k \in Keys : kind[k] # "dead"}
Upper == {k \in Keys : k >= Split}
NoPage == [end |-> 1, next |-> "none"]
NoQuestion == [key |-> 0, leaf |-> "none"]

TypeOK ==
    /\ kind \in [Keys -> Kinds]
    /\ div \in {"none", "open", "ended"}
    /\ at \in [Keys -> {"A", "B", "none"}]
    /\ knows \in BOOLEAN
    /\ surv \in [Keys -> {"old", "new", "own", "tomb"}]
    /\ late \in 0..1
    /\ cur \in {"A", "B", "end"}
    /\ page \in [end : 1..End, next : {"B", "none"}]
    /\ upTo \in 1..End
    /\ cand \subseteq Keys
    /\ ask \in [key : 0..3, leaf : {"A", "B", "none"}]
    /\ refused \subseteq Keys
    /\ retired \in BOOLEAN

\* The merge deletes no key that the donor holds.
NoLiveKeyIsDeleted == \A k \in Alive : surv[k] # "tomb"
\* When the donor retires the survivor has every row of it, ...
EveryRowArrives == (retired /\ ~Gap) => \A k \in Alive : surv[k] = IF kind[k] = "batch" THEN "old" ELSE "new"
\* ... and no copy of a key whose delete the donor has forgotten.
ForgottenKeysGo == (retired /\ ~Gap) => \A k \in Keys \ Alive : surv[k] = "tomb"
MergeEnds == <>retired

Init ==
    /\ kind \in [Keys -> Kinds]
    /\ div = IF Gap THEN "ended" ELSE "none"
    /\ at = [k \in Keys |-> IF kind[k] = "dead" THEN "none" ELSE IF Gap /\ k >= Split THEN "B" ELSE "A"]
    /\ knows = FALSE
    /\ surv = [k \in Keys |-> "old"]
    /\ late = 0
    /\ cur = "A"
    /\ page = NoPage
    /\ upTo = 1
    /\ cand = {}
    /\ ask = NoQuestion
    /\ refused = {}
    /\ retired = FALSE

---------------------------------------------------------------------------
\* The donor's leaf divides, at any time. The new leaf is linked before a row or a prepare moves.
Divide ==
    /\ div = "none"
    /\ div' = "open"
    /\ UNCHANGED <<kind, at, knows, surv, late, walk, retired>>

MoveRow(k) ==
    /\ div = "open"
    /\ k \in Upper /\ at[k] = "A"
    /\ at' = [at EXCEPT ![k] = "B"]
    /\ UNCHANGED <<kind, div, knows, surv, late, walk, retired>>

EndDivision ==
    /\ div = "open"
    /\ \A k \in Upper : at[k] # "A"
    /\ div' = "ended"
    /\ UNCHANGED <<kind, at, knows, surv, late, walk, retired>>

ParentLearns ==
    /\ div = "ended" /\ ~Gap
    /\ ~knows
    /\ knows' = TRUE
    /\ UNCHANGED <<kind, div, at, surv, late, walk, retired>>

\* A range delete lands on the survivor. It is older than the donor's newest write of the key, so it loses
\* to that row if the row is there.
LateRangeDelete(k) ==
    /\ late < 1 /\ ~Gap
    /\ kind[k] = "newer"
    /\ surv[k] # "new"
    /\ surv' = [surv EXCEPT ![k] = "own"]
    /\ late' = late + 1
    /\ UNCHANGED <<donor, walk, retired>>

---------------------------------------------------------------------------
\* The last copy.

LinkOf(l) == IF l = "A" /\ div # "none" /\ ~Gap THEN "B" ELSE "none"
EndOf(l) == IF l = "A" /\ div = "ended" THEN Split ELSE End

\* A row from the donor. The survivor's own tombstone refuses it, and the merge's stands just above the
\* old copy, so it wins over a row that is the same. A prepare is no row, and is not copied.
Import(k) == IF surv[k] = "own" \/ (surv[k] = "tomb" /\ kind[k] = "same") THEN surv[k] ELSE "new"
ReadLeaf ==
    /\ cur # "end"
    /\ surv' = [k \in Keys |-> IF at[k] = cur /\ kind[k] # "batch" THEN Import(k) ELSE surv[k]]
    /\ page' = [end |-> EndOf(cur), next |-> LinkOf(cur)]
    /\ cur' = IF LinkOf(cur) = "B" THEN "B" ELSE "end"
    /\ UNCHANGED <<donor, late, upTo, cand, ask, refused, retired>>

\* What the donor's leaves so far have not brought is to be deleted.
Compared(e) == {k \in Keys : k >= upTo /\ k < e}
CompareTo(e) ==
    /\ cand' = cand \cup {k \in Compared(e) : surv[k] = "old"}
    /\ refused' = refused \cup {k \in Compared(e) : surv[k] = "own"}
    /\ upTo' = e

\* In the middle of the walk, when enough rows are waiting.
Reach == Min(page.end, Split)
CompareEarly ==
    /\ page.next = "B" /\ cur = "B"
    /\ Reach > upTo
    /\ CompareTo(Reach)
    /\ UNCHANGED <<donor, surv, late, cur, page, ask, retired>>

CompareRest ==
    /\ cur = "end"
    /\ upTo < End
    /\ CompareTo(End)
    /\ UNCHANGED <<donor, surv, late, cur, page, ask, retired>>

---------------------------------------------------------------------------
\* Before a key is deleted the donor is asked. The parent names a leaf.
AskParent(k) ==
    /\ ask.key = 0
    /\ k \in cand
    /\ ask' = [key |-> k, leaf |-> IF knows /\ k >= Split THEN "B" ELSE "A"]
    /\ UNCHANGED <<donor, surv, late, cur, page, upTo, cand, refused, retired>>

\* The leaf is read. If it does not hold the key, the next leaf is asked if that begins at the key or before.
\* A leaf that ends before the key cannot say that it is not there.
Follows(k, l) == LinkOf(l) = "B" /\ k >= Split
InDoubt(k, l) == k >= EndOf(l)
Tombstone(k) == IF surv[k] = "old" \/ (surv[k] = "new" /\ kind[k] = "same") THEN "tomb" ELSE surv[k]
ReadForKey ==
    LET k == ask.key l == ask.leaf
    IN  /\ k # 0
        /\ IF at[k] # l /\ Follows(k, l)
           THEN ask' = [ask EXCEPT !.leaf = "B"] /\ UNCHANGED <<surv, cand>>
           ELSE /\ ask' = NoQuestion
                /\ cand' = cand \ {k}
                /\ surv' = IF at[k] = l \/ InDoubt(k, l) THEN surv ELSE [surv EXCEPT ![k] = Tombstone(k)]
        /\ UNCHANGED <<donor, late, cur, page, upTo, refused, retired>>

\* The donor's row is given back where a tombstone was noted, and the donor retires.
Retire ==
    /\ ~retired
    /\ cur = "end" /\ upTo = End /\ cand = {}
    /\ surv' = [k \in Keys |-> IF k \in refused /\ at[k] # "none" THEN "new" ELSE surv[k]]
    /\ retired' = TRUE
    /\ UNCHANGED <<donor, late, walk>>

Stutter == UNCHANGED vars

Merge == ReadLeaf \/ CompareEarly \/ CompareRest \/ (\E k \in Keys : AskParent(k)) \/ ReadForKey \/ Retire

Next ==
    \/ Divide
    \/ \E k \in Keys : MoveRow(k)
    \/ EndDivision
    \/ ParentLearns
    \/ \E k \in Keys : LateRangeDelete(k)
    \/ ReadLeaf
    \/ CompareEarly
    \/ CompareRest
    \/ \E k \in Keys : AskParent(k)
    \/ ReadForKey
    \/ Retire
    \/ Stutter

Spec == Init /\ [][Next]_vars /\ WF_vars(Merge)
====
