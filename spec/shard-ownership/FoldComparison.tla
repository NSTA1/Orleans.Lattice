---- MODULE FoldComparison ----
EXTENDS Naturals, FiniteSets

\* A shard merge that removes forgotten keys, while a leaf of the retiring shard divides (#7098, #7104).
\*
\* The retiring shard, the donor, hands its rows to the survivor. The survivor still holds old copies of
\* keys that a split had moved to the donor. If the donor has deleted such a key and compaction has
\* removed that delete, nothing arrives for it, and the old copy would be live again. So the last copy
\* compares: what the survivor holds and the donor does not is deleted.
\*
\* The donor is frozen for clients, but a leaf of it can be dividing. That leaf declares its old range,
\* and some of its rows are on its new leaf already. The parent learns of the new leaf only later. An
\* undecided batch can still commit. Its prepare stays on the old leaf, also after the division, and
\* its value goes to the leaf that has the key then. The survivor can have that value already.
\*
\* The rules.
\* 1. After a leaf is read, the comparison goes no further than to where the next leaf begins.
\* 2. The last copy notes the prepares of a leaf before it reads its rows. Such a key is not deleted.
\* 3. Before a key is deleted the donor is asked for it once more. The question goes from leaf to leaf as
\*    long as the next one begins at the key or before. If no leaf says that it covers the key, it stays.
\* 4. The rows of several leaves are collected and sent together. Both halves of a dividing leaf can hold a
\*    key, and the old one the newer row. So what is collected is sent before a key comes a second time.
\*
\* See RefinementFoldComparison.md, also for what each of them is needed for.
CONSTANT Gap      \* the donor's chain does not name the new leaf: v10.6.0 can have left that

Keys == 1..2
End == 3
Split == 2                        \* the first key of the new leaf

\* The versions of a key: 0 none, 1 a tombstone that is older than the survivor's copy, 2 what the
\* survivor holds before the last copy, 3 a newer row, which can be a delete.
Versions == 0..3

VARIABLES
    rows,     \* the version that each leaf of the donor holds
    gone,     \* the keys whose version 3 is a delete
    prep,     \* the keys for which leaf A holds the prepare of a batch whose value is version 2
    truth,    \* the newest version that the donor has stored
    div,      \* the division of leaf A: "none", "open" (B is born and linked) or "ended"
    surv,     \* the survivor's row: the "old" one from before the last copy, the "same" one when the donor
              \* has it too, the donor's "new" one or its delete ("del"), a range delete's "own" tombstone,
              \* the merge's "tomb", or a "stray" row that the survivor wrote itself and that refuses a copy
    late,     \* range deletes that have landed late
    noted,    \* the prepares of leaf A are noted
    held,     \* the keys they are for
    batch,    \* the rows that are read and not sent yet: a version for each key, or 0
    copied,   \* for a stray row: the newest version read from the donor so far
    cur,      \* the leaf that the last copy reads next, or "end"
    page,     \* the leaf read last: where its range ends, and the next leaf it names
    upTo,     \* the key up to which the two shards are compared
    cand,     \* the keys that are to be deleted if the donor does not hold them
    ask,      \* the question to the donor: the key, or 0, the leaf that is asked, and the newest version so far
    refused,  \* the keys whose own tombstone was noted
    retired

donor == <<rows, gone, prep, truth, div>>
walk == <<noted, held, batch, copied, cur, page, upTo, cand, ask, refused>>
vars == <<donor, surv, late, walk, retired>>

Min(x, y) == IF x < y THEN x ELSE y
Max(x, y) == IF x > y THEN x ELSE y
Newest(k) == Max(rows["A"][k], rows["B"][k])
Upper == {k \in Keys : k >= Split}
NoRows == [k \in Keys |-> 0]
NoPage == [end |-> 1, next |-> "none"]
NoQuestion == [key |-> 0, leaf |-> "none", best |-> 0]

TypeOK ==
    /\ rows \in [{"A", "B"} -> [Keys -> Versions]]
    /\ gone \subseteq Keys
    /\ prep \subseteq Keys
    /\ truth \in [Keys -> Versions]
    /\ div \in {"none", "open", "ended"}
    /\ surv \in [Keys -> {"old", "same", "new", "del", "own", "tomb", "stray"}]
    /\ late \in 0..1
    /\ noted \in BOOLEAN
    /\ held \subseteq Keys
    /\ batch \in [Keys -> Versions]
    /\ copied \in [Keys -> Versions]
    /\ cur \in {"A", "B", "end"}
    /\ page \in [end : 1..End, next : {"B", "none"}]
    /\ upTo \in 1..End
    /\ cand \subseteq Keys
    /\ ask \in [key : 0..2, leaf : {"A", "B", "none"}, best : Versions]
    /\ refused \subseteq Keys
    /\ retired \in BOOLEAN

Alive == {k \in Keys : k \in prep \/ truth[k] = 2 \/ (truth[k] = 3 /\ k \notin gone)}

\* The merge deletes no key that the donor holds.
NoLiveKeyIsDeleted == \A k \in Alive : surv[k] \notin {"tomb", "del"}
\* When the donor retires the survivor has every row of it, ...
EveryRowArrives == (retired /\ ~Gap) => \A k \in Keys :
    truth[k] = 3 => surv[k] = IF k \in gone THEN "del" ELSE "new"
\* ... and no copy of a key whose delete the donor has forgotten.
ForgottenKeysGo == (retired /\ ~Gap) => \A k \in Keys \ Alive : truth[k] < 3 => surv[k] = "tomb"
MergeEnds == <>retired

\* While a leaf divides, either half can hold the newer version of a key.
Start(d, a, b, g, p) ==
    /\ div = d
    /\ rows = [l \in {"A", "B"} |-> IF l = "A" THEN a ELSE b]
    /\ truth = [k \in Keys |-> Max(a[k], b[k])]
    /\ gone = g
    /\ prep = p
    /\ \A k \in Keys \ Upper : b[k] = 0
    /\ d = "none" => b = [k \in Keys |-> 0]
    /\ d = "ended" => \A k \in Upper : a[k] < 2
    /\ \A k \in g : Max(a[k], b[k]) = 3
    /\ \A k \in p : Max(a[k], b[k]) < 2

Init ==
    /\ \E a, b \in [Keys -> Versions], g, p \in SUBSET Keys :
          IF Gap THEN Start("ended", a, b, g, p) ELSE \E d \in {"none", "open"} : Start(d, a, b, g, p)
    /\ surv \in [Keys -> {"old", "stray"}]
    /\ \A k \in Keys : surv[k] = "stray" => k \notin prep /\ (truth[k] < 2 \/ k \in gone)
    /\ late = 0
    /\ noted = FALSE
    /\ held = {}
    /\ batch = NoRows
    /\ copied = NoRows
    /\ cur = "A"
    /\ page = NoPage
    /\ upTo = 1
    /\ cand = {}
    /\ ask = NoQuestion
    /\ refused = {}
    /\ retired = FALSE

---------------------------------------------------------------------------
\* The donor's leaf divides, at any time. The new leaf is linked before a row moves.
Divide ==
    /\ div = "none"
    /\ div' = "open"
    /\ UNCHANGED <<rows, gone, prep, truth, surv, late, walk, retired>>

MoveRow(k) ==
    /\ div = "open"
    /\ k \in Upper /\ rows["A"][k] # 0
    /\ rows' = [rows EXCEPT !["A"][k] = 0, !["B"][k] = Newest(k)]
    /\ UNCHANGED <<gone, prep, truth, div, surv, late, walk, retired>>

\* It does not wait for a prepare.
EndDivision ==
    /\ div = "open"
    /\ \A k \in Upper : rows["A"][k] = 0
    /\ div' = "ended"
    /\ UNCHANGED <<rows, gone, prep, truth, surv, late, walk, retired>>

\* A batch commits. Its value is stored on the leaf that has the key now before the prepare goes.
Commit(k) ==
    /\ k \in prep
    /\ prep' = prep \ {k}
    /\ truth' = [truth EXCEPT ![k] = 2]
    /\ LET l == IF k >= Split /\ div = "ended" THEN "B" ELSE "A"
       IN  rows' = [rows EXCEPT ![l][k] = 2]
    /\ UNCHANGED <<gone, div, surv, late, walk, retired>>

\* A range delete lands on the survivor. It is older than the donor's newest write of the key, so it loses
\* to that row if the row is there.
LateRangeDelete(k) ==
    /\ late < 1 /\ ~Gap
    /\ truth[k] = 3 /\ k \notin gone
    /\ surv[k] # "new"
    /\ surv' = [surv EXCEPT ![k] = "own"]
    /\ late' = late + 1
    /\ UNCHANGED <<donor, walk, retired>>

---------------------------------------------------------------------------
\* The last copy.

LinkOf(l) == IF l = "A" /\ div # "none" /\ ~Gap THEN "B" ELSE "none"
EndOf(l) == IF l = "A" /\ div = "ended" THEN Split ELSE End

\* Leaf B is born by the division and holds no prepare.
NotePrepares ==
    /\ ~noted
    /\ noted' = TRUE
    /\ held' = prep
    /\ UNCHANGED <<donor, surv, late, batch, copied, cur, page, upTo, cand, ask, refused, retired>>

\* A row from the donor. The survivor's own tombstone refuses it, and the merge's stands just above the
\* old copy, so it wins over a row that is the same.
Import(k, v) ==
    CASE v < 2 \/ surv[k] = "stray" -> surv[k]
      [] v = 2 /\ surv[k] # "stray" -> IF surv[k] = "old" THEN "same" ELSE surv[k]
      [] v = 3 /\ surv[k] # "stray" -> IF surv[k] = "own" THEN "own" ELSE IF k \in gone THEN "del" ELSE "new"
Sent(b) == [k \in Keys |-> Import(k, b[k])]
ComesAgain == \E k \in Keys : batch[k] # 0 /\ rows[cur][k] # 0
ReadLeaf ==
    /\ cur # "end"
    /\ noted
    /\ surv' = IF ComesAgain THEN Sent(batch) ELSE surv
    /\ batch' = [k \in Keys |-> IF rows[cur][k] # 0 THEN rows[cur][k] ELSE IF ComesAgain THEN 0 ELSE batch[k]]
    /\ copied' = [k \in Keys |-> IF surv[k] = "stray" THEN Max(copied[k], rows[cur][k]) ELSE 0]
    /\ page' = [end |-> EndOf(cur), next |-> LinkOf(cur)]
    /\ cur' = IF LinkOf(cur) = "B" THEN "B" ELSE "end"
    /\ UNCHANGED <<donor, late, noted, held, upTo, cand, ask, refused, retired>>

\* The batch is sent when it is full, before a comparison and at the end.
SendBatch ==
    /\ batch # NoRows
    /\ surv' = Sent(batch)
    /\ batch' = NoRows
    /\ UNCHANGED <<donor, late, noted, held, copied, cur, page, upTo, cand, ask, refused, retired>>

\* What the donor's leaves so far have not brought is to be deleted, and so is a stray row for which the
\* newest version they brought is a delete.
Missing(k) ==
    \/ surv[k] = "old"
    \/ surv[k] = "stray" /\ (copied[k] < 2 \/ (copied[k] = 3 /\ k \in gone))
Compared(e) == {k \in Keys : k >= upTo /\ k < e}
CompareTo(e) ==
    /\ cand' = cand \cup {k \in Compared(e) : Missing(k)}
    /\ refused' = refused \cup {k \in Compared(e) : surv[k] = "own"}
    /\ upTo' = e

\* In the middle of the walk, when enough rows are waiting. Only what was sent can be compared.
Reach == Min(page.end, Split)
CompareEarly ==
    /\ page.next = "B" /\ cur = "B"
    /\ batch = NoRows
    /\ Reach > upTo
    /\ CompareTo(Reach)
    /\ UNCHANGED <<donor, surv, late, noted, held, batch, copied, cur, page, ask, retired>>

CompareRest ==
    /\ cur = "end" /\ noted
    /\ batch = NoRows
    /\ upTo < End
    /\ CompareTo(End)
    /\ UNCHANGED <<donor, surv, late, noted, held, batch, copied, cur, page, ask, retired>>

---------------------------------------------------------------------------
\* Before a key is deleted the donor is asked. The parent names a leaf. Once the division has ended that
\* can be the new one.
AskParent(k, l) ==
    /\ ask.key = 0
    /\ k \in cand
    /\ l = "B" => k >= Split /\ div = "ended"
    /\ ask' = [key |-> k, leaf |-> l, best |-> 0]
    /\ UNCHANGED <<donor, surv, late, noted, held, batch, copied, cur, page, upTo, cand, refused, retired>>

\* The leaf is read, and the next one if that begins at the key or before. The newest version counts. A
\* leaf that ends before the key cannot say that it is not there, nor that it is deleted. If the donor has a
\* delete that the survivor's stray row has refused, that is brought over now.
Follows(k, l) == LinkOf(l) = "B" /\ k >= Split
InDoubt(k, l) == k >= EndOf(l)
Stays(k, l, v) == k \in held \/ InDoubt(k, l)
Settled(k, v) ==
    IF v = 3 /\ k \in gone /\ surv[k] = "stray" THEN "del"
    ELSE IF v >= 2 \/ surv[k] \notin {"old", "same", "stray"} THEN surv[k] ELSE "tomb"
ReadForKey ==
    LET k == ask.key
        l == ask.leaf
    IN  /\ k # 0
        /\ LET v == Max(ask.best, rows[l][k])
           IN  IF Follows(k, l)
               THEN ask' = [ask EXCEPT !.leaf = "B", !.best = v] /\ UNCHANGED <<surv, cand>>
               ELSE /\ ask' = NoQuestion
                    /\ cand' = cand \ {k}
                    /\ surv' = IF Stays(k, l, v) THEN surv ELSE [surv EXCEPT ![k] = Settled(k, v)]
        /\ UNCHANGED <<donor, late, noted, held, batch, copied, cur, page, upTo, refused, retired>>

\* The donor's row is given back where a tombstone was noted, and the donor retires.
Retire ==
    /\ ~retired
    /\ cur = "end" /\ batch = NoRows /\ upTo = End /\ cand = {}
    /\ surv' = [k \in Keys |-> IF k \in refused /\ Newest(k) = 3 THEN "new" ELSE surv[k]]
    /\ retired' = TRUE
    /\ UNCHANGED <<donor, late, walk>>

Stutter == UNCHANGED vars

Merge ==
    \/ NotePrepares \/ ReadLeaf \/ SendBatch \/ CompareEarly \/ CompareRest
    \/ \E k \in Keys, l \in {"A", "B"} : AskParent(k, l)
    \/ ReadForKey \/ Retire

Next ==
    \/ Divide
    \/ \E k \in Keys : MoveRow(k)
    \/ EndDivision
    \/ \E k \in Keys : Commit(k)
    \/ \E k \in Keys : LateRangeDelete(k)
    \/ NotePrepares
    \/ ReadLeaf
    \/ SendBatch
    \/ CompareEarly
    \/ CompareRest
    \/ \E k \in Keys, l \in {"A", "B"} : AskParent(k, l)
    \/ ReadForKey
    \/ Retire
    \/ Stutter

Spec == Init /\ [][Next]_vars /\ WF_vars(Merge)
====
