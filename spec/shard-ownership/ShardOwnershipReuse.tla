--------------------------- MODULE ShardOwnershipReuse ---------------------------
(***************************************************************************)
(* Ownership of a tree id across a purge and the deliberate reuse of the   *)
(* id (issue #3940), against routing activations that may hold any pair    *)
(* the registry ever published (issue #6903).                              *)
(*                                                                         *)
(* ShardOwnership purges a resized tree's retired copy, whose tombstone    *)
(* refuses a stale router for good (Gone). A reused id is different: it    *)
(* keeps its shards' grain ids, so the first write of the new tree lifts   *)
(* the tombstone of each shard it reaches, and a router still holding the  *)
(* purged tree's map, or the default map it resolved while the id had no   *)
(* row, then addresses live shards by a map the new registration does not  *)
(* use. This module checks that such a router is refused by every shard of *)
(* the re-created tree, so no write is acknowledged where the owner's map  *)
(* does not read it, and that a refused call seeds nothing.                *)
(*                                                                         *)
(* A registration that re-creates a purged id is marked (flag), a shard    *)
(* seeded under a marked row records its lineage (inc), and a router that  *)
(* resolved a marked row stamps its lineage on every routed call (Stamp).  *)
(* A routing pair is a registry row as a router cached it.                 *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANT MaxLineage   \* bound on registrations and lineage moves

Shards == {"s1", "s2"}
Keys == {"k1", "k2"}

\* A routing map sends each key to a shard. A different map stands for a
\* different shard count or a different split history.
Maps == [Keys -> Shards]
InitialMap == [k \in Keys |-> IF k = "k1" THEN "s1" ELSE "s2"]
DefaultMap == [k \in Keys |-> "s1"]

Lineages == 1..MaxLineage
Pairs == [lin : 0..MaxLineage, map : Maps, flag : BOOLEAN]

\* The id with no registry row. A router that resolves it then holds the
\* default map and stamps nothing, so this is also the pair it caches.
NoRow == [lin |-> 0, map |-> DefaultMap, flag |-> FALSE]

VARIABLES
    reg,          \* the registry row: NoRow, or the registration's lineage, map and re-creation mark
    nextLin,      \* the lineage the next registration or lineage move takes
    purgedRecord, \* the id's deletion record holds a completed purge
    seeded,       \* seeded[s]: shard s has a root under the current registration
    inc,          \* inc[s]: the incarnation shard s recorded at its seed (0: none)
    data,         \* data[s][k]: shard s holds an acknowledged write of key k
    acked,        \* ghost: acked[k]: a write of k was acknowledged since the last purge
    published     \* every routing pair a router may hold

vars == <<reg, nextLin, purgedRecord, seeded, inc, data, acked, published>>

-----------------------------------------------------------------------------
(* Derived state                                                           *)

Live == reg.lin # 0

\* The incarnation a row routes its own shards under: its lineage when it
\* re-created a purged id, otherwise none.
Incarnation(r) == IF r.lin # 0 /\ r.flag THEN r.lin ELSE 0

\* The stamp a router holding pair p sends: its incarnation, or none.
Stamp(p) == Incarnation(p)

\* Whether shard s refuses a routed call from a router holding pair p. A
\* shard with no root refuses before seeding when the row asks for a stamp
\* the call does not carry. A seeded shard that recorded an incarnation
\* refuses a call stamped otherwise, unless the registry now names the
\* call's stamp (the shard adopts it) or no longer asks for one (the shard
\* stops checking).
Refused(p, s) ==
    IF ~seeded[s]
    THEN Incarnation(reg) # 0 /\ Stamp(p) # Incarnation(reg)
    ELSE /\ inc[s] # 0
         /\ Stamp(p) # inc[s]
         /\ Incarnation(reg) # 0
         /\ Stamp(p) # Incarnation(reg)

\* The incarnation shard s holds after admitting a call from a router holding
\* pair p: a seed records the row's; a call stamped with the recorded one, or
\* a shard that recorded none, changes nothing; otherwise the shard re-read
\* the registry and either adopted the row's incarnation or, for a row asking
\* for none, cleared its own.
Admitted(p, s) ==
    IF ~seeded[s] THEN Incarnation(reg)
    ELSE IF inc[s] = 0 \/ Stamp(p) = inc[s] THEN inc[s]
    ELSE Incarnation(reg)

-----------------------------------------------------------------------------
Init ==
    /\ reg = [lin |-> 1, map |-> InitialMap, flag |-> FALSE]
    /\ nextLin = 2
    /\ purgedRecord = FALSE
    /\ seeded = [s \in Shards |-> FALSE]
    /\ inc = [s \in Shards |-> 0]
    /\ data = [s \in Shards |-> [k \in Keys |-> FALSE]]
    /\ acked = [k \in Keys |-> FALSE]
    /\ published = {reg}

\* A routed write of k through pair p, admitted by the shard p's map names.
Write(p, k) ==
    LET s == p.map[k] IN
    /\ Live
    /\ ~Refused(p, s)
    /\ seeded' = [seeded EXCEPT ![s] = TRUE]
    /\ inc' = [inc EXCEPT ![s] = Admitted(p, s)]
    /\ data' = [data EXCEPT ![s][k] = TRUE]
    /\ acked' = [acked EXCEPT ![k] = TRUE]
    /\ UNCHANGED <<reg, nextLin, purgedRecord, published>>

\* A routed call through pair p refused by the shard p's map names for k:
\* nothing is seeded or written, and the router refreshes its pair.
Refuse(p, k) ==
    LET s == p.map[k] IN
    /\ Live
    /\ Refused(p, s)
    /\ UNCHANGED vars

\* A registration of the unregistered id with map m: an explicit create,
\* or a write's seed registering the default map. It is marked when the
\* id's deletion record holds a completed purge.
Create(m) ==
    /\ ~Live
    /\ nextLin <= MaxLineage
    /\ reg' = [lin |-> nextLin, map |-> m, flag |-> purgedRecord]
    /\ nextLin' = nextLin + 1
    /\ published' = published \cup {reg'}
    /\ UNCHANGED <<purgedRecord, seeded, inc, data, acked>>

\* The purge, as one step: every shard keeps only its tombstone, the row is
\* removed and the deletion record holds the completed purge. Routers keep
\* every pair they held, and one that resolves now caches the no-row pair.
Purge ==
    /\ Live
    /\ reg' = NoRow
    /\ purgedRecord' = TRUE
    /\ seeded' = [s \in Shards |-> FALSE]
    /\ inc' = [s \in Shards |-> 0]
    /\ data' = [s \in Shards |-> [k \in Keys |-> FALSE]]
    /\ acked' = [k \in Keys |-> FALSE]
    /\ published' = published \cup {NoRow}
    /\ UNCHANGED nextLin

\* The row's lineage moves without a purge - an alias set on the tree and
\* removed again - keeping its map and its mark.
LineageMove ==
    /\ Live
    /\ nextLin <= MaxLineage
    /\ reg' = [reg EXCEPT !.lin = nextLin]
    /\ nextLin' = nextLin + 1
    /\ published' = published \cup {reg'}
    /\ UNCHANGED <<purgedRecord, seeded, inc, data, acked>>

\* Quiescence once the bounds are spent.
Stutter == UNCHANGED vars

Next ==
    \/ \E p \in published, k \in Keys : Write(p, k)
    \/ \E p \in published, k \in Keys : Refuse(p, k)
    \/ \E m \in Maps : Create(m)
    \/ Purge
    \/ LineageMove
    \/ Stutter

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Properties                                                              *)

TypeOK ==
    /\ reg \in {NoRow} \cup [lin : Lineages, map : Maps, flag : BOOLEAN]
    /\ nextLin \in 1..(MaxLineage + 1)
    /\ purgedRecord \in BOOLEAN
    /\ seeded \in [Shards -> BOOLEAN]
    /\ inc \in [Shards -> 0..MaxLineage]
    /\ data \in [Shards -> [Keys -> BOOLEAN]]
    /\ acked \in [Keys -> BOOLEAN]
    /\ published \subseteq Pairs

\* Every routing pair any router may hold, fresh or stale, either is refused
\* for a key or reaches that key's owner under the current registration.
UniqueOwner ==
    Live => \A p \in published, k \in Keys :
        ~Refused(p, p.map[k]) => p.map[k] = reg.map[k]

\* The owner holds every write acknowledged since the last purge.
NoKeyLost ==
    Live => \A k \in Keys : acked[k] => data[reg.map[k]][k]

\* No shard outside the current map holds a root: a refused call seeds
\* nothing.
SeededInMap ==
    \A s \in Shards : seeded[s] => Live /\ \E k \in Keys : reg.map[k] = s

=============================================================================
