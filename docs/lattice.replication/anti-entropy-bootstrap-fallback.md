---
agent_spec: "docs/agents/procedures/replication-reseed.yaml"
---

# Anti-entropy bootstrap-snapshot fallback (GC'd divergence)

[Targeted leaf re-replay](anti-entropy-leaf-rereplay.md) repairs a localised divergence by re-shipping the relevant write-ahead-log entries. But re-replay cannot always reach the divergence the Merkle walk localised; these cases defeat it:

- **Trimmed WAL.** The local WAL has been garbage-collected past the divergence point, so those entries are gone from the log - re-replay emits `leaf_rereplay.skipped{reason=wal_trimmed}` and stops.
- **Below-cursor blind spot.** A later write already advanced the peer's high-water-mark past an older gap of never-shipped entries, so re-replay's `Timestamp > peerCursor` selection filters them all out and selects nothing - re-replay emits `leaf_rereplay.skipped{reason=range_empty}` and stops.

The **bootstrap-snapshot fallback** is the next line of defence for **both** cases: a strictly opt-in pass that re-derives the committed projection of *only* the divergent leaf range from the live tree (which is immune to both WAL trimming and the cursor filter) and re-ships those committed entries to the diverged peer.

The repair travels the **same** replication transport and causal-stable apply path as ordinary replication. Re-shipped entries carry their committed-projection clock verbatim, so re-sending is idempotent: the receiver suppresses a recently applied `(originClusterId, hlc, key, op)` identity and otherwise re-applies the entry to the same state under per-key last-writer-wins (a CRDT-mode tree folds the committed state through its state-based merge, which is equally idempotent).

## How the scope stays proportional to the drift

The snapshot is bounded to the `[StartKey, EndKey)` covering ranges the [Merkle walk](anti-entropy-merkle-walk.md) localised - not the whole tree. A new range-scoped export overload is the seam:

- `ISnapshotProvider.ExportAsync(treeName, ranges, asOfHlc, ct)` yields only entries whose key falls inside at least one range, using the same ordinal half-open `[StartKey, EndKey)` membership (`LeafReReplayRange.Contains`) the re-replay selection uses, so the two stages localise on byte-identical boundaries.

The fallback ships **committed rows only**: prepared (not-yet-decided) saga rows and live rows with no value are skipped. A live row becomes a `Set`; a retained committed tombstone becomes a `Delete` with a null value and its original delete clock. Both carry the local cluster id and are capped per pass, always shipping at least one eligible entry. This lets the fallback repair a lost delete even when its WAL record is trimmed or below the peer's cursor. The `Set` carries the exported row's `ExpiresAtTicks` verbatim, and the default provider's committed-projection rows carry the source entry's absolute expiry (as for [whole-tree bootstrap](snapshot-bootstrap.md#semantics)), so on a last-writer-wins tree a key that has a TTL on the source keeps it when it is re-shipped. On a typed CRDT tree the receiver folds the row's full state through a state-based merge that does not apply the carried expiry, so the key is written there as a durable entry.

## Scope and limitations

- **Client-side scoping in the default provider.** The default `ISnapshotProvider` implements the range overload by exporting the whole tree and filtering the stream client-side - it does **not** push the range bound into storage. A storage-aware provider can override the overload to avoid streaming out-of-range entries it then discards; the metadata it returns must match the whole-tree export at the same as-of HLC so receivers pin the same resume cut.
- **Cross-cluster push needs a real transport.** The re-ship goes through `IReplicationTransport`; the default no-op transport delivers nothing and returns an unaccepted ack, so every repair pass reports zero entries shipped and counts toward the remediation circuit breaker. Wire the gRPC binding (or a custom transport) for genuine cross-cluster repair, exactly as for leaf re-replay.
- **Committed projection only.** Prepared-saga rows are not re-shipped; per-entry origin is stamped as the local cluster id on the wire, matching the existing whole-tree bootstrap convention. For CRDT-mode trees the re-shipped value is the committed state at snapshot time applied through the receiver's per-tree merge mode, consistent with whole-tree bootstrap semantics.
- **Bounded per pass.** A divergence larger than the entry/byte caps makes partial progress per cadence.
- **Retained tombstones only.** A delete whose tombstone has already been reaped after its retention/grace period is absent from the snapshot and cannot be repaired by this fallback.

## Enabling it

The fallback ships **dark** and is gated: the walk must have localised at least one leaf, the [remediation guards](anti-entropy-remediation-guards.md) must admit the repair pass (the `AutoRemediateOnDigestMismatch` master gate, then the per-`(tree, peer)` circuit breaker and traffic budget), targeted leaf re-replay must be enabled and must report either a trimmed WAL (`reason=wal_trimmed`), an empty selection over a genuinely divergent range (`reason=range_empty`, the below-cursor blind spot), or a selection whose every entry the peer already accepted under its current digest (`reason=already_delivered`), and `BootstrapFallbackEnabled` must be `true`. An un-opted host sees no new behaviour; when either signal fires while the flag is off, a single `bootstrap_fallback.skipped{reason=disabled}` is emitted so operators can see the fallback was available but not taken.

```csharp verify
siloBuilder.AddLatticeReplication(o =>
{
    o.ClusterId = "cluster-a";
    o.ReplicatedTrees = new Dictionary<string, LatticeMergeMode>
    {
        ["orders"] = LatticeMergeMode.LwwRegister,
    };

    // Detection + localisation + WAL re-replay (all off by default).
    o.DigestProbeEnabled = true;
    o.MerkleWalkEnabled = true;
    o.LeafReReplayEnabled = true;

    // Master gate for all automatic repair (off by default).
    o.AutoRemediateOnDigestMismatch = true;

    // GC'd- or below-cursor-divergence fallback (off by default). Runs after a
    // trimmed WAL or an empty below-cursor re-replay selection.
    o.BootstrapFallbackEnabled = true;
    o.BootstrapFallbackMaxEntries = 4096;
    o.BootstrapFallbackMaxBytes = 1024 * 1024;
});
```

| Option | Default | Notes |
|---|---|---|
| `BootstrapFallbackEnabled` | `false` | Stage switch for the snapshot repair pass, checked after the remediation guards admit the pass. When `false`, a trimmed-WAL or below-cursor divergence is counted (`bootstrap_fallback.skipped{reason=disabled}`) but never repaired. |
| `BootstrapFallbackMaxEntries` | `4096` | Soft cap on committed entries re-shipped per pass; always ships at least one. Validated `>= 1`. |
| `BootstrapFallbackMaxBytes` | `1048576` | Soft cap on the estimated re-shipped payload bytes per pass; always ships at least one. Validated `>= 1`. |

## Observability

Counters on the `orleans.lattice.replication` meter:

| Metric | Tags | Emitted |
|---|---|---|
| `orleans.lattice.replication.bootstrap_fallback.triggered` | `tree`, `peer`, `tenant` | Once when a fallback pass begins (after the ranges-non-empty check). |
| `orleans.lattice.replication.bootstrap_fallback.entries` | `tree`, `peer`, `tenant` | By the number of committed entries re-shipped to the peer in a pass. |
| `orleans.lattice.replication.bootstrap_fallback.skipped` | `tree`, `peer`, `reason`, `tenant` | Once per pass that skipped without re-shipping. |

Skip reasons: `disabled` (the feature is off but a trimmed-WAL or below-cursor divergence was available), `range_empty` (the fallback was handed no localised ranges - a defensive guard the probe pipeline does not reach, because it runs repair only after the walk localised at least one range), `empty` (the scoped export yielded no committed entries in range), and `already_delivered` (every exported row was already accepted by the peer under its current leaf digest, so the pass ships nothing, spends no traffic budget, and is not counted as a circuit-breaker failure; [#5714](https://github.com/NSTA1/Orleans.Lattice/issues/5714)). Do not confuse `bootstrap_fallback.skipped{reason=range_empty}` with `leaf_rereplay.skipped{reason=range_empty}`, the signal that routes a pass to the fallback: an empty WAL selection inside a non-empty localised range.

The metric-name constants and the skip-reason mapping are exposed for dashboards built from the public surface:

```csharp verify
_ = LatticeReplicationMetrics.BootstrapFallbackTriggeredName;
_ = LatticeReplicationMetrics.BootstrapFallbackEntriesName;
_ = LatticeReplicationMetrics.BootstrapFallbackSkippedName;

string tag = LatticeReplicationMetrics.BootstrapFallbackSkipReasonTag(BootstrapFallbackSkipReason.Disabled);
System.Diagnostics.Debug.Assert(tag == LatticeReplicationMetrics.BootstrapFallbackSkipDisabled);
```
