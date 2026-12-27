using System.Runtime.InteropServices;
using Orleans.Lattice;

namespace Orleans.Lattice.Replication.Grains;

/// <summary>
/// The targeted leaf re-replay repair engine. Given the cluster-stable covering
/// ranges of the leaves a read-only Merkle walk localised as diverging, plus
/// the diverged peer's high-water-mark cursor, it selects the retained
/// write-ahead-log entries that fall inside those ranges and sit strictly above
/// the cursor, then re-ships them through the supplied sink so the repair
/// travels the ordinary causal-stable apply pipeline. Atomic-batch boundaries
/// are respected: if any member of an atomic batch is selected, every retained
/// sibling of that batch ships with it, and the entry/byte caps are applied as
/// whole units so a batch is never split.
/// <para>
/// Re-shipped entries carry their source clock verbatim and are deduplicated at
/// the receiver on <c>(originClusterId, hlc, key, op)</c>, so re-sending is
/// idempotent.
/// </para>
/// </summary>
internal static class LeafReReplayer
{
    /// <summary>
    /// Selects and re-ships the retained WAL entries covering the localised leaf
    /// ranges to <paramref name="peer"/>, bounded by the peer's cursor and the
    /// configured caps. Emits the
    /// <see cref="LatticeReplicationMetrics.LeafReReplayEntries"/> /
    /// <see cref="LatticeReplicationMetrics.LeafReReplaySkipped"/> counters.
    /// </summary>
    /// <param name="treeName">The logical replicated-tree name.</param>
    /// <param name="peer">The diverged peer cluster id.</param>
    /// <param name="originClusterId">The local (sending) cluster id whose entries are eligible.</param>
    /// <param name="ranges">The localised leaf covering ranges.</param>
    /// <param name="peerCursor">The peer's high-water-mark for this origin; only entries strictly above it are re-shipped.</param>
    /// <param name="walSource">The read-only WAL source.</param>
    /// <param name="sink">The re-ship sink.</param>
    /// <param name="maxEntries">Soft cap on entries re-shipped per pass; never splits an atomic batch.</param>
    /// <param name="maxBytes">Soft cap on the estimated re-shipped payload bytes per pass; never splits an atomic batch.</param>
    /// <param name="cancellationToken">A token to observe for cancellation.</param>
    /// <param name="alreadyDelivered">
    /// Optional filter naming the entries the peer already accepted while its
    /// digest for the entry's range is unchanged (issue #5714). A single entry, or
    /// an atomic batch whose every selected member matches, is not re-shipped and
    /// does not count against the caps.
    /// </param>
    /// <returns>The outcome of the pass.</returns>
    public static async Task<LeafReReplayOutcome> ReplayAsync(
        string treeName,
        string peer,
        string originClusterId,
        IReadOnlyList<LeafReReplayRange> ranges,
        HybridLogicalClock peerCursor,
        IWalReReplaySource walSource,
        ILeafReReplaySink sink,
        int maxEntries,
        long maxBytes,
        CancellationToken cancellationToken,
        Func<WalRecord, bool>? alreadyDelivered = null)
    {
        ArgumentNullException.ThrowIfNull(treeName);
        ArgumentNullException.ThrowIfNull(peer);
        ArgumentNullException.ThrowIfNull(originClusterId);
        ArgumentNullException.ThrowIfNull(ranges);
        ArgumentNullException.ThrowIfNull(walSource);
        ArgumentNullException.ThrowIfNull(sink);

        if (ranges.Count == 0)
        {
            RecordSkipped(treeName, peer, LeafReReplaySkipReason.RangeEmpty);
            return new LeafReReplayOutcome { SkipReason = LeafReReplaySkipReason.RangeEmpty };
        }

        var read = await walSource.ReadAsync(cancellationToken).ConfigureAwait(false);

        if (read.WasTrimmed && read.OldestRetainedHlc > peerCursor)
        {
            // The local WAL has been garbage-collected past the divergence
            // point: the missing entries are gone, so the re-replay cannot
            // proceed. Record the skip and return without attempting repair;
            // the digest probe escalates this outcome to the scoped
            // bootstrap-snapshot fallback (issue #517) when it is enabled.
            RecordSkipped(treeName, peer, LeafReReplaySkipReason.WalTrimmed);
            return new LeafReReplayOutcome { SkipReason = LeafReReplaySkipReason.WalTrimmed };
        }

        var entries = read.Entries;
        if (entries is null || entries.Count == 0)
        {
            RecordSkipped(treeName, peer, LeafReReplaySkipReason.RangeEmpty);
            return new LeafReReplayOutcome
            {
                RangesProcessed = ranges.Count,
                SkipReason = LeafReReplaySkipReason.RangeEmpty,
            };
        }

        // 1. Base candidates: same origin, strictly above the peer's cursor, and
        //    the key falls inside at least one localised leaf range.
        var selected = new bool[entries.Count];
        HashSet<Guid>? batchTxIds = null;
        var anyBase = false;
        for (var i = 0; i < entries.Count; i++)
        {
            var e = entries[i];
            // A row that a batch's commit has left is never sent (issue #7031).
            if (e.IsRowLeftByCommit || !string.Equals(e.OriginClusterId, originClusterId, StringComparison.Ordinal))
            {
                continue;
            }
            if (!(e.Timestamp > peerCursor))
            {
                continue;
            }
            if (!LeafReReplayRanges.AnyContains(ranges, e.Key))
            {
                continue;
            }
            selected[i] = true;
            anyBase = true;
            if (e.AtomicBatchSize > 0 && e.TransactionId != Guid.Empty)
            {
                batchTxIds ??= [];
                batchTxIds.Add(e.TransactionId);
            }
        }

        if (!anyBase)
        {
            RecordSkipped(treeName, peer, LeafReReplaySkipReason.RangeEmpty);
            return new LeafReReplayOutcome
            {
                RangesProcessed = ranges.Count,
                SkipReason = LeafReReplaySkipReason.RangeEmpty,
            };
        }

        // 2. Pull in every retained sibling row of a partially-selected atomic
        //    batch (same origin, same transaction id) so the batch ships whole
        //    and is never split across the cap boundary.
        if (batchTxIds is { Count: > 0 })
        {
            for (var i = 0; i < entries.Count; i++)
            {
                if (selected[i])
                {
                    continue;
                }
                var e = entries[i];
                if (e.TransactionId != Guid.Empty
                    && batchTxIds.Contains(e.TransactionId)
                    && string.Equals(e.OriginClusterId, originClusterId, StringComparison.Ordinal))
                {
                    selected[i] = true;
                }
            }
        }

        // 3. Collect the selected entries in (Timestamp, AtomicBatchIndex) order.
        var chosen = new List<WalRecord>();
        for (var i = 0; i < entries.Count; i++)
        {
            if (selected[i])
            {
                chosen.Add(entries[i]);
            }
        }
        chosen.Sort(static (a, b) =>
        {
            var c = a.Timestamp.CompareTo(b.Timestamp);
            return c != 0 ? c : a.AtomicBatchIndex.CompareTo(b.AtomicBatchIndex);
        });

        // 3b. Drop the units the peer already accepted under its current digest.
        //     A diverted row (for example a strict-ingest dead letter) is acked
        //     as accepted but never applied, so re-shipping it cannot converge
        //     the range; skipping it ends the per-round re-ship loop (#5714).
        if (alreadyDelivered is not null && RemoveDelivered(chosen, alreadyDelivered) && chosen.Count == 0)
        {
            RecordSkipped(treeName, peer, LeafReReplaySkipReason.AlreadyDelivered);
            return new LeafReReplayOutcome
            {
                RangesProcessed = ranges.Count,
                SkipReason = LeafReReplaySkipReason.AlreadyDelivered,
            };
        }

        // 4. Apply the soft caps as whole units (single entries or complete
        //    atomic batches). Always ship at least one unit; never split a batch.
        var capped = ApplyCaps(chosen, maxEntries, maxBytes);
        if (capped.Count == 0)
        {
            RecordSkipped(treeName, peer, LeafReReplaySkipReason.RangeEmpty);
            return new LeafReReplayOutcome
            {
                RangesProcessed = ranges.Count,
                SkipReason = LeafReReplaySkipReason.RangeEmpty,
            };
        }

        var shipped = await sink.ReplayAsync(peer, treeName, capped, cancellationToken).ConfigureAwait(false);
        if (shipped > 0)
        {
            RecordEntries(treeName, peer, shipped);
        }

        return new LeafReReplayOutcome
        {
            Attempted = true,
            RangesProcessed = ranges.Count,
            EntriesReReplayed = shipped,
            SkipReason = LeafReReplaySkipReason.None,
        };
    }

    private static bool RemoveDelivered(List<WalRecord> chosen, Func<WalRecord, bool> alreadyDelivered)
    {
        // An atomic batch is skipped only when every member is delivered, so a
        // batch is never split by the filter.
        HashSet<Guid>? undeliveredTx = null;
        foreach (var e in chosen)
        {
            if (e.AtomicBatchSize > 0 && e.TransactionId != Guid.Empty && !alreadyDelivered(e))
            {
                undeliveredTx ??= [];
                undeliveredTx.Add(e.TransactionId);
            }
        }

        var removed = chosen.RemoveAll(e => e.AtomicBatchSize > 0 && e.TransactionId != Guid.Empty
            ? undeliveredTx is null || !undeliveredTx.Contains(e.TransactionId)
            : alreadyDelivered(e));
        return removed > 0;
    }

    private static List<WalRecord> ApplyCaps(List<WalRecord> chosen, int maxEntries, long maxBytes)
    {
        // Group atomic-batch members by transaction id so a batch is emitted as
        // a single unit at the position of its earliest entry.
        Dictionary<Guid, List<WalRecord>>? batches = null;
        foreach (var e in chosen)
        {
            if (e.AtomicBatchSize > 0 && e.TransactionId != Guid.Empty)
            {
                batches ??= [];
                // One hash per member instead of two: the miss branch assigns
                // unconditionally, so the probe-then-store pair folds onto a
                // single slot reference. Legal here because ApplyCaps is a
                // synchronous static - ref locals are illegal in async methods
                // - and safe because the loop never mutates `batches` while the
                // ref is live. The member list is sized from the batch's own
                // declared width, which is its exact final size, so it never
                // walks the 4/8/16 doubling chain.
                ref var slot = ref CollectionsMarshal.GetValueRefOrAddDefault(
                    batches, e.TransactionId, out var existed);
                if (!existed)
                {
                    slot = new List<WalRecord>(e.AtomicBatchSize);
                }
                slot!.Add(e);
            }
        }

        var result = new List<WalRecord>(chosen.Count);
        // Sized from the number of distinct transactions, which is an exact
        // upper bound on the set's final population.
        HashSet<Guid>? emittedTx = batches is null ? null : new HashSet<Guid>(batches.Count);
        long bytes = 0;
        foreach (var e in chosen)
        {
            var isAtomic = e.AtomicBatchSize > 0 && e.TransactionId != Guid.Empty;
            int unitCount;
            long unitBytes;
            List<WalRecord>? batch = null;
            if (isAtomic)
            {
                if (!emittedTx!.Add(e.TransactionId))
                {
                    continue; // This batch was already emitted at its first member.
                }
                batch = batches![e.TransactionId];
                unitCount = batch.Count;
                unitBytes = 0;
                foreach (var u in batch)
                {
                    unitBytes += EstimateBytes(u);
                }
            }
            else
            {
                unitCount = 1;
                unitBytes = EstimateBytes(e);
            }

            // Always ship the first unit (result empty); thereafter stop adding
            // once a unit would breach either soft cap. Ships a timestamp-ordered
            // prefix - the remaining divergence is repaired on the next cadence
            // as the peer's cursor advances.
            if (result.Count > 0 && (result.Count + unitCount > maxEntries || bytes + unitBytes > maxBytes))
            {
                break;
            }

            if (batch is not null)
            {
                result.AddRange(batch);
            }
            else
            {
                result.Add(e);
            }
            bytes += unitBytes;
        }

        return result;
    }

    // The byte cap is applied to a cheap estimate of each entry's payload size
    // (value + delta + key plus a fixed framing allowance), not the exact
    // encoded wire bytes, because selection runs on materialised records before
    // any encode. The estimate is a deliberate over-approximation so the cap
    // never under-counts and over-ships.
    private static long EstimateBytes(in WalRecord r)
        => (r.Value?.Length ?? 0) + (r.Delta?.Length ?? 0) + (r.Key?.Length ?? 0) + 64;

    private static void RecordEntries(string tree, string peer, int count) =>
        LatticeReplicationMetrics.LeafReReplayEntries.Add(
            count,
            new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagTree, tree),
            new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagPeer, peer),
            LatticeTenantLabel.ForTree(tree));

    private static void RecordSkipped(string tree, string peer, LeafReReplaySkipReason reason) =>
        LatticeReplicationMetrics.LeafReReplaySkipped.Add(
            1,
            new System.Diagnostics.TagList
            {
                new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagTree, tree),
                new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagPeer, peer),
                new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagReason, LatticeReplicationMetrics.LeafReReplaySkipReasonTag(reason)),
                LatticeTenantLabel.ForTree(tree),
            });
}
