using Orleans.Lattice;

namespace Orleans.Lattice.Replication.Grains;

/// <summary>
/// The scoped bootstrap-snapshot fallback engine. When a targeted leaf re-replay
/// could not reach the divergence - the local write-ahead-log has been
/// garbage-collected past the divergence point, or no retained entry above the
/// peer's cursor fell in the localised ranges (the below-cursor blind spot) - this
/// engine re-derives the committed projection of just the
/// divergent leaf ranges from the live tree (via the range-scoped
/// <see cref="ISnapshotProvider"/> export, which is immune to WAL trimming) and
/// re-ships those committed entries to the diverged peer through the supplied
/// sink so the repair travels the ordinary causal-stable apply pipeline.
/// <para>
/// Re-shipped entries carry their committed-projection clock verbatim and are
/// deduplicated at the receiver on <c>(originClusterId, hlc, key, op)</c>, so
/// re-sending is idempotent. The pass re-ships committed rows only: prepared
/// (not-yet-decided) saga rows are skipped. A committed tombstone row the scoped
/// export still carries ships as a <see cref="MutationKind.Delete"/> stamped with
/// the tombstone's own clock, as the whole-tree bootstrap drain applies it, so a
/// delete the peer lost behind a trimmed WAL or below its cursor is repaired
/// rather than left as a permanently resurrected value.
/// </para>
/// </summary>
internal static class BootstrapFallbackPlanner
{
    /// <summary>
    /// Exports the scoped snapshot of <paramref name="ranges"/> from the local
    /// <paramref name="snapshotProvider"/>, converts the committed-projection
    /// rows to <see cref="WalRecord"/> sets (and committed tombstone rows to deletes), and re-ships them to
    /// <paramref name="peer"/> bounded by the configured caps. Emits the
    /// <see cref="LatticeReplicationMetrics.BootstrapFallbackTriggered"/>,
    /// <see cref="LatticeReplicationMetrics.BootstrapFallbackEntries"/>, and
    /// <see cref="LatticeReplicationMetrics.BootstrapFallbackSkipped"/> counters.
    /// </summary>
    /// <param name="treeName">The logical replicated-tree name.</param>
    /// <param name="peer">The diverged peer cluster id.</param>
    /// <param name="originClusterId">The local (sending) cluster id stamped on the re-shipped entries.</param>
    /// <param name="ranges">The localised divergent leaf covering ranges to scope the snapshot to.</param>
    /// <param name="snapshotProvider">The local snapshot provider the scoped export reads from.</param>
    /// <param name="sink">The re-ship sink.</param>
    /// <param name="maxEntries">Soft cap on committed entries re-shipped per pass; always ships at least one.</param>
    /// <param name="maxBytes">Soft cap on the estimated re-shipped payload bytes per pass; always ships at least one.</param>
    /// <param name="cancellationToken">A token to observe for cancellation.</param>
    /// <param name="alreadyDelivered">
    /// Optional filter naming the rows the peer already accepted while its digest
    /// for the row's range is unchanged (issue #5714). A matching row is not
    /// re-shipped and does not count against the caps.
    /// </param>
    /// <returns>The outcome of the pass.</returns>
    public static async Task<BootstrapFallbackOutcome> PlanAsync(
        string treeName,
        string peer,
        string originClusterId,
        IReadOnlyList<LeafReReplayRange> ranges,
        ISnapshotProvider snapshotProvider,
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
        ArgumentNullException.ThrowIfNull(snapshotProvider);
        ArgumentNullException.ThrowIfNull(sink);

        if (ranges.Count == 0)
        {
            RecordSkipped(treeName, peer, BootstrapFallbackSkipReason.RangeEmpty);
            return new BootstrapFallbackOutcome { SkipReason = BootstrapFallbackSkipReason.RangeEmpty };
        }

        RecordTriggered(treeName, peer);

        var stream = await snapshotProvider
            .ExportAsync(treeName, ranges, HybridLogicalClock.Zero, cancellationToken)
            .ConfigureAwait(false);

        var chosen = new List<WalRecord>();
        long bytes = 0;
        var skippedDelivered = 0;
        await foreach (var entry in stream.Entries.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            // Committed rows only: skip prepared (not-yet-decided) saga rows and
            // live rows with no value to ship. A committed tombstone ships as a
            // Delete: the committed projection carries live keys only, so
            // skipping it would leave a peer that missed the delete holding the
            // old value for ever.
            if (entry.IsPrepared || (!entry.IsTombstone && entry.Value is null))
            {
                continue;
            }

            var record = entry.IsTombstone
                ? new WalRecord
                {
                    TreeId = treeName,
                    Op = MutationKind.Delete,
                    Key = entry.Key,
                    Value = null,
                    Timestamp = entry.Timestamp,
                    IsTombstone = true,
                    OriginClusterId = originClusterId,
                }
                : new WalRecord
                {
                    TreeId = treeName,
                    Op = MutationKind.Set,
                    Key = entry.Key,
                    Value = entry.Value,
                    Timestamp = entry.Timestamp,
                    OriginClusterId = originClusterId,
                    ExpiresAtTicks = entry.ExpiresAtTicks,
                };

            if (alreadyDelivered is not null && alreadyDelivered(record))
            {
                skippedDelivered++;
                continue;
            }

            var est = EstimateBytes(record);

            // Always ship the first entry (list empty); thereafter stop once the
            // next entry would breach either soft cap. The remaining divergence
            // is repaired on the next cadence.
            if (chosen.Count > 0 && (chosen.Count + 1 > maxEntries || bytes + est > maxBytes))
            {
                break;
            }

            chosen.Add(record);
            bytes += est;
        }

        if (chosen.Count == 0)
        {
            var reason = skippedDelivered > 0
                ? BootstrapFallbackSkipReason.AlreadyDelivered
                : BootstrapFallbackSkipReason.Empty;
            RecordSkipped(treeName, peer, reason);
            return new BootstrapFallbackOutcome
            {
                RangesProcessed = ranges.Count,
                SkipReason = reason,
            };
        }

        var shipped = await sink.ReplayAsync(peer, treeName, chosen, cancellationToken).ConfigureAwait(false);
        if (shipped > 0)
        {
            RecordEntries(treeName, peer, shipped);
        }

        return new BootstrapFallbackOutcome
        {
            Attempted = true,
            RangesProcessed = ranges.Count,
            EntriesShipped = shipped,
            SkipReason = BootstrapFallbackSkipReason.None,
        };
    }

    // The byte cap is applied to a cheap estimate of each entry's payload size
    // (value + key plus a fixed framing allowance), not the exact encoded wire
    // bytes, because selection runs on materialised records before any encode.
    // The estimate is a deliberate over-approximation so the cap never
    // under-counts and over-ships.
    private static long EstimateBytes(in WalRecord r)
        => (r.Value?.Length ?? 0) + (r.Key?.Length ?? 0) + 64;

    private static void RecordTriggered(string tree, string peer) =>
        LatticeReplicationMetrics.BootstrapFallbackTriggered.Add(
            1,
            new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagTree, tree),
            new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagPeer, peer),
            LatticeTenantLabel.ForTree(tree));

    private static void RecordEntries(string tree, string peer, int count) =>
        LatticeReplicationMetrics.BootstrapFallbackEntries.Add(
            count,
            new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagTree, tree),
            new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagPeer, peer),
            LatticeTenantLabel.ForTree(tree));

    private static void RecordSkipped(string tree, string peer, BootstrapFallbackSkipReason reason) =>
        LatticeReplicationMetrics.BootstrapFallbackSkipped.Add(
            1,
            new System.Diagnostics.TagList
            {
                new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagTree, tree),
                new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagPeer, peer),
                new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagReason, LatticeReplicationMetrics.BootstrapFallbackSkipReasonTag(reason)),
                LatticeTenantLabel.ForTree(tree),
            });
}
