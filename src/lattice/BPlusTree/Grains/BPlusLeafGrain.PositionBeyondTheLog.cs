using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Issue #7037: a stored position beyond the end of the log. In v10.3.0 to v10.6.0 a leaf of a tree that was resized online
/// could take a position in the old tree's longer log for its own (#7034). The leaf would skip every record below it, and
/// the log would be trimmed up to it.
/// <para>
/// An opening compares the stored positions with the end of the log where it learns that anyway. If one lies at or beyond
/// the end, the leaf corrects its pin, its snapshot's claim and its row, in this order, and begins the opening again. A
/// correction that breaks off is made again by the next opening. Once the log has grown past the position, nothing tells
/// it from a true one.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>Ends an attempt to open the leaf, before it reads, so that the positions are corrected first.</summary>
    private sealed class PositionBeyondTheLogException(int partition, long position, long end)
        : Exception($"The stored position {position} lies beyond the end {end} of log partition {partition}.");

    /// <summary>
    /// The corrected claim of the leaf's snapshot, per partition, for a snapshot whose store runs on a silo of an earlier
    /// build and cannot lower it.
    /// </summary>
    private long[]? _claimCeilings;

    private void ThrowIfAPositionIsBeyondTheLog(List<(int Partition, long? ProbedHead, WalSplitCut Cut)> sweep, int partitionCount)
    {
        foreach (var (partition, probedHead, cut) in sweep)
        {
            if (probedHead is { } head)
                ThrowIfPositionIsBeyondTheLog(partition, partitionCount, cut with { Head = head });
        }
    }

    private void ThrowIfPositionIsBeyondTheLog(int partition, int partitionCount, WalSplitCut cut)
    {
        var position = HighestStoredPosition(partition, partitionCount);
        if (position >= 0 && position > EndOfLog(cut))
            throw new PositionBeyondTheLogException(partition, position, EndOfLog(cut));
    }

    private long HighestStoredPosition(int partition, int partitionCount) => Math.Max(
        BirthReadPosition(partition, partitionCount) ?? -1,
        Math.Max(GetPersistedCheckpointForPartition(partition), DurableSnapshotCoverageForPartition(partition)));

    /// <summary>The last offset the log has, also above an append that is still open (#6979).</summary>
    private static long EndOfLog(WalSplitCut cut) => Math.Max(cut.Head - 1, cut.HighestStored ?? -1);

    private async Task CorrectPositionsBeyondTheLogAsync(CancellationToken cancellationToken)
    {
        if (state.State.TreeId is not { } treeId)
            return;

        // The end is asked for again: the answer that led here can be older than the stored position.
        var partitionCount = Math.Max(1, (await GetOptionsAsync()).WalPartitions);
        var beyond = new List<(int Partition, long Position, long End)>();
        for (var partition = 0; partition < partitionCount; partition++)
        {
            var position = HighestStoredPosition(partition, partitionCount);
            if (position < 0)
                continue;

            var end = EndOfLog(await ReplaySliceReader.AwaitProviderReadAsync(
                ProbeReplayHeadAsync(treeId, partition, atActivation: true, cancellationToken), cancellationToken));
            if (position > end)
                beyond.Add((partition, position, end));
        }

        if (beyond.Count > 0)
        {
            await ReleasePinsBeyondTheLogAsync(treeId, partitionCount, [.. beyond.Select(static found => found.Partition)]);

            // Asked for only now, when no pin lets the log be trimmed any further.
            var ceilings = new long[partitionCount];
            Array.Fill(ceilings, long.MaxValue);
            foreach (var (partition, position, end) in beyond)
            {
                var oldest = await ReadTailAsync(treeId, partition, cancellationToken);
                ceilings[partition] = Math.Min(oldest - 1, end);
                ResolveLogger()?.LogWarning(
                    "Leaf {Leaf} of tree '{TreeId}' had stored that it has read partition {Partition} of its log up to offset {Position}, but the "
                    + "log ends at {End}. An online resize or a restore by an earlier version left such positions (issues #7034 and #7037). The "
                    + "leaf reads this partition again, from offset {Oldest}, the oldest record that is left. Records that were trimmed before are lost.",
                    context.GrainId, treeId, partition, position, end, Math.Min(oldest, end + 1));
            }

            await LowerSnapshotClaimsAsync(treeId, ceilings, cancellationToken);
            foreach (var (partition, _, end) in beyond)
            {
                SetPersistedCheckpointForPartition(partition, Math.Min(GetPersistedCheckpointForPartition(partition), ceilings[partition]));
                if (BirthReadPosition(partition, partitionCount) > end)
                    state.State.BirthReadPositions = [.. state.State.BirthReadPositions!.Select((born, p) => p == partition ? -1 : born)];
            }

            state.State.HeldNothingAtPosition = null;
            await PersistAsync();
        }

        // The next attempt starts as a new activation does.
        ForgetWhatTheRowsHeld();
        _coldRebuildPending = false;
        _coldRebuildEntryCheckpoints = null;
        _cacheAnchored = false;
    }

    /// <summary>
    /// Takes the pins of <paramref name="partitions"/> back and sets them again without a position, so that nothing more is
    /// trimmed until the leaf has read. A pin cannot be lowered in place.
    /// </summary>
    private async Task ReleasePinsBeyondTheLogAsync(string treeId, int partitionCount, IReadOnlyList<int> partitions)
    {
        if (ResolveCursorReporter() is not { } reporter || ResolveConsumerIdBase() is not { } idBase)
            return;

        var consumers = partitions.Select(partition => BuildConsumerId(idBase, partition, partitionCount)).ToList();
        foreach (var consumer in consumers)
            await reporter.UnregisterAsync(treeId, consumer, CancellationToken.None);

        // The reporter only logs a removal that fails. Here the old pin would win over the new one.
        var shards = WalMaterialiserPinRouting.ResolveShardCount(context.ActivationServices?.GetService<IOptionsMonitor<LatticeOptions>>());
        await Task.WhenAll(
            from key in WalMaterialiserPinRouting.EnumerateReadKeys(treeId, shards)
            from consumer in consumers
            select grainFactory.GetGrain<IWalMaterialiserPinGrain>(key).RemoveAsync(consumer));

        var pins = consumers.ConvertAll(static consumer => new MaterialiserPinReport(consumer, HybridLogicalClock.Zero, -1));
        if (!await reporter.SeedDurableMaterialiserBlockManyAsync(treeId, pins, CancellationToken.None))
        {
            throw new TimeoutException(
                $"Leaf {context.GrainId} of tree '{treeId}' could not store its pins again after it had found a position beyond the end of its log. The next call opens it again (issue #7037).");
        }
    }

    private async Task LowerSnapshotClaimsAsync(string treeId, long[] ceilings, CancellationToken cancellationToken)
    {
        for (var partition = 0; partition < _durableSnapshotOffsetsByPartition?.Length && partition < ceilings.Length; partition++)
            _durableSnapshotOffsetsByPartition[partition] = Math.Min(_durableSnapshotOffsetsByPartition[partition], ceilings[partition]);

        _claimCeilings = null;
        if (!context.GrainId.TryGetGuidKey(out var leafKey, out _))
            return;

        try
        {
            await grainFactory.GetGrain<ILeafSnapshotStorageGrain>(leafKey).LowerClaimsAsync(ceilings, cancellationToken);
        }
        catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
        {
            _claimCeilings = ceilings;
            ResolveLogger()?.LogWarning(
                "Leaf {Leaf} of tree '{TreeId}' could not correct its stored snapshot, because the snapshot is kept by a silo of an earlier version. "
                + "This opening is not affected. If that log grows past the wrong position before the leaf opens on updated silos only, the leaf skips records again (issue #7037).",
                context.GrainId, treeId);
        }
    }
}
