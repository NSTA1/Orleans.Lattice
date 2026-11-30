using System.Runtime.CompilerServices;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Default <see cref="ICommitLogReader"/> registered by
/// <see cref="Orleans.Lattice.LatticeServiceCollectionExtensions.AddLattice"/>.
/// Wraps <see cref="IWalShardGrain.ReadAsync"/> with paginated
/// streaming and translates each <see cref="WalRecord"/> back to the
/// public <see cref="LatticeMutation"/> shape via
/// <see cref="WalRecordConverter"/>.
/// <para>
/// <b>Dormancy.</b> the dormant seam registers this adapter but no foreground
/// site invokes <see cref="ReadAsync"/>. the future replay coordinator's per-shard replay
/// coordinator drives it when a leaf grain activates with a stale
/// projection-checkpoint offset.
/// </para>
/// </summary>
internal sealed class WalCommitLogReader(IGrainFactory grainFactory) : ICommitLogReader, ICommitLogPageReader
{
    /// <summary>Maximum entries requested per <see cref="IWalShardGrain.ReadAsync"/> call.</summary>
    private const int PageSize = 256;

    /// <inheritdoc />
    public async ValueTask<int> ReadPageAsync(
        string treeId,
        int shardIndex,
        long fromOffsetExclusive,
        long toOffsetInclusive,
        int maxEntries,
        List<CommitLogSliceEntry> into,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        ArgumentNullException.ThrowIfNull(into);
        if (shardIndex < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(shardIndex), shardIndex, "Shard index must be non-negative.");
        }

        if (maxEntries < 1 || fromOffsetExclusive == long.MaxValue || toOffsetInclusive <= fromOffsetExclusive)
        {
            return 0;
        }

        cancellationToken.ThrowIfCancellationRequested();
        var page = await grainFactory.GetGrain<IWalShardGrain>($"{treeId}/{shardIndex}")
            .ReadAsync(fromOffsetExclusive + 1, maxEntries, cancellationToken).ConfigureAwait(false);
        var appended = 0;
        foreach (var sequencedEntry in page.Entries)
        {
            if (sequencedEntry.Sequence > toOffsetInclusive)
            {
                break;
            }

            into.Add(new CommitLogSliceEntry(sequencedEntry.Sequence, WalRecordConverter.FromWalRecord(sequencedEntry.Entry)));
            appended++;
        }

        return appended;
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<(long Offset, LatticeMutation Mutation)> ReadAsync(
        string treeId,
        int shardIndex,
        long fromOffsetExclusive,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        if (shardIndex < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(shardIndex), shardIndex, "Shard index must be non-negative.");
        }

        var grain = grainFactory.GetGrain<IWalShardGrain>($"{treeId}/{shardIndex}");

        // No entry can have an offset greater than long.MaxValue, so an
        // exclusive lower bound there selects nothing. Computing
        // fromOffsetExclusive + 1 would overflow to long.MinValue and,
        // once clamped to 0, wrongly replay the whole log from the head.
        if (fromOffsetExclusive == long.MaxValue)
        {
            yield break;
        }

        // fromOffsetExclusive == -1 means "start at offset 0 inclusive".
        // The WAL grain's ReadAsync takes an inclusive sequence cursor,
        // so the inclusive cursor is fromOffsetExclusive + 1.
        var nextSequence = fromOffsetExclusive + 1;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var page = await grain.ReadAsync(nextSequence, PageSize, cancellationToken).ConfigureAwait(false);
            if (page.Entries.Count == 0)
            {
                yield break;
            }

            foreach (var sequencedEntry in page.Entries)
            {
                cancellationToken.ThrowIfCancellationRequested();
                yield return (sequencedEntry.Sequence, WalRecordConverter.FromWalRecord(sequencedEntry.Entry));
            }

            nextSequence = page.NextSequence;
        }
    }

    /// <inheritdoc />
    /// <remarks>
    /// Pushes the filter down to the WAL grain page by page through
    /// <see cref="IWalShardGrain.ReadFilteredAsync"/>, so an excluded payload
    /// is dropped before it crosses the grain boundary - and, with a provider
    /// that implements the filtered read, before it is ever decoded.
    /// <para>
    /// Each page is asked to examine at most the budget that remains, and is
    /// charged for the offset span it covers. The span is an upper bound on what
    /// the page examined, since offsets only ever skip forward, so the whole read
    /// examines no more than <paramref name="maxExamined"/> entries - never
    /// fewer than one while the window holds any.
    /// </para>
    /// <para>
    /// A page ends with a routing-only entry when its last examined entry was
    /// excluded. That entry is held back until the next page is known to be
    /// empty, so only the window's final such entry is delivered and a caller
    /// is not handed the markers of pages that turned out not to be the last.
    /// </para>
    /// </remarks>
    public async IAsyncEnumerable<(long Offset, LatticeMutation Mutation)> ReadFilteredAsync(
        string treeId,
        int shardIndex,
        long fromOffsetExclusive,
        long toOffsetInclusive,
        int maxExamined,
        WalKeyFilter filter,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        if (shardIndex < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(shardIndex), shardIndex, "Shard index must be non-negative.");
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(maxExamined, 1);

        // Same overflow guard as ReadAsync: an exclusive lower bound of
        // long.MaxValue selects nothing, and + 1 would wrap to long.MinValue.
        if (fromOffsetExclusive == long.MaxValue || toOffsetInclusive <= fromOffsetExclusive)
        {
            yield break;
        }

        var grain = grainFactory.GetGrain<IWalShardGrain>($"{treeId}/{shardIndex}");
        var nextSequence = fromOffsetExclusive + 1;
        long remaining = maxExamined;
        var markerPending = false;
        var markerOffset = 0L;
        var marker = default(LatticeMutation);

        while (remaining > 0 && nextSequence <= toOffsetInclusive)
        {
            cancellationToken.ThrowIfCancellationRequested();

            // A plain await, deliberately: this reader runs inside the replay
            // coordinator's grain turn and issues a grain call per page, so each
            // page must resume on the activation's scheduler with its
            // RequestContext intact (see BoundedFanOut and the writer's audit in
            // WalCommitLogWriterConfigureAwaitAuditTests).
            var page = await grain
                .ReadFilteredAsync(nextSequence, toOffsetInclusive, (int)Math.Min(PageSize, remaining), filter, cancellationToken);
            var entries = page.Entries;
            if (entries.Count == 0)
            {
                break;
            }

            // A non-empty page moves past the previous page's marker, so that
            // marker is no longer the window's last examined entry.
            markerPending = false;
            var last = entries.Count - 1;
            for (var i = 0; i <= last; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var sequenced = entries[i];
                var mutation = WalRecordConverter.FromWalRecord(sequenced.Entry);
                if (i == last && filter.Excludes(mutation.Kind, mutation.Key))
                {
                    markerPending = true;
                    markerOffset = sequenced.Sequence;
                    marker = mutation;
                    break;
                }

                yield return (sequenced.Sequence, mutation);
            }

            // A page that fails to advance would repeat itself forever. The WAL
            // grain derives NextSequence from the last entry it returned, so a
            // non-empty page always advances; this guard makes that local.
            if (page.NextSequence <= nextSequence)
            {
                break;
            }

            remaining -= page.NextSequence - nextSequence;
            nextSequence = page.NextSequence;
        }

        if (markerPending)
        {
            yield return (markerOffset, marker);
        }
    }
    /// <inheritdoc />
    public Task<long> GetHeadOffsetAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        if (shardIndex < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(shardIndex), shardIndex, "Shard index must be non-negative.");
        }

        cancellationToken.ThrowIfCancellationRequested();
        var grain = grainFactory.GetGrain<IWalShardGrain>($"{treeId}/{shardIndex}");

        // The readable head, not the allocator's next sequence: a reader resumes
        // from this value, so it must not pass an offset a write can still land at
        // (issue #4621).
        return grain.GetReadableHeadAsync(cancellationToken).AsTask();
    }

    /// <inheritdoc />
    public Task RefreshTrimWatermarkAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        if (shardIndex < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(shardIndex), shardIndex, "Shard index must be non-negative.");
        }

        cancellationToken.ThrowIfCancellationRequested();
        return grainFactory.GetGrain<IWalShardGrain>($"{treeId}/{shardIndex}").RefreshTrimWatermarkAsync(cancellationToken);
    }

    /// <inheritdoc />
    public Task<long> GetTailOffsetAsync(
        string treeId,
        int shardIndex,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(treeId);
        if (shardIndex < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(shardIndex), shardIndex, "Shard index must be non-negative.");
        }

        cancellationToken.ThrowIfCancellationRequested();
        var grain = grainFactory.GetGrain<IWalShardGrain>($"{treeId}/{shardIndex}");

        return grain.GetTailOffsetAsync(cancellationToken);
    }

    /// <inheritdoc />
    public async ValueTask<CommitLogSkip[]> SkipUnownedAsync(
        string treeId,
        int shardIndex,
        long fromOffsetExclusive,
        long toOffsetInclusive,
        WalKeyFilter filter,
        int? stampedShard,
        int maxSteps,
        CancellationToken cancellationToken = default)
    {
        if ((filter.IsUnbounded && stampedShard is null) || fromOffsetExclusive == long.MaxValue || toOffsetInclusive <= fromOffsetExclusive)
        {
            return Array.Empty<CommitLogSkip>();
        }

        if (System.Diagnostics.Stopwatch.GetTimestamp() < Volatile.Read(ref _skipSuppressedUntil))
        {
            return Array.Empty<CommitLogSkip>();
        }

        // A plain await, as in ReadFilteredAsync: this runs in the replay coordinator's turn.
        WalSkipStep[] steps;
        try
        {
            steps = await ShardGrain(treeId, shardIndex)
                .SkipUnownedAsync(fromOffsetExclusive + 1, toOffsetInclusive, filter, stampedShard, maxSteps, cancellationToken);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            // The skip only saves reads, so a failed one proves nothing and the caller reads.
            // A WAL shard on a silo built before the skip existed (a rolling upgrade) fails
            // every call, so the skip stays off for a while rather than costing a failed
            // round trip on every ring miss.
            Volatile.Write(ref _skipSuppressedUntil, System.Diagnostics.Stopwatch.GetTimestamp() + SkipSuppressionTicks);
            if (AwaitDiagnostics.Enabled)
            {
                AwaitDiagnostics.Count("wal.read-zone.skip.failed");
                AwaitDiagnostics.Count(string.Concat("wal.read-zone.skip.failed.", ex.GetType().Name));
            }

            return Array.Empty<CommitLogSkip>();
        }

        if (steps.Length == 0)
        {
            return Array.Empty<CommitLogSkip>();
        }

        var plan = new CommitLogSkip[steps.Length];
        for (var i = 0; i < steps.Length; i++)
        {
            var step = steps[i];
            plan[i] = step.Marker is { } marker
                ? new CommitLogSkip(step.First, step.Last, WalRecordConverter.FromWalRecord(marker), true)
                : new CommitLogSkip(step.First, step.Last, default, false);
        }

        return plan;
    }
    /// <summary>How long a failed skip turns the skip off for this reader (issue #6166).</summary>
    internal static readonly TimeSpan SkipSuppression = TimeSpan.FromSeconds(30);

    private static readonly long SkipSuppressionTicks =
        (long)(SkipSuppression.TotalSeconds * System.Diagnostics.Stopwatch.Frequency);

    // A Stopwatch timestamp before which SkipUnownedAsync proves nothing without asking.
    private long _skipSuppressedUntil;

    /// <inheritdoc />
    public ValueTask<long> GetIncarnationAsync(string treeId, int shardIndex, CancellationToken cancellationToken = default) =>
        ShardGrain(treeId, shardIndex).GetIncarnationAsync(cancellationToken);

    /// <summary>
    /// Shard grain references the incarnation check resolves once per slice a
    /// ring serves (issue #5997): resolving one formats its key and the grain
    /// interface type on every call. Bounded by clearing, since a reference is
    /// cheap to resolve again.
    /// </summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<(string TreeId, int ShardIndex), IWalShardGrain> _shardGrains = new();

    private const int MaxCachedShardGrains = 4096;

    private IWalShardGrain ShardGrain(string treeId, int shardIndex)
    {
        if (_shardGrains.TryGetValue((treeId, shardIndex), out var grain))
            return grain;

        if (_shardGrains.Count >= MaxCachedShardGrains)
            _shardGrains.Clear();
        grain = grainFactory.GetGrain<IWalShardGrain>($"{treeId}/{shardIndex}");
        _shardGrains[(treeId, shardIndex)] = grain;
        return grain;
    }
}
