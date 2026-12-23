using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Issue #7003: where a leaf born by a division starts to read the log while it has stored
/// neither a checkpoint nor a snapshot.
/// <para>
/// Its birth pin stands at the donor's read position, because every row it receives is appended
/// again above that. The leaf itself did not know the position: after a restart it read the log
/// from the start, stored a snapshot on the way that claimed an offset below the pin, and refused
/// to open once the log was trimmed to the pin. So the donor's position is stored with the birth
/// (<see cref="LeafNodeState.BirthReadPositions"/>).
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>The positions of the split this activation began, handed from <c>SplitAsync</c> to the completion it starts.</summary>
    private long[]? _splitReadPositions;

    /// <summary>
    /// The positions below which this leaf has applied every record, per partition: the lower of
    /// <paramref name="heads"/>, in checkpoint space, and its read frontier. A partition it has
    /// never read has no frontier and gets <c>-1</c>: a record another author appended below the
    /// head would be missed (issue #5752).
    /// </summary>
    private long[] ProvenReadPositions(long[] heads)
    {
        for (var p = 0; p < heads.Length; p++)
            heads[p] = Math.Min(heads[p], GetCurrentCheckpointForPartition(p));

        return heads;
    }

    /// <summary>
    /// Whether this leaf holds a prepare or a saga marker of a key a division at
    /// <paramref name="splitKey"/> moves. Neither is appended again nor stored on the sibling; a
    /// replay from the log's start is what finds the prepare there after a restart.
    /// </summary>
    private bool HoldsUndecidedWorkFrom(string splitKey)
    {
        return _pendingTx?.Values.Any(bucket => bucket.Keys.Any(Moves)) == true || _shadowedSagas?.Keys.Any(Moves) == true;

        bool Moves(string key) => string.CompareOrdinal(key, splitKey) >= 0;
    }

    /// <summary>The stored birth position of <paramref name="partition"/>, or <see langword="null"/> when it has none that holds.</summary>
    private long? BirthReadPosition(int partition, int partitionCount) =>
        state.State.BirthReadPositions is { } positions
            && positions.Length == partitionCount
            && positions[partition] >= 0
            ? positions[partition]
            : null;

    /// <summary>
    /// Where a replay that would start at <paramref name="checkpoint"/> starts, given the birth
    /// position above it. A log trimmed past that position leaves the start as it was: a trim that
    /// read its pins before the birth may pass it with nothing lost (#7008), and a claim there
    /// would then make the leaf refuse. After a rebuild the same means lost records.
    /// </summary>
    private async Task<long> StartAtBirthPositionAsync(string treeId, int partition, long born, long checkpoint, CancellationToken cancellationToken)
    {
        if (state.State.BirthReadPositionsRebuilt)
        {
            await ThrowIfTrimmedPastAsync(treeId, partition, born, cancellationToken);
            return born;
        }

        return WalFallOffCore.IsPrefixLost(born, await ReadTailAsync(treeId, partition, cancellationToken)) ? checkpoint : born;
    }

    /// <summary>
    /// Whether a replay that started at <paramref name="start"/> asks after every slice it read
    /// whether the log was trimmed past where the slice began. The pin of a rebuilt leaf may stand
    /// far above what the leaf holds, so a trim during its replay can take records it has not read,
    /// and the replay would then store a claim past them.
    /// </summary>
    private bool LooksForTrimWhileReading(int partition, long start) =>
        state.State is { BirthReadPositionsRebuilt: true, BirthReadPositions: { } positions }
            && partition < positions.Length && positions[partition] == start && start >= 0;

    /// <summary>Refuses to go on when records above <paramref name="readThrough"/> are no longer in the log of a rebuilt leaf.</summary>
    private async Task ThrowIfTrimmedPastAsync(string treeId, int partition, long readThrough, CancellationToken cancellationToken)
    {
        var tail = await ReadTailAsync(treeId, partition, cancellationToken);
        if (!WalFallOffCore.IsPrefixLost(readThrough, tail))
            return;

        _lastStaleReplayPartition = partition;
        throw new LeafProjectionStaleException(
            $"Leaf projection for tree '{treeId}' partition {partition} cannot be rebuilt from the WAL: since its last "
            + $"projection rebuild the leaf has stored no checkpoint there and needs every record above offset {readThrough}, "
            + $"but the oldest readable offset is {tail}. Operator-driven projection rebuild is required.");
    }

    private Task<long> ReadTailAsync(string treeId, int partition, CancellationToken cancellationToken) =>
        ReplaySliceReader.AwaitProviderReadAsync(
            grainFactory.GetGrain<ILeafReplayCoordinatorGrain>($"{treeId}/{partition}").GetTailOffsetAsync(cancellationToken),
            cancellationToken);

    /// <summary>
    /// For an operator rebuild that found no usable snapshot, and so accepts what the log no longer
    /// holds: raises each known birth position to just below the oldest readable offset, or the
    /// rebuilt leaf would refuse to open. Never lowers one, and leaves an unknown one: a leaf that
    /// starts below its birth pin can be trimmed past again. The rebuild's own state write makes it
    /// durable.
    /// </summary>
    private async Task RaiseBirthReadPositionsToTailAsync(string treeId)
    {
        if (state.State.BirthReadPositions is not { } positions)
            return;

        var raised = new long[positions.Length];
        for (var p = 0; p < raised.Length; p++)
        {
            raised[p] = positions[p] < 0 ? -1 : Math.Max(
                positions[p],
                await ReadTailAsync(treeId, p, CancellationToken.None) - 1);
        }

        state.State.BirthReadPositions = raised;
        state.State.BirthReadPositionsRebuilt = true;
    }
}
