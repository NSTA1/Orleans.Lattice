using Microsoft.Extensions.Logging;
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
    /// head would be missed (issue #5752). A born leaf that has not read it since has its birth
    /// position there: the donor handed over every row from below that. Reads that the log has not confirmed
    /// may lack a record and do not count (<see cref="KnownWholeUpTo"/>).
    /// </summary>
    private long[] ProvenReadPositions(long[] heads)
    {
        for (var p = 0; p < heads.Length; p++)
        {
            var frontier = Math.Min(GetCurrentCheckpointForPartition(p), KnownWholeUpTo(p));
            heads[p] = Math.Min(heads[p], frontier < 0 ? BirthReadPosition(p, heads.Length) ?? -1 : frontier);
        }

        return heads;
    }

    /// <summary>
    /// The read positions this activation's birth named, which its donor stamps only once the rows
    /// have moved, and one partition at a time (issue #7042). A leaf born over its byte limit can
    /// divide before that: the snapshot it stores after the first of them divides it.
    /// </summary>
    private long[]? _birthHints;

    /// <summary>How far this leaf has read <paramref name="partition"/>, or was told at its birth to start; -1 if neither is known.</summary>
    private long ReadFrontierOrBirthHint(int partition, int partitionCount)
    {
        var frontier = GetCurrentCheckpointForPartition(partition);
        if (frontier >= 0)
            return frontier;

        return BirthReadPosition(partition, partitionCount)
            ?? (_birthHints is { } hints && hints.Length == partitionCount ? hints[partition] : -1);
    }

    /// <summary>
    /// Whether this leaf holds a prepare or a saga marker of a key a division at
    /// <paramref name="splitKey"/> moves. Neither is appended again nor stored on the sibling; a
    /// replay from the log's start is what finds the prepare there after a restart.
    /// </summary>
    private bool HoldsUndecidedWorkFrom(string splitKey)
    {
        return _pendingTx?.Values.Any(bucket => bucket.Keys.Any(Moves)) == true || _shadowedSagas?.Keys.Any(Moves) == true
            || _openElsewhere?.Keys.Any(Moves) == true;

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
            return await ThrowIfRecordsAreMissingAsync(treeId, partition, born, cancellationToken);

        return WalFallOffCore.IsPrefixLost(born, await ReadTailAsync(treeId, partition, cancellationToken)) ? checkpoint : born;
    }

    /// <summary>
    /// For an operator rebuild of a leaf whose snapshot is readable but ends below the oldest record
    /// left in the log (#7009). The records between are gone. The rebuild accepts that: the leaf keeps
    /// the snapshot and starts at the oldest record. Without this it would refuse again, however
    /// often it is rebuilt. The rebuild's own state write makes it durable.
    /// </summary>
    private async Task AcceptGapAboveSnapshotAsync(string treeId, LeafSnapshotBlob snapshot)
    {
        if (snapshot.SnapshotOffsetsByPartition is not { } claims)
            return;

        var known = state.State.BirthReadPositions ?? [];
        var positions = new long[Math.Max(claims.Length, known.Length)];
        var accepted = false;
        for (var p = 0; p < positions.Length; p++)
        {
            positions[p] = p < known.Length ? known[p] : -1;
            if (p >= claims.Length)
                continue;

            // The leaf refuses only for a partition it knows to have held something: the snapshot or
            // an earlier one says so, or an earlier rebuild left a position (or NeedsLogFromStart).
            if (claims[p] < 0 && !WasEverCovered(p) && !(state.State.BirthReadPositionsRebuilt && positions[p] != -1))
                continue;

            var oldest = await ReadTailAsync(treeId, p, CancellationToken.None);
            if (oldest <= Math.Max(claims[p], positions[p]) + 1)
                continue;

            ResolveLogger()?.LogWarning(
                "Leaf {Leaf} of tree '{TreeId}': the projection rebuild ACCEPTS that log partition {Partition} no longer holds offsets "
                + "{From} to {To}, which lie above the leaf's snapshot. Any acknowledged write among them is lost. Restore the tree "
                + "from a backup or a peer if that is not acceptable.",
                context.GrainId, treeId, p, claims[p] + 1, oldest - 1);
            positions[p] = oldest - 1;
            accepted = true;
        }

        if (accepted)
        {
            state.State.BirthReadPositions = positions;
            state.State.BirthReadPositionsRebuilt = true;
        }
    }

    private Task<long> ReadTailAsync(string treeId, int partition, CancellationToken cancellationToken) =>
        ReplaySliceReader.AwaitProviderReadAsync(
            grainFactory.GetGrain<ILeafReplayCoordinatorGrain>($"{treeId}/{partition}").GetTailOffsetAsync(cancellationToken),
            cancellationToken);

    /// <summary>
    /// For an operator rebuild that found no usable snapshot, and so accepts what the log no longer
    /// holds: raises each known birth position to just below the oldest readable offset, or the
    /// rebuilt leaf would refuse to open. A partition a snapshot once covered gets that position too
    /// (#7009): its pin stays high, so the log can be trimmed again before the leaf has stored
    /// anything. Never lowers one, and leaves any other unknown one: a leaf that starts below its
    /// birth pin can be trimmed past again. Called before the coverage record is dropped; the
    /// rebuild's own state write makes it durable.
    /// </summary>
    private async Task RaiseBirthReadPositionsToTailAsync(string treeId)
    {
        var positions = state.State.BirthReadPositions ?? [];
        var covered = state.State.SnapshotCoveredPartitions ?? [];
        if (positions.Length == 0 && !covered.Contains(true))
            return;

        var raised = new long[Math.Max(positions.Length, covered.Length)];
        for (var p = 0; p < raised.Length; p++)
        {
            var known = p < positions.Length ? positions[p] : -1;
            if (known == -1 && !(p < covered.Length && covered[p]))
            {
                raised[p] = -1;
                continue;
            }

            var oldest = await ReadTailAsync(treeId, p, CancellationToken.None);
            raised[p] = known < 0 && oldest <= 0 ? NeedsLogFromStart : Math.Max(known, oldest - 1);
        }

        state.State.BirthReadPositions = raised;
        state.State.BirthReadPositionsRebuilt = true;
    }
}
