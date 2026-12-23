namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// The interlock between an online resize and the shard migrations that move
/// virtual slots between a tree's shards - an adaptive split and an online
/// consolidation (issue #4452). A migration may not run while a resize is in
/// flight, nor - once it completed - while the copy it replaced still mirrors
/// into the resized copy; a resize may not start while a migration is in flight.
/// <para>
/// A resize computes the shard set it copies, shadow-forwards and fences, and
/// the map it carries onto the logical tree at the flip, once, from the routing
/// map at its start. A migration in flight across that start commits a map the
/// resize never sees: its target shard is neither copied nor fenced, so writes
/// it takes after the commit are lost at the flip, a router that cached the
/// post-migration map keeps serving it, and an undo restores the pre-migration
/// map while the source keeps the migration's moved-away seal, so the moved
/// slots are refused forever. A migration that starts during the resize does
/// the same from the other side.
/// </para>
/// <para>
/// The hold outlasts the flip. Through the soft-delete window the replaced copy
/// still mirrors into the resized copy, shard index for shard index, and a saga
/// bound to the replaced copy still prepares and delivers its terminals there.
/// A split on the resized copy in that window moves a key to a shard the mirror
/// never addresses, so the saga's bucket on the new shard is never drained and
/// an acknowledged write is lost (the shard-ownership spec's NoKeyLost trace).
/// The hold therefore lasts until no shard of the replaced copy mirrors into the
/// resized one - the purge or an undo clears that state - as
/// <see cref="ITreeResizeGrain.HoldsShardMigrationsAsync"/> reports.
/// </para>
/// <para>
/// An adaptive split is the exception (issue #4478). The mirror follows a
/// refusal by a split of the resized copy to the shard that owns the slot now,
/// and a terminal of a saga bound to the replaced copy reaches every shard of
/// the resized copy that copy's split records lead to, so a split may run once
/// the resize has completed, as <see cref="ITreeResizeGrain.HoldsShardSplitsAsync"/>
/// reports and <see cref="ResizeHoldsShardSplitsAsync"/> reads. An online
/// consolidation and a reshard keep the longer hold: a shard a consolidation
/// retired refuses a forward without naming the shard that absorbed its slots.
/// </para>
/// <para>
/// Each side publishes its own intent durably and only then reads the other's,
/// so whichever of two racing starts reads second sees the first and backs out:
/// the resize persists its intent and then reads every routed shard's migration
/// record (<see cref="FindMigratingShardAsync"/>); a migration opens its source
/// shard's record and then reads the resize coordinator
/// (<see cref="ResizeHoldsShardMigrationsAsync"/>). Both reads are of state
/// written before the publishing call returned, so no interleaving lets both
/// proceed.
/// </para>
/// <para>
/// Both reads fail closed. A resize coordinator that cannot answer - including
/// one hosted on a silo too old to implement
/// <see cref="ITreeResizeGrain.HoldsShardMigrationsAsync"/> during a rolling
/// upgrade - holds migrations, so a split or fold is refused until it can, and
/// the autonomic drivers propose it again on a later sweep. The reshard
/// coordinator reads through <see cref="ReadResizeHoldAsync"/>, which lets the
/// fault propagate instead: to <c>ReshardAsync</c> that is a refusal too, and
/// to a reshard tick it is a faulted step whose own recovery must still run.
/// </para>
/// </summary>
internal static class ShardMigrationResizeInterlock
{
    /// <summary>
    /// Leading text of the refusal a resize (or a receiver bootstrap copy) raises
    /// when a shard migration is in flight. The refusal is transient - the
    /// migration completes on its own - so callers that can wait match on it
    /// through <see cref="IsMigrationInProgressRefusal"/> (issue #6340).
    /// </summary>
    internal const string MigrationInProgressRefusalPrefix = "A shard split or consolidation is in progress";

    /// <summary>
    /// Whether <paramref name="exception"/> is the transient refusal raised when
    /// a resize meets a shard migration in flight.
    /// </summary>
    internal static bool IsMigrationInProgressRefusal(Exception exception) =>
        exception is InvalidOperationException
        && exception.Message.StartsWith(MigrationInProgressRefusalPrefix, StringComparison.Ordinal);

    /// <summary>
    /// Whether a resize of <paramref name="treeId"/>, or of the tree it was
    /// derived from when it is a resized physical copy (a migration coordinator
    /// can be addressed by either id), holds shard migrations (see
    /// <see cref="ITreeResizeGrain.HoldsShardMigrationsAsync"/>). Fails closed:
    /// a coordinator or registry call that throws reads as a hold.
    /// </summary>
    internal static async Task<bool> ResizeHoldsShardMigrationsAsync(IGrainFactory grainFactory, string treeId)
    {
        ArgumentNullException.ThrowIfNull(grainFactory);
        ArgumentNullException.ThrowIfNull(treeId);

        try
        {
            return await ReadResizeHoldAsync(grainFactory, treeId);
        }
        catch (Exception)
        {
            return true;
        }
    }

    /// <summary>
    /// <see cref="ResizeHoldsShardMigrationsAsync"/> without the fail-closed
    /// catch: a coordinator or registry fault propagates. For a caller to which
    /// the exception is already a refusal or a faulted step - the reshard
    /// coordinator, whose faulted tick runs its own recovery (abandonment on a
    /// purged tree) - and which must not mistake a fault for a hold.
    /// When <paramref name="entry"/> is supplied, its <see cref="State.TreeRegistryEntry.DerivedFrom"/>
    /// link is reused to avoid a redundant registry read.
    /// </summary>
    internal static Task<bool> ReadResizeHoldAsync(
        IGrainFactory grainFactory, string treeId, State.TreeRegistryEntry? entry = null) =>
        ReadHoldAsync(grainFactory, treeId, static resize => resize.HoldsShardMigrationsAsync(), entry);

    /// <summary>
    /// Whether a resize of <paramref name="treeId"/>, or of the tree it was
    /// derived from, holds an adaptive split (see
    /// <see cref="ITreeResizeGrain.HoldsShardSplitsAsync"/>; issue #4478). Fails
    /// closed: a coordinator or registry call that throws - including on a silo
    /// too old to implement the method during a rolling upgrade - reads as a hold.
    /// </summary>
    internal static async Task<bool> ResizeHoldsShardSplitsAsync(IGrainFactory grainFactory, string treeId)
    {
        ArgumentNullException.ThrowIfNull(grainFactory);
        ArgumentNullException.ThrowIfNull(treeId);

        try
        {
            return await ReadHoldAsync(grainFactory, treeId, static resize => resize.HoldsShardSplitsAsync());
        }
        catch (Exception)
        {
            return true;
        }
    }

    /// <summary>
    /// Whether a snapshot of <paramref name="treeId"/> is running and so holds shard
    /// migrations: it copies by one shard map from start to end, and mirrors only the
    /// shards that map names (issue #6995). Every migration asks where it asks the
    /// resize, for the same reason: the snapshot saves that it is running before it
    /// reads the migration records. Unlike a resize, a snapshot waits for a migration
    /// that is already running. Fails closed: a coordinator that throws reads as a hold.
    /// </summary>
    internal static async Task<bool> SnapshotHoldsShardMigrationsAsync(IGrainFactory grainFactory, string treeId)
    {
        ArgumentNullException.ThrowIfNull(grainFactory);
        ArgumentNullException.ThrowIfNull(treeId);

        try
        {
            return !await grainFactory.GetGrain<ITreeSnapshotGrain>(treeId).IsIdleAsync();
        }
        catch (Exception)
        {
            return true;
        }
    }

    /// <summary>
    /// Asks both coordinators a migration of shard <paramref name="shardIndex"/>
    /// can belong to, to restart it if nothing is driving it (issue #6969). A
    /// shard's migration record names no coordinator, and one stuck by an earlier
    /// version is resumed by nothing else. Not awaited: a coordinator that is
    /// driven may be busy for as long as its step runs, and one that cannot answer
    /// - including on a silo too old to implement the method - is asked again by
    /// the next observer.
    /// </summary>
    internal static void EnsureMigrationDriven(IGrainFactory grainFactory, string treeId, int shardIndex)
    {
        ArgumentNullException.ThrowIfNull(grainFactory);
        ArgumentNullException.ThrowIfNull(treeId);

        var key = $"{treeId}/{shardIndex}";
        grainFactory.GetGrain<ITreeShardSplitGrain>(key).EnsureDrivenAsync().Ignore();
        grainFactory.GetGrain<ITreeShardConsolidationGrain>(key).EnsureDrivenAsync().Ignore();
    }

    private static async Task<bool> ReadHoldAsync(
        IGrainFactory grainFactory, string treeId, Func<ITreeResizeGrain, Task<bool>> holds, State.TreeRegistryEntry? preloadedEntry = null)
    {
        ArgumentNullException.ThrowIfNull(grainFactory);
        ArgumentNullException.ThrowIfNull(treeId);

        if (await holds(grainFactory.GetGrain<ITreeResizeGrain>(treeId)))
        {
            return true;
        }

        var entry = preloadedEntry ?? await grainFactory.GetLatticeRegistry().GetEntryAsync(treeId);
        return entry?.DerivedFrom is { } owner
            && !string.Equals(owner, treeId, StringComparison.Ordinal)
            && await holds(grainFactory.GetGrain<ITreeResizeGrain>(owner));
    }

    /// <summary>
    /// The first of <paramref name="shardIndices"/> on
    /// <paramref name="physicalTreeId"/> that carries a migration record - the
    /// source of an adaptive split or the donor of an online consolidation, which
    /// keeps the record from opening its shadow-write window until its final
    /// drain - or <see langword="null"/> when none does.
    /// </summary>
    internal static async Task<int?> FindMigratingShardAsync(
        IGrainFactory grainFactory, string physicalTreeId, IReadOnlyList<int> shardIndices)
    {
        ArgumentNullException.ThrowIfNull(grainFactory);
        ArgumentNullException.ThrowIfNull(physicalTreeId);
        ArgumentNullException.ThrowIfNull(shardIndices);

        var probes = new Task<bool>[shardIndices.Count];
        for (var i = 0; i < shardIndices.Count; i++)
        {
            probes[i] = grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{shardIndices[i]}").IsSplittingAsync();
        }

        await Task.WhenAll(probes);
        for (var i = 0; i < probes.Length; i++)
        {
            if (probes[i].Result) return shardIndices[i];
        }

        return null;
    }
}
