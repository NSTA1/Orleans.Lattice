using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

internal sealed partial class ShardRootGrain
{
    /// <summary>
    /// Random at activation, so that no two activations give the same number, and raised by
    /// <see cref="NoteKeptSlotsChanged"/>.
    /// </summary>
    private long _keptSlotsVersion = Random.Shared.NextInt64(long.MaxValue / 2);

    /// <summary>
    /// Whether <see cref="SealMovedSlotsAndEnterRejectAsync"/> has begun to seal the leaves for the
    /// migration in progress. If it fails half-way, some leaves hide rows of a shard that has not
    /// frozen yet.
    /// </summary>
    private bool _sealingForMigration;

    /// <summary>
    /// The number a scan page carries: see <see cref="KeysPage.KeptSlotsVersion"/>. None once the
    /// moving slots are being sealed: the shard map can change at any moment then, without this
    /// shard being told.
    /// </summary>
    private long? KeptSlotsVersion =>
        state.State.IsRetired
        || (state.State.SplitInProgress is { } migration
            && (_sealingForMigration || migration.Phase is ShardSplitPhase.Swap or ShardSplitPhase.Reject or ShardSplitPhase.Complete))
            ? null
            : _keptSlotsVersion;

    /// <summary>Notes that this shard is about to record slots as moved away or as its own again.</summary>
    private void NoteKeptSlotsChanged() => _keptSlotsVersion++;

    private async Task<TPage> WithKeptSlotsVersionAsync<TPage>(long? versionAtStart, Task<TPage> page)
        where TPage : IScanPage
    {
        var filled = await page;
        if (KeptSlotsVersion == versionAtStart) filled.KeptSlotsVersion = versionAtStart;
        return filled;
    }
}
