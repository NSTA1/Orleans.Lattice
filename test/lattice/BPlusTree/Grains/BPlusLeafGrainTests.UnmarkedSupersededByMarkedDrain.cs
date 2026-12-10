using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6579: an older saga's unmarked prepare (stamped on the destination's
/// own clock) whose terminal never reached this leaf must not outlive a later
/// saga's marked drain of the same key. The later value is stored at its carried
/// stamp and flagged migrated (#4564), which the unmarked migrated-row carve-out
/// (Fix M) would otherwise exempt from supersession, so the read gate surfaced
/// the older saga's value forever and a late terminal for it overwrote the newer
/// round.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static async Task<(BPlusLeafGrain Grain, Guid Older)> PlantUnmarkedThenDrainLaterMarkedAsync()
    {
        var (grain, state) = CreateStampLeaf();
        var older = Guid.NewGuid();
        await PrepareStampedAsync(grain, older, "k", "r6", route: null);
        Assert.That((await PendingSnapshotAsync(grain, older, "k")).StampIsOriginal, Is.False);

        var later = Guid.NewGuid();
        var carried = HybridLogicalClock.Tick(state.State.Clock);
        using (LatticeOriginalPrepareStampContext.With(new Dictionary<string, HybridLogicalClock> { ["k"] = carried }))
        {
            await PrepareStampedAsync(grain, later, "k", "r18", route: $"{StampTreeId}/9");
        }

        await grain.ApplyTxTerminalAsync(later, committed: true);
        Assert.That(grain.EntriesForTest["k"].IsMigrated, Is.True,
            "precondition: a drain at a carried stamp is stored migrated");
        return (grain, older);
    }

    [Test]
    public async Task Read_serves_a_later_marked_drain_over_an_older_committed_unmarked_prepare()
    {
        var (grain, older) = await PlantUnmarkedThenDrainLaterMarkedAsync();

        using (LatticeRegistrySnapshotContext.BeginScope(new Dictionary<Guid, TxStatus> { [older] = TxStatus.Committed }))
        {
            Assert.That(await ReadAsync(grain, "k"), Is.EqualTo("r18"));
        }
    }

    [Test]
    public async Task Late_terminal_of_an_older_unmarked_prepare_keeps_a_later_marked_drain()
    {
        var (grain, older) = await PlantUnmarkedThenDrainLaterMarkedAsync();

        await grain.ApplyTxTerminalAsync(older, committed: true);

        Assert.That(await ReadAsync(grain, "k"), Is.EqualTo("r18"));
        Assert.That(grain.PendingTransactionCount, Is.Zero);
    }
}
