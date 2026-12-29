using System.Collections.Concurrent;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// Issue #7103: the export reads each key a second time, and an empty answer says that the key is absent,
/// not why. A receiver that is bootstrapped again deletes the rows an export leaves out, so a row
/// the source still has must not be one of them.
/// </summary>
public partial class ReapedSourceDeleteReconcileIntegrationTests
{
    [Test]
    public async Task Re_bootstrap_keeps_a_row_that_the_source_has_but_cannot_read()
    {
        const string tree = "rsdr-unreadable-row";
        const string key = "sealed";
        var siteA = _siteA.Client.GetGrain<ILattice>(tree);
        var siteB = _siteB.Client.GetGrain<ILattice>(tree);
        await siteA.SetAsync("kept", [1]);
        await siteA.SetAsync(key, [2]);
        await BootstrapSiteBAsync(tree);
        Assert.That(await siteB.GetAsync(key), Is.EqualTo(new byte[] { 2 }), "precondition: the receiver holds the key");

        // What a split and a merge back could leave behind (issue #7101): the leaf still refuses the slot.
        var leaf = await SourceLeafOfAsync(tree, key);
        int[] slots = [ShardMap.GetVirtualSlot(key, LatticeConstants.DefaultVirtualShardCount)];
        await leaf.MarkSlotsMovedAwayAsync(slots, LatticeConstants.DefaultVirtualShardCount);
        Assert.That((await siteA.GetWithVersionAsync(key)).Value, Is.Null, "precondition: the source does not read it");

        var coordinator = _siteB.Client.GetGrain<ILatticeBootstrapCoordinatorGrain>(tree);
        var outcomes = new ConcurrentBag<string>();
        var exports = 0;
        _onDrainStarted = CountAsync;
        using (ListenForOutcomes(tree, outcomes))
        {
            await coordinator.BootstrapAsync(SiteAClusterId, CancellationToken.None);
            // The export gives up on a row it cannot read, and the receiver asks for a fresh one.
            await TestPoll.UntilAsync(
                () => !outcomes.IsEmpty || Volatile.Read(ref exports) >= 2, "the receiver to compare its rows, or to ask for a fresh export", timeout: TimeSpan.FromSeconds(60));
        }

        _onDrainStarted = null;
        await leaf.UnmarkSlotsMovedAwayAsync(slots, LatticeConstants.DefaultVirtualShardCount);
        Assert.That((await siteA.GetWithVersionAsync(key)).Value, Is.EqualTo(new byte[] { 2 }), "the source has the row");
        if (await coordinator.GetStateAsync(CancellationToken.None) == LatticeBootstrapState.Failed)
        {
            await BootstrapSiteBAsync(tree);
        }
        else
        {
            await DriveSiteBAsync(tree, static _ => Task.CompletedTask);
        }

        Assert.That(await siteB.GetAsync(key), Is.EqualTo(new byte[] { 2 }), "the receiver deleted a row that the source has");
        Assert.That(exports, Is.GreaterThan(1), "an export was given up because of the row");

        // Each export takes the hook, so it puts itself back.
        Task CountAsync()
        {
            Interlocked.Increment(ref exports);
            _onDrainStarted = CountAsync;
            return Task.CompletedTask;
        }
    }

    [Test]
    public async Task Re_bootstrap_deletes_a_row_that_goes_from_the_source_during_the_export([Values] bool expires)
    {
        var tree = $"rsdr-goes-during-export-{expires}";
        const string key = "going";
        var siteA = _siteA.Client.GetGrain<ILattice>(tree);
        var siteB = _siteB.Client.GetGrain<ILattice>(tree);
        await siteA.SetAsync("kept", [1]);
        await siteA.SetAsync(key, [2]);
        await BootstrapSiteBAsync(tree);
        Assert.That(await siteB.GetAsync(key), Is.EqualTo(new byte[] { 2 }), "precondition: the receiver holds the key");

        // The scan has found the key, and it goes before it is read again.
        var gone = 0;
        _siteAProvider.BeforeCommittedEntryForTesting = async next =>
        {
            if (next != key || Interlocked.Exchange(ref gone, 1) != 0)
            {
                return;
            }

            if (expires)
            {
                await siteA.SetAsync(key, [3], TimeSpan.FromMilliseconds(1));
                await TestPoll.UntilAsync(async () => await siteA.GetAsync(key) is null, "the row to expire");
            }
            else
            {
                await siteA.DeleteAsync(key);
            }
        };
        try
        {
            await BootstrapSiteBAsync(tree);
        }
        finally
        {
            _siteAProvider.BeforeCommittedEntryForTesting = null;
        }

        Assert.Multiple(async () =>
        {
            Assert.That(gone, Is.EqualTo(1), "precondition: the key went during the export");
            Assert.That(await siteB.GetAsync(key), Is.Null);
            Assert.That(await siteB.GetAsync("kept"), Is.EqualTo(new byte[] { 1 }));
        });
    }

    private async Task<IBPlusLeafGrain> SourceLeafOfAsync(string tree, string key)
    {
        var map = (await _siteA.Client.GetGrain<ILattice>(tree).GetRoutingAsync(forceRefresh: true)).Map;
        var leaf = await _siteA.Client.GetGrain<IShardRootGrain>($"{tree}/{map.Resolve(key)}").GetLeafIdForKeyAsync(key);
        return _siteA.Client.GetGrain<IBPlusLeafGrain>(leaf!.Value);
    }
}
