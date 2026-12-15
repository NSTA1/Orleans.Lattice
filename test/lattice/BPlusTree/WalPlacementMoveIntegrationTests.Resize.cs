using System.Text;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree;

public sealed partial class WalPlacementMoveIntegrationTests
{
    [Test]
    public async Task Resize_keeps_a_moved_partitions_wal_placement()
    {
        // Issue #6807: the resized copy was registered without the source's
        // placement pin, so a resize silently routed every partition back to
        // the default provider.
        var treeId = $"move-resize-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        await WriteKeysAsync(tree, "pre", 8);
        var moved = await Admin.ExecuteWalMoveAsync(treeId, 0, "secondary");
        Assert.That(moved.Outcome, Is.EqualTo(WalMoveOutcome.Moved));

        await tree.ResizeAsync(64, 64);
        await TestPoll.UntilAsync(() => tree.IsResizeCompleteAsync(), "the resize to complete",
            timeout: TimeSpan.FromSeconds(60));

        var physical = (await tree.GetRoutingAsync(forceRefresh: true)).PhysicalTreeId;
        Assert.That(physical, Is.Not.EqualTo(treeId), "the resize must have moved the tree onto a copy");
        var placement = await Admin.GetWalPlacementAsync(treeId);
        Assert.That(placement.Partitions[0].ProviderKey, Is.EqualTo("secondary"));

        await WriteKeysAsync(tree, "post", 4);
        await WaitForHighestAsync(WalMoveProviders.Secondary, physical, 0, 0);
        Assert.That(
            await WalMoveProviders.Baseline.GetHighestOffsetAsync(physical, 0, CancellationToken.None),
            Is.EqualTo(-1),
            "the resized copy's writes must not land on the default provider");
        Assert.That(Encoding.UTF8.GetString((await tree.GetAsync("pre-0"))!), Is.EqualTo("value-pre-0"));
    }
}
