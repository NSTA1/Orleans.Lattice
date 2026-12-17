using System.Linq;
using Orleans.Lattice.BPlusTree;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.PublicApiContract;

public partial class PublicApiContractTests
{
    // Regression coverage for issue 5615: a bounded or resumed range scan
    // completed while silently omitting keys. A page walk seeks its start leaf
    // by descent and then reads that leaf and its siblings onward. Nothing
    // checked that the leaf the descent landed on actually covers the seek key,
    // so a route that landed one leaf past the owner (forward), or one leaf
    // short of it (reverse), skipped the owner's rows and the page still
    // reported a clean completion. The chain watermark cannot catch it: it only
    // rejects keys at or behind what was already yielded, and the skipped rows
    // were never in front of it.
    //
    // These tests rewrite one leaf-parent internal node's routing table so the
    // descent for a key inside leaf B lands on B's neighbour, while the leaf
    // sibling chain stays intact. The cluster is then restarted so the shard
    // root's routing cache starts cold and reads the rewritten table, and a
    // range scan seeking inside B must still return every key in range.

    [TestCase(false, TestName = "ScanKeysAsync_returns_skipped_leaf_rows_when_forward_seek_lands_past_the_owning_leaf")]
    [TestCase(true, TestName = "ScanEntriesAsync_returns_skipped_leaf_rows_when_forward_seek_lands_past_the_owning_leaf")]
    public async Task Forward_scan_returns_skipped_leaf_rows_when_seek_lands_past_the_owning_leaf(bool entries)
    {
        var treeId = "pac-misroute-fwd-" + (entries ? "e-" : "k-") + Guid.NewGuid().ToString("N")[..8];
        var ownerLow = await BuildTreeWithMisroutedLeafAsync(treeId, routePastOwner: true);
        var tree = await RestartAndReopenDeepScanTreeAsync(treeId);

        var actual = new List<string>();
        if (entries)
        {
            await foreach (var e in tree.ScanEntriesAsync(startInclusive: ownerLow))
                actual.Add(e.Key);
        }
        else
        {
            await foreach (var k in tree.ScanKeysAsync(startInclusive: ownerLow))
                actual.Add(k);
        }

        var expected = Enumerable.Range(0, DeepScanKeyCount)
            .Select(DeepScanKey)
            .Where(k => string.CompareOrdinal(k, ownerLow) >= 0)
            .ToArray();
        Assert.That(actual, Is.EqualTo(expected),
            $"A forward scan from {ownerLow} must return the owning leaf's rows even when its descent lands on the next leaf.");
    }

    [TestCase(false, TestName = "ScanKeysAsync_reverse_returns_skipped_leaf_rows_when_seek_lands_short_of_the_owning_leaf")]
    [TestCase(true, TestName = "ScanEntriesAsync_reverse_returns_skipped_leaf_rows_when_seek_lands_short_of_the_owning_leaf")]
    public async Task Reverse_scan_returns_skipped_leaf_rows_when_seek_lands_short_of_the_owning_leaf(bool entries)
    {
        var treeId = "pac-misroute-rev-" + (entries ? "e-" : "k-") + Guid.NewGuid().ToString("N")[..8];
        var ownerLow = await BuildTreeWithMisroutedLeafAsync(treeId, routePastOwner: false);
        var tree = await RestartAndReopenDeepScanTreeAsync(treeId);

        // An exclusive end just above the owning leaf's first key, so the
        // reverse seek routes inside the owner and its first row is in range.
        var endExclusive = ownerLow + "a";
        var actual = new List<string>();
        if (entries)
        {
            await foreach (var e in tree.ScanEntriesAsync(endExclusive: endExclusive, reverse: true))
                actual.Add(e.Key);
        }
        else
        {
            await foreach (var k in tree.ScanKeysAsync(endExclusive: endExclusive, reverse: true))
                actual.Add(k);
        }

        var expected = Enumerable.Range(0, DeepScanKeyCount)
            .Select(DeepScanKey)
            .Where(k => string.CompareOrdinal(k, endExclusive) < 0)
            .Reverse()
            .ToArray();
        Assert.That(actual, Is.EqualTo(expected),
            $"A reverse scan ending before {endExclusive} must return the owning leaf's rows even when its descent lands on the previous leaf.");
    }

    private Task<ILattice> RestartAndReopenDeepScanTreeAsync(string treeId) =>
        _fixture.RestartClusterAsync().ContinueWith(
            _ => _fixture.CreateSmallTreeAsync(
                treeId,
                shardCount: 1,
                maxLeafKeys: DeepScanLeafKeys,
                maxInternalChildren: DeepScanInternalChildren)).Unwrap();

    /// <summary>
    /// Builds a depth-two tree, picks a leaf B (not the leftmost, so it has a
    /// low bound) under a leaf-parent internal node, and rewrites that parent's
    /// routing table so keys in B's range descend to a neighbour. With
    /// <paramref name="routePastOwner"/> they go to B's right neighbour (B's
    /// entry is dropped and the right neighbour inherits B's separator);
    /// otherwise to B's left neighbour (B's entry and separator are dropped).
    /// Returns B's low bound.
    /// </summary>
    private async Task<string> BuildTreeWithMisroutedLeafAsync(string treeId, bool routePastOwner)
    {
        var tree = await CreateDepthTwoTreeAsync(treeId);
        var routing = await tree.GetRoutingAsync();
        var shard = Client.GetGrain<IShardRootGrain>($"{routing.PhysicalTreeId}/0");
        var rootRef = await shard.GetRootNodeRefAsync();
        Assert.That(rootRef, Is.Not.Null);
        Assert.That(rootRef!.Value.IsLeaf, Is.False);

        var pending = new Queue<GrainId>();
        pending.Enqueue(rootRef.Value.NodeId);
        while (pending.Count > 0)
        {
            var nodeId = pending.Dequeue();
            var node = Client.GetGrain<IBPlusInternalGrain>(nodeId);
            var table = await node.GetRoutingTableAsync();
            if (!table.ChildrenAreLeaves)
            {
                foreach (var child in table.ChildIds)
                    pending.Enqueue(child);
                continue;
            }

            // Need a neighbour on the side the route is diverted to, and B must
            // carry a separator so its low bound is a real seek key.
            for (var i = 1; i < table.ChildIds.Length; i++)
            {
                if (routePastOwner && i + 1 >= table.ChildIds.Length)
                    continue;

                var owner = Client.GetGrain<IBPlusLeafGrain>(table.ChildIds[i]);
                var ownerRange = (await owner.GetKeyRangeAndNextSiblingAsync()).KeyRange;
                if (ownerRange.LowKeyInclusive is null)
                    continue;

                var separators = table.SeparatorKeys.ToList();
                var children = table.ChildIds.ToList();
                if (routePastOwner)
                {
                    // Right neighbour takes B's separator: [B.low, C.low) -> C.
                    separators[i + 1] = separators[i];
                }

                separators.RemoveAt(i);
                children.RemoveAt(i);
                await node.InitializeWithChildrenForTreeAsync((await node.GetTreeIdAsync())!, separators, children, childrenAreLeaves: true);

                var rewritten = await node.GetRoutingTableAsync();
                Assert.That(rewritten.ChildIds, Does.Not.Contain(table.ChildIds[i]),
                    "Test setup must divert the owning leaf's route.");
                return ownerRange.LowKeyInclusive;
            }
        }

        Assert.Fail("Test setup found no leaf-parent node with a leaf that can be misrouted.");
        return null!;
    }
}
