using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>A bulk call sends entries again to another copy of the tree, which is being resized (issue #7153).</summary>
public partial class ShardRootGrainShadowForwardTests
{
    /// <summary>
    /// The resize may have copied an older counter of the key already. It has to be replaced there as well, before what was
    /// changed since is joined, or its amount stays in the sum.
    /// </summary>
    [Test]
    public async Task What_a_bulk_call_sends_again_replaces_older_rows_in_a_resizes_copy_before_it_joins()
    {
        var h = CreateHarness();
        await h.Grain.BeginShadowForwardAsync(DestTreeId, OperationId, "logical-tree");
        var began = new HybridLogicalClock { WallClockTicks = 500 };
        h.Rows["k"] = new() { Key = "k", Value = [2], Timestamp = new() { WallClockTicks = 1_000 } };
        var mirrored = new List<(bool Joins, HybridLogicalClock Stamp)>();
        h.ShadowTarget.When(static copy => copy.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>()))
            .Do(call => mirrored.Add((LatticeCrdtJoinMergeContext.Current, call.ArgAt<Dictionary<string, LwwValue<byte[]>>>(0)["k"].Timestamp)));
        RequestContext.Set(LatticeEventConstants.BulkSentAgainRequestContextKey, began);

        try
        {
            await h.Grain.BulkAppendAsync("op", [new("k", [1])]);
        }
        finally
        {
            RequestContext.Remove(LatticeEventConstants.BulkSentAgainRequestContextKey);
        }

        Assert.That(mirrored, Is.EqualTo(new[] { (false, began), (true, h.Rows["k"].Timestamp) }));
    }
}
