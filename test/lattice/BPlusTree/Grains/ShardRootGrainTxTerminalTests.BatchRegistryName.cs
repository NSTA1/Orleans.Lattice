using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class ShardRootGrainTxTerminalTests
{
    /// <summary>
    /// Issue #7168. A shard of a copy takes its first prepare of a batch, and registers so that the batch's coordinator finds
    /// it. That has to happen where the coordinator looks: under the tree's own name, not under the id of the copy.
    /// </summary>
    [TestCase("the call names the tree")]
    [TestCase("a forwarded prepare names it")]
    [TestCase("only the copy's entry names it")]
    public async Task A_shard_of_a_copy_registers_for_a_batch_under_the_trees_own_name(string how)
    {
        const string Tree = "the-tree";
        var h = CreateHarness([new HybridLogicalClock { WallClockTicks = 10 }]);
        var (right, wrong) = (Substitute.For<ITxRegistryGrain>(), Substitute.For<ITxRegistryGrain>());
        h.Factory.GetGrain<ITxRegistryGrain>(Arg.Any<string>())
            .Returns(call => TxRegistryRouting.TreeIdFromKey(call.ArgAt<string>(0)) == Tree ? right : wrong);
        if (how == "only the copy's entry names it")
        {
            h.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetEntryAsync(TreeId)
                .Returns(new TreeRegistryEntry { ShardCount = 1, DerivedFrom = Tree });
            await ((IGrainBase)h.Grain).OnActivateAsync(CancellationToken.None);
        }

        var batch = Guid.NewGuid();
        LatticeTransactionContext.Set(batch);
        try
        {
            if (how == "the call names the tree")
                RequestContext.Set(LatticeEventConstants.RoutedLogicalTreeIdRequestContextKey, Tree);
            using (LatticePreparedContext.BeginScope())
            using (how == "a forwarded prepare names it" ? LatticeForwardedPrepareContext.BeginScope(Tree) : null)
                await h.Grain.SetAsync("k1", [1]);
        }
        finally
        {
            RequestContext.Remove(LatticeEventConstants.RoutedLogicalTreeIdRequestContextKey);
            LatticeTransactionContext.Set(Guid.Empty);
        }

        await right.Received(1).RegisterParticipantAsync(batch, ShardIndex);
        await wrong.DidNotReceiveWithAnyArgs().RegisterParticipantAsync(default, default);
    }
}
