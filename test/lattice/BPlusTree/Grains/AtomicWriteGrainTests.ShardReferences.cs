using NSubstitute;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class AtomicWriteGrainTests
{
    [Test]
    public async Task A_saga_resolves_each_shard_reference_once()
    {
        // A saga reaches each touched shard several times: the read-back's
        // closure probe and read, the broadcast's closure probe and terminal.
        // Resolving a reference formats its key, reads the interface's grain
        // type through reflection and builds a proxy, so the saga keeps one per
        // shard for its lifetime (#6896).
        IGrainFactory? factory = null;
        var (grain, state, _, _, shard) = CreateGrain(configureFactory: f => factory = f);

        await grain.ExecuteAsync(TreeId, MakeEntries(("a", [1]), ("b", [2]), ("c", [3])));

        Assert.That(state.State.Phase, Is.EqualTo(AtomicWritePhase.Completed));
        await shard.ReceivedWithAnyArgs().GetOriginalPrepareStampsAsync(default, default);
        await shard.ReceivedWithAnyArgs().GetSplitForwardTargetsAsync();
        var resolved = factory!.ReceivedCalls()
            .Where(call => call.GetMethodInfo() is { Name: nameof(IGrainFactory.GetGrain), IsGenericMethod: true } method
                && method.GetGenericArguments()[0] == typeof(IShardRootGrain))
            .Select(call => (string)call.GetArguments()[0]!)
            .ToList();
        Assert.That(resolved, Is.Not.Empty);
        Assert.That(resolved, Is.Unique, "Each shard reference is resolved once, then reused for the saga's lifetime.");
    }
}
