using NSubstitute;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.Fakes;

/// <summary>
/// Wires a substitute shard root's combined migration calls to answer from its
/// separately stubbed facets. Facets that are not grain calls live on
/// <see cref="IShardSeparateCalls"/>, which a substitute from
/// <see cref="CreateComposed"/> also implements.
/// </summary>
internal static class ShardSubstituteCombinedCalls
{
    /// <summary>
    /// Creates a shard-root substitute that also implements
    /// <see cref="IShardSeparateCalls"/>, with its combined calls composed by
    /// <see cref="ComposeMigrationFreeze"/>.
    /// </summary>
    public static IShardRootGrain CreateComposed() =>
        Substitute.For<IShardRootGrain, IShardSeparateCalls>().ComposeMigrationFreeze();

    /// <summary>
    /// The separate, non-grain-call facets of a shard-root substitute created by
    /// <see cref="CreateComposed"/>, for stubbing and <c>Received</c> checks.
    /// </summary>
    public static IShardSeparateCalls Separate(this IShardRootGrain shard) =>
        shard as IShardSeparateCalls
        ?? throw new InvalidOperationException(
            "This shard substitute has no separate facets; create it with ShardSubstituteCombinedCalls.CreateComposed().");

    /// <summary>
    /// Composes <see cref="IShardRootGrain.SealMovedSlotsAndEnterRejectAsync"/> from
    /// the separate <see cref="IShardSeparateCalls.MarkLeavesMovedAwayAsync"/> stub
    /// followed by <see cref="IShardRootGrain.EnterRejectPhaseAsync"/>, the order
    /// the shard root runs them in.
    /// </summary>
    internal static IShardRootGrain ComposeMigrationFreeze(this IShardRootGrain shard)
    {
        shard.SealMovedSlotsAndEnterRejectAsync(Arg.Any<int[]>(), Arg.Any<int>()).Returns(async call =>
        {
            await shard.Separate().MarkLeavesMovedAwayAsync(call.Arg<int[]>(), call.Arg<int>());
            await shard.EnterRejectPhaseAsync();
        });
        return shard;
    }
}