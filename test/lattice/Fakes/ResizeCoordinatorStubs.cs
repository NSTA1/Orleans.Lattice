using NSubstitute;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.Fakes;

/// <summary>
/// Stubs the resize coordinator for unit tests that drive a shard migration
/// through a substitute <see cref="IGrainFactory"/>. A migration reads
/// <see cref="ITreeResizeGrain.HoldsShardMigrationsAsync"/> - or, for an adaptive
/// split, <see cref="ITreeResizeGrain.HoldsShardSplitsAsync"/> - before and after
/// it opens its source shard's record (issues #4452, #4478); the stub answers
/// that no resize holds either, and returns the shared substitute so a test can
/// make it hold them. A migration asks the snapshot coordinator at the same points
/// (issue #6995), so the stub makes that report idle too.
/// </summary>
internal static class ResizeCoordinatorStubs
{
    /// <summary>
    /// Makes every tree's resize coordinator report idle and holding no shard
    /// migration or split, and returns the shared substitute.
    /// </summary>
    internal static ITreeResizeGrain StubResizeIdle(this IGrainFactory grainFactory)
    {
        var resize = Substitute.For<ITreeResizeGrain>();
        resize.IsIdleAsync().Returns(Task.FromResult(true));
        resize.HoldsShardMigrationsAsync().Returns(Task.FromResult(false));
        resize.HoldsShardSplitsAsync().Returns(Task.FromResult(false));
        grainFactory.GetGrain<ITreeResizeGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(resize);
        var snapshot = Substitute.For<ITreeSnapshotGrain>();
        snapshot.IsIdleAsync().Returns(Task.FromResult(true));
        grainFactory.GetGrain<ITreeSnapshotGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(snapshot);
        return resize;
    }
}
