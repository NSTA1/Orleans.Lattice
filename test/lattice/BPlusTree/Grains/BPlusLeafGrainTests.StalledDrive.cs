using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6971: the collector wakes a leaf that holds the log. If the storage does not answer for one part of
/// the log, what the leaf has read of the others is stored and no longer holds them.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task Drive_that_a_part_of_the_log_does_not_answer_releases_the_parts_it_has_read([Values] bool wasWritten)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, LogHasBegun = true, PersistInterval = TimeSpan.FromMinutes(5) };
        await leaf.ActivateAsync();
        if (wasWritten)
            await leaf.Grain.SetAsync("m", [1]);
        foreach (var wal in leaf.Wal)
            wal.GrowTo(40, _ => BuildTerminal(Guid.NewGuid(), committed: false));
        leaf.Wal[1].OnRead = () => throw new ReplaySliceReadDeadlineExceededException(MaterialiserTreeId, 1, 0, TimeSpan.FromSeconds(20));

        Assert.That(await leaf.Grain.DriveStarvedCheckpointAsync(), Is.EqualTo(LeafStarvationDriveOutcome.TimedOut));

        Assert.That(leaf.Row.ProjectionCheckpointOffsetsByPartition, Is.EqualTo(new[] { 40L, 1L }), "what was read is stored");
        var published = leaf.Reporter.ReceivedCalls()
            .Last(static call => call.GetMethodInfo().Name == nameof(ILeafCursorReporter.FlushDurableMaterialiserFrontierAsync))
            .GetArguments().OfType<IReadOnlyList<MaterialiserPinReport>>().Single();
        Assert.That(published.Select(static pin => pin.CheckpointOffset), Is.EqualTo(new[] { 40L, 1L }), "and published");
    }
}