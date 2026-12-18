using NSubstitute;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6872: the pass-one sweep reuses one head-probe array per activation. Two sweeps
/// interleaved on one activation shared it, and the first to finish cleared the slots the
/// second had yet to await, so every later partition's probe faulted with a
/// <see cref="NullReferenceException"/> and fell back to its natural sweep position.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task Interleaved_sweeps_each_probe_every_partition_head_when_the_first_finishes_while_the_second_awaits()
    {
        var (grain, _, _, coordinator) = CreateGrainWithSnapshotAndCoordinator(
            preloadedSnapshot: null, persistedCheckpoint: 0, walHead: 0);
        var probes = new List<TaskCompletionSource<long>>();
        coordinator.GetHeadOffsetAsync(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            var probe = new TaskCompletionSource<long>();
            probes.Add(probe);
            return probe.Task;
        });

        // The first sweep issues probes 0-2 and suspends on its partition 0; the second
        // issues probes 3-5 and suspends on its partition 0.
        var first = grain.BuildPassOneSweepOrderForTestAsync("tree-rehydrate", 3);
        var second = grain.BuildPassOneSweepOrderForTestAsync("tree-rehydrate", 3);
        Assert.That(probes, Has.Count.EqualTo(6), "instrument validation: both sweeps issued every probe");

        // Every probe but the second sweep's partition 0 completes, so the first sweep finishes.
        for (var i = 0; i < probes.Count; i++)
        {
            if (i != 3)
                probes[i].SetResult(10 + i);
        }

        Assert.That(first.IsCompleted, Is.True, "instrument validation: the first sweep finished first");
        probes[3].SetResult(13);

        var firstOrder = await first;
        var secondOrder = await second;
        Assert.Multiple(() =>
        {
            Assert.That(firstOrder.Select(e => e.ProbedHead), Has.All.Not.Null);
            Assert.That(secondOrder.Select(e => e.ProbedHead), Has.All.Not.Null,
                "the second sweep's probes must survive the first sweep clearing its own");
        });
    }
}
