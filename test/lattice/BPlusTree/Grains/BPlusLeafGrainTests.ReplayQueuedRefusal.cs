using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    // Issue #6523: a cold leaf whose WAL replay is parked in the replay-permit
    // queue must refuse a read fast with the retryable ReplayPermitAdmission
    // saturation, rather than holding its non-reentrant turn for the wait budget.
    // A range walk visits cold leaves in sequence, so two such inline waits
    // outlived the caller's deadline and surfaced as a non-retryable timeout.

    [Test]
    [NonParallelizable]
    public async Task Range_read_on_a_leaf_whose_replay_is_queued_for_a_permit_is_refused_fast_then_completes()
    {
        var (gate, baseline) = await WarmReplayGateAsync();
        var held = DrainEveryReplayPermit(gate);
        var (grain, state, _, _) = CreateGrainWithSnapshotAndCoordinator(
            preloadedSnapshot: null, persistedCheckpoint: 0, walHead: 0);
        state.State.TreeId = UniqueReplayPermitTree();
        Task? replay = null;
        try
        {
            await ((IGrainBase)grain).OnActivateAsync(CancellationToken.None);
            replay = grain.ReplayBarrierForTest!;
            using (var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (!grain.ReplayParkedForPermitForTest && !replay.IsCompleted)
                    await Task.Delay(1, timeout.Token);
            }
            Assert.That(grain.ReplayParkedForPermitForTest, Is.True,
                "the replay must be parked in the permit queue");

            var read = grain.GetEntriesAsync();
            var settled = await Task.WhenAny(read, Task.Delay(TimeSpan.FromSeconds(5)));
            Assert.That(settled, Is.SameAs(read),
                "a read must not hold the leaf turn while its replay waits for a permit");
            var refusal = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await read);
            Assert.Multiple(() =>
            {
                Assert.That(refusal!.SaturationSource, Is.EqualTo(LatticeSaturationSource.ReplayPermitAdmission));
                Assert.That(grain.ReplayBarrierForTest, Is.SameAs(replay),
                    "the refusal keeps the queued replay armed so it keeps its place");
                Assert.That(BPlusLeafGrain.QueuedReplayPermitWaitersForTest, Is.EqualTo(1));
            });

            gate.Release();
            held--;
            await replay.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.That(grain.ReplayParkedForPermitForTest, Is.False);
            Assert.That(await grain.GetEntriesAsync(), Is.Empty,
                "once admitted the replay completes and the same read succeeds");
        }
        finally
        {
            grain.CancelReplayBarrierForTest();
            if (held > 0)
                gate.Release(held);
            if (replay is not null)
            {
                try
                {
                    await replay.WaitAsync(TimeSpan.FromSeconds(10));
                }
                catch (OperationCanceledException)
                {
                }
            }
        }
        Assert.That(gate.CurrentCount, Is.EqualTo(baseline));
    }
}
