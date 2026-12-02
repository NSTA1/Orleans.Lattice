using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6166: a warm activation's sweep and first cut are metadata round trips that read
/// no slice, so they run before the activation queues for a replay permit. On the 10M rig
/// every first-touch activation after the seed held a permit for about 190 ms doing only
/// these calls, and reads queued 6-16 s behind them.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    [NonParallelizable]
    public async Task A_warm_activation_probes_its_partition_heads_before_it_queues_for_a_replay_permit()
    {
        var gate = await QuiescentReplayGateAsync();
        var (grain, state, _, coordinator) = CreateGrainWithSnapshotAndCoordinator(
            preloadedSnapshot: null,
            persistedCheckpoint: 10,
            walHead: 11,
            configureOptions: options => options.WalPartitions = 2);
        state.State.TreeId = UniqueReplayPermitTree();
        state.State.ProjectionCheckpointOffsetsByPartition = new[] { 10L, 10L };

        // A populated cache elects the warm path, as a snapshot rehydrate does in the field.
        grain.EntriesForTest["warm-seed"] = new LwwValue<byte[]>
        {
            Value = new byte[] { 1 },
            Timestamp = new HybridLogicalClock { WallClockTicks = 1 },
        };

        var taken = 0;
        while (gate.Wait(0))
            taken++;

        Task activation;
        int probes;
        try
        {
            activation = LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);

            var deadline = Environment.TickCount64 + 5_000;
            while ((probes = HeadProbes(coordinator)) < 2 && !activation.IsCompleted && Environment.TickCount64 < deadline)
                await Task.Delay(10);

            Assert.Multiple(() =>
            {
                Assert.That(activation.IsCompleted, Is.False,
                    "instrument validation: with every permit taken the activation must still be queued");
                Assert.That(probes, Is.EqualTo(2),
                    "the sweep's head probes read no slice and must not wait for a permit: a warm "
                    + "activation that holds one across them blocks the reads queued behind it");
            });
        }
        finally
        {
            if (taken > 0)
                gate.Release(taken);
        }

        await activation;
    }

    private static int HeadProbes(ILeafReplayCoordinatorGrain coordinator) =>
        coordinator.ReceivedCalls().Count(call => call.GetMethodInfo().Name == nameof(ILeafReplayCoordinatorGrain.GetHeadOffsetAsync));
}
