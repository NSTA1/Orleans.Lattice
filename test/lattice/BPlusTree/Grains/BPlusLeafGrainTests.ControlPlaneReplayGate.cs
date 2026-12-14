using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The control-plane policy trees replay outside the per-silo replay gate (#6483, #6499).
/// Gated FIFO behind user-tree and view replays, a membership-groups leaf was refused
/// admission hundreds of times, and every authorized read that needed it failed with
/// storage back-pressure for as long as the data plane stayed busy.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [TestCase("sys-membership-groups")]
    [TestCase("sys-membership-edges")]
    [TestCase("sys-auth-policy")]
    [TestCase("sys-app-registry")]
    [TestCase("sys-tenant-registry")]
    [TestCase("sys-backup-catalog")]
    [TestCase("sys-replication-config")]
    [TestCase("sys-schema-policy")]
    [TestCase("sys-schema-version")]
    [TestCase("sys-membership-groups/resized/0123abcd")]
    [TestCase("sys-backup-catalog/resized/0123abcd")]
    [TestCase(LatticeConstants.RegistryTreeId)]
    public void A_control_plane_tree_is_replay_gate_exempt(string treeId)
    {
        Assert.That(BPlusLeafGrain.IsReplayGateExempt(treeId), Is.True);
    }

    [TestCase(null)]
    [TestCase("orders")]
    [TestCase("sys-membership-groups-history")]
    [TestCase("sys-membership-groupsx")]
    [TestCase("sys-auth-audit")]
    [TestCase("sys-tenant-usage")]
    [TestCase("sys-app-trees")]
    [TestCase("sys-backup-catalog-history")]
    [TestCase("sys-backup-catalog-index")]
    [TestCase("sys-backup-store")]
    [TestCase("sys-backup-health")]
    [TestCase("sys-replication-configx")]
    [TestCase("sys-schema-dlq")]
    [TestCase("sys-schema-policy-history")]
    [TestCase("_lattice_replog_orders")]
    [TestCase("view-orders-by-status")]
    [TestCase("tenant-a/sys-membership-groups")]
    public void A_data_or_growing_tree_is_replay_gated(string? treeId)
    {
        Assert.That(BPlusLeafGrain.IsReplayGateExempt(treeId), Is.False);
    }

    [TestCase("sys-membership-groups")]
    [TestCase("sys-backup-catalog")]
    [NonParallelizable]
    public async Task A_control_plane_leaf_activates_while_every_replay_permit_is_taken(string controlPlaneTreeId)
    {
        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        var gate = (SemaphoreSlim?)null;
        var taken = 0;
        try
        {
            var (sizer, _, _, _) = CreateLeafForCoverageRepair(
                persistedCheckpoint: -1L,
                treeId: UniqueCoverageRepairTreeId("control-plane-gate-sizer"),
                maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: new GrowingWal().Coordinator);
            await LeafActivationHarness.ActivateAsync(sizer, CancellationToken.None);
            gate = BPlusLeafGrain.ReplayConcurrencyGateForTest!;
            while (gate.Wait(0))
            {
                taken++;
            }

            Assert.That(taken, Is.EqualTo(TimerAdmissionCeiling), "precondition: every permit is taken");

            var (membershipLeaf, _, _, _) = CreateLeafForCoverageRepair(
                persistedCheckpoint: -1L,
                treeId: controlPlaneTreeId,
                maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: new GrowingWal().Coordinator);
            var (userLeaf, _, _, _) = CreateLeafForCoverageRepair(
                persistedCheckpoint: -1L,
                treeId: UniqueCoverageRepairTreeId("control-plane-gate-user"),
                maxConcurrentReplays: TimerAdmissionCeiling,
                replayCoordinator: new GrowingWal().Coordinator);

            using var membershipCts = new CancellationTokenSource();
            using var userCts = new CancellationTokenSource();
            var membershipActivation = LeafActivationHarness.ActivateAsync(membershipLeaf, membershipCts.Token);
            var userActivation = LeafActivationHarness.ActivateAsync(userLeaf, userCts.Token);
            var membershipActivated = await Task.WhenAny(membershipActivation, Task.Delay(TimeSpan.FromSeconds(10))) == membershipActivation;
            var userWaited = !userActivation.IsCompleted;

            membershipCts.Cancel();
            userCts.Cancel();
            gate.Release(taken);
            taken = 0;
            try
            {
                await Task.WhenAll(membershipActivation, userActivation).WaitAsync(TimeSpan.FromSeconds(30));
            }
            catch (Exception ex) when (ex is not TimeoutException)
            {
            }

            Assert.Multiple(() =>
            {
                Assert.That(membershipActivated, Is.True,
                    $"a {controlPlaneTreeId} leaf waited on the replay gate behind data-plane replays");
                Assert.That(userWaited, Is.True, "a user-tree leaf bypassed the replay gate");
            });
        }
        finally
        {
            if (gate is not null && taken > 0)
            {
                gate.Release(taken);
            }

            BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        }
    }
}
