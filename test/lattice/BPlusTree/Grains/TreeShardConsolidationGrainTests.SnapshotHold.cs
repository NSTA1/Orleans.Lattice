using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>A fold holds back while a snapshot of the tree runs, wherever it holds back for a resize (issue #6995).</summary>
public partial class TreeShardConsolidationGrainTests
{
    [Test]
    public async Task StartAsync_refuses_while_a_snapshot_of_the_tree_runs()
    {
        var h = CreateGrain();
        h.Factory.GetGrain<ITreeSnapshotGrain>(TreeId).IsIdleAsync().Returns(false);

        var ex = Assert.ThrowsAsync<InvalidOperationException>(() => h.Grain.StartAsync(0));

        Assert.That(ex!.Message, Does.Contain("snapshot of the tree is running"));
        Assert.That(h.Log.Entries, Is.Empty, "neither the map nor the donor is touched");
        Assert.That(h.State.State.InProgress, Is.False);
        await Task.CompletedTask;
    }

    [Test]
    public async Task Initiate_backs_out_when_a_snapshot_runs_once_the_donor_record_is_open()
    {
        var h = CreateGrain();
        h.Factory.GetGrain<ITreeSnapshotGrain>(TreeId).IsIdleAsync().Returns(true, false);

        Assert.ThrowsAsync<InvalidOperationException>(() => h.Grain.InitiateConsolidationStateAsync(1, 0));

        Assert.That(h.Log.Entries, Is.EqualTo(new[] { "donor.BeginSplit", "survivor.Seal", "donor.AbortSplit" }));
        await h.Survivor.Received(1).EndFoldAdmissionAsync(Arg.Any<string>());
        Assert.That(h.State.State.InProgress, Is.False);
    }

    [Test]
    public async Task A_fold_resumed_before_its_drain_abandons_when_a_snapshot_runs()
    {
        var h = CreateGrain(existingState: InFlightState(ShardConsolidationPhase.BeginShadowWrite));
        h.Factory.GetGrain<ITreeSnapshotGrain>(TreeId).IsIdleAsync().Returns(false);

        await h.Grain.ReopenShadowWriteAsync();

        Assert.That(h.Log.Entries, Is.EqualTo(new[] { "donor.BeginSplit", "survivor.Seal", "donor.AbortSplit" }));
        await h.Survivor.Received(1).EndFoldAdmissionAsync(Arg.Any<string>());
        Assert.That(h.State.State.InProgress, Is.False);
    }
}