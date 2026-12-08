using System.Text;
using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Regression coverage for issue #6497: after a silo is lost, a leaf replay whose
/// dependency call (here the snapshot load) is cancelled by the dead activation or
/// refused by silo churn must surface as a retriable saturation that re-arms on
/// the next request, not as an opaque internal fault.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static IEnumerable<TestCaseData> TransientReplayDependencyFaults()
    {
        yield return new TestCaseData(new TaskCanceledException("activation cancelled")).SetName("Task_cancelled");
        yield return new TestCaseData(new SiloUnavailableException()).SetName("Silo_unavailable");
    }

    [TestCaseSource(nameof(TransientReplayDependencyFaults))]
    public async Task Replay_failing_on_a_transient_dependency_fault_surfaces_as_retriable_saturation_and_recovers(Exception transient)
    {
        var (grain, _, snapshot, _) = CreateTrimmedPrefixLeaf(
            persistedCheckpoint: 5, head: 8, tail: 6, entries: [TrimmedPrefixEntry(6), TrimmedPrefixEntry(7)]);
        var attempts = 0;
        snapshot.LoadAsync(Arg.Any<CancellationToken>()).Returns(_ => ++attempts == 1
            ? Task.FromException<LeafSnapshotBlob?>(transient)
            : Task.FromResult<LeafSnapshotBlob?>(TrimmedPrefixSnapshot(5)));

        _ = await ActivateCapturingFaultAsync(grain);

        var saturated = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await grain.GetAsync("k0"));
        Assert.That(saturated!.SaturationSource, Is.EqualTo(LatticeSaturationSource.ReplayPermitAdmission));

        var recovered = await grain.GetAsync("k0");
        Assert.That(recovered, Is.EqualTo(Encoding.UTF8.GetBytes("v0")));
    }

    [Test]
    public void IsTransientReplayDependencyFault_classifies_cancellation_and_silo_churn_only()
    {
        Assert.Multiple(() =>
        {
            Assert.That(BPlusLeafGrain.IsTransientReplayDependencyFault(null), Is.False);
            Assert.That(BPlusLeafGrain.IsTransientReplayDependencyFault(new InvalidOperationException()), Is.False);
            Assert.That(BPlusLeafGrain.IsTransientReplayDependencyFault(new TimeoutException()), Is.False);
            Assert.That(BPlusLeafGrain.IsTransientReplayDependencyFault(new OperationCanceledException()), Is.True);
            Assert.That(BPlusLeafGrain.IsTransientReplayDependencyFault(
                new LeafSnapshotUnavailableException("t", new TaskCanceledException())), Is.True);
            Assert.That(BPlusLeafGrain.IsTransientReplayDependencyFault(new SiloUnavailableException()), Is.True);
        });
    }
}
