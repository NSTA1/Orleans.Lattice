using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Replication.Tests.Fakes;

namespace Orleans.Lattice.Replication.Tests.Grains;

/// <summary>
/// Run-epoch coverage (issue #6383): a deterministic saga id is reused when the
/// same backup is restored again after a revert, so a finished run must not
/// hand its stale verdict to a later run.
/// </summary>
public partial class CrossClusterSagaParticipantGrainTests
{
    [Test]
    public async Task Prepare_with_newer_run_epoch_after_commit_prepares_afresh()
    {
        var participant = new RecordingSagaParticipant();
        var (grain, state, _) = CreateGrain([participant]);
        await grain.PrepareAsync(Request() with { RunEpoch = 100 });
        await grain.CommitAsync(Request() with { RunEpoch = 100 });

        var response = await grain.PrepareAsync(Request() with { RunEpoch = 200 });

        Assert.That(response.Phase, Is.EqualTo(SagaPhase.Prepared));
        Assert.That(participant.PrepareCount, Is.EqualTo(2));
        Assert.That(state.State.RunEpoch, Is.EqualTo(200));

        await grain.CommitAsync(Request() with { RunEpoch = 200 });
        Assert.That(participant.CommitCount, Is.EqualTo(2), "the new run's commit must be applied");
    }

    [TestCase(100)]
    [TestCase(0)]
    public async Task Prepare_with_same_or_unknown_run_epoch_reattaches(long retryEpoch)
    {
        var participant = new RecordingSagaParticipant();
        var (grain, _, _) = CreateGrain([participant]);
        await grain.PrepareAsync(Request() with { RunEpoch = 100 });
        await grain.CommitAsync(Request() with { RunEpoch = 100 });

        var response = await grain.PrepareAsync(Request() with { RunEpoch = retryEpoch });

        Assert.That(response.Phase, Is.EqualTo(SagaPhase.Committed));
        Assert.That(participant.PrepareCount, Is.EqualTo(1));
    }

    [Test]
    public async Task Prepare_with_newer_run_epoch_does_not_reset_a_prepared_run()
    {
        var participant = new RecordingSagaParticipant();
        var (grain, state, _) = CreateGrain([participant]);
        await grain.PrepareAsync(Request() with { RunEpoch = 100 });

        var response = await grain.PrepareAsync(Request() with { RunEpoch = 200 });

        Assert.That(response.Phase, Is.EqualTo(SagaPhase.Prepared));
        Assert.That(participant.PrepareCount, Is.EqualTo(1));
        Assert.That(state.State.RunEpoch, Is.EqualTo(100));
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task Decision_from_another_run_epoch_is_not_applied(bool commit)
    {
        var participant = new RecordingSagaParticipant();
        var (grain, state, _) = CreateGrain([participant]);
        await grain.PrepareAsync(Request() with { RunEpoch = 100 });

        var response = commit
            ? await grain.CommitAsync(Request() with { RunEpoch = 50 })
            : await grain.AbortAsync(Request() with { RunEpoch = 50 });

        Assert.That(response.Phase, Is.EqualTo(SagaPhase.Prepared));
        Assert.That(state.State.Phase, Is.EqualTo(SagaPhase.Prepared));
        Assert.That(participant.CommitCount, Is.EqualTo(0));
        Assert.That(participant.AbortCount, Is.EqualTo(0));
    }
}
