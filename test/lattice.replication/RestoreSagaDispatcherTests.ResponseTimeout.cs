using NSubstitute;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Replication.Tests.Fakes;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// Coverage of coordinator calls that miss their response deadline (#6679). The
/// retire of a stale verdict is a non-interleaved coordinator turn that writes
/// storage, so under load it can outlast the caller's response timeout while it
/// still lands. Begin, retire and the status read are idempotent, so the
/// dispatcher resumes across such a timeout instead of failing the restore, and
/// a cancel still stops the wait.
/// </summary>
public partial class RestoreSagaDispatcherTests
{
    /// <summary>
    /// A coordinator holding an aborted verdict from an earlier run, whose drive
    /// commits a fresh run. <see cref="Recorded"/> is the verdict the stub reports.
    /// </summary>
    private sealed class StaleVerdictCoordinator
    {
        public CrossClusterSagaOutcome? Recorded { get; set; } = CrossClusterSagaOutcome.Aborted;

        public StaleVerdictCoordinator(ICrossClusterSagaCoordinatorGrain coordinator)
        {
            coordinator.BeginAsync(
                    Arg.Any<List<string>>(), Arg.Any<string>(), Arg.Any<string>(), Arg.Any<string>(),
                    Arg.Any<string?>())
                .Returns(_ => Task.FromResult(Status()));
            coordinator.DriveAsync().Returns(_ =>
            {
                Recorded = CrossClusterSagaOutcome.Committed;
                return Task.CompletedTask;
            });
            coordinator.GetStatusAsync().Returns(_ => Task.FromResult(Status()));
        }

        public bool Retire()
        {
            var retired = Recorded is not null;
            Recorded = null;
            return retired;
        }

        private CrossClusterSagaStatus Status() =>
            Recorded is { } done ? SagaCoordinatorStub.Completed(done) : SagaCoordinatorStub.Preparing;
    }

    private static readonly TimeoutException ResponseTimeout =
        new("Response did not arrive on time in 00:00:30 for RetireCompletedAsync()");

    [Test]
    public async Task A_retire_that_times_out_after_landing_restores_again()
    {
        var h = CreateHarness();
        RegistryReporting(h, () => null);
        var saga = new StaleVerdictCoordinator(h.Coordinator);
        h.Coordinator.RetireCompletedAsync().Returns(_ =>
        {
            saga.Retire();
            return Task.FromException<bool>(ResponseTimeout);
        });

        var result = await RestoreAsync(h);

        Assert.That(result, Is.Not.Null);
        await h.Coordinator.Received(1).RetireCompletedAsync();
        await h.Coordinator.Received(1).DriveAsync();
    }

    [Test]
    public async Task A_retire_that_times_out_before_landing_is_issued_again()
    {
        var h = CreateHarness();
        RegistryReporting(h, () => null);
        var saga = new StaleVerdictCoordinator(h.Coordinator);
        var calls = 0;
        h.Coordinator.RetireCompletedAsync().Returns(_ => ++calls == 1
            ? Task.FromException<bool>(ResponseTimeout)
            : Task.FromResult(saga.Retire()));

        var result = await RestoreAsync(h);

        Assert.That(result, Is.Not.Null);
        await h.Coordinator.Received(2).RetireCompletedAsync();
        await h.Coordinator.Received(1).DriveAsync();
    }

    [Test]
    public async Task A_retry_that_finds_the_retire_already_landed_restores_again()
    {
        var h = CreateHarness();
        RegistryReporting(h, () => null);
        var saga = new StaleVerdictCoordinator(h.Coordinator);
        var calls = 0;
        h.Coordinator.GetStatusAsync().Returns(_ => calls == 1
            ? Task.FromException<CrossClusterSagaStatus>(ResponseTimeout)
            : Task.FromResult(saga.Recorded is { } done
                ? SagaCoordinatorStub.Completed(done)
                : SagaCoordinatorStub.Preparing));
        h.Coordinator.RetireCompletedAsync().Returns(_ =>
        {
            calls++;
            var retired = saga.Retire();
            return calls == 1 ? Task.FromException<bool>(ResponseTimeout) : Task.FromResult(retired);
        });

        var result = await RestoreAsync(h);

        Assert.That(result, Is.Not.Null, "a no-op retry after a landed retire is read as retired");
        await h.Coordinator.Received(2).RetireCompletedAsync();
        await h.Coordinator.Received(1).DriveAsync();
    }

    [Test]
    public void Cancelling_while_a_retire_keeps_timing_out_stops_the_restore()
    {
        var h = CreateHarness();
        RegistryReporting(h, () => null);
        _ = new StaleVerdictCoordinator(h.Coordinator);
        using var cts = new CancellationTokenSource();
        var calls = 0;
        h.Coordinator.RetireCompletedAsync().Returns(_ =>
        {
            if (++calls == 3)
            {
                cts.Cancel();
            }

            return Task.FromException<bool>(ResponseTimeout);
        });

        Assert.That(
            async () => await h.Dispatcher.TryDispatchAsync(ReplicatedRequest(), cts.Token),
            Throws.InstanceOf<OperationCanceledException>());
        Assert.That(calls, Is.EqualTo(3));
    }

    [Test]
    public async Task A_begin_and_a_status_read_that_time_out_are_retried()
    {
        var h = CreateHarness();
        RegistryReporting(h, () => null);
        CrossClusterSagaOutcome? recorded = null;
        var begins = 0;
        var reads = 0;
        h.Coordinator.BeginAsync(
                Arg.Any<List<string>>(), Arg.Any<string>(), Arg.Any<string>(), Arg.Any<string>(),
                Arg.Any<string?>())
            .Returns(_ => ++begins == 1
                ? Task.FromException<CrossClusterSagaStatus>(ResponseTimeout)
                : Task.FromResult(SagaCoordinatorStub.Preparing));
        h.Coordinator.DriveAsync().Returns(_ =>
        {
            recorded = CrossClusterSagaOutcome.Committed;
            return Task.CompletedTask;
        });
        h.Coordinator.GetStatusAsync().Returns(_ => ++reads == 1
            ? Task.FromException<CrossClusterSagaStatus>(ResponseTimeout)
            : Task.FromResult(recorded is { } done
                ? SagaCoordinatorStub.Completed(done)
                : SagaCoordinatorStub.Preparing));

        var result = await RestoreAsync(h);

        Assert.That(result, Is.Not.Null);
        Assert.Multiple(() =>
        {
            Assert.That(begins, Is.EqualTo(2));
            Assert.That(reads, Is.EqualTo(2));
        });
    }
}
