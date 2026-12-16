using NSubstitute;
using Orleans.Lattice.Operations;

namespace Orleans.Lattice.Schema.Tests;

/// <summary>
/// Issue #4123: <see cref="SchemaRemediationDriver"/> drives an accepted remediation
/// from outside its grain, one slice per call, reporting each slice's phase, values
/// processed and phase total, and turning a cancellation into a cancel of the
/// remediation it follows. Driven against substitutes, with no timing dependence.
/// </summary>
[TestFixture]
public sealed class SchemaRemediationDriverTests
{
    private const string OperationId = "op-drive";

    private static LatticeSchemaRemediationReport InFlight(LatticeSchemaRemediationPhase phase, int scanned) =>
        LatticeSchemaRemediationReport.InFlight(phase, scanned, "t/remediated/x", OperationId);

    private static SchemaRemediationSlice Slice(LatticeSchemaRemediationPhase phase, int scanned, int? total) =>
        new(InFlight(phase, scanned), total);

    private static readonly LatticeSchemaRemediationReport Done =
        LatticeSchemaRemediationReport.Completed(5, "t/remediated/x", OperationId);

    private sealed class RecordingProgress : ILatticeOperationProgress
    {
        public List<(string Phase, long Completed, long? Total, string? Unit)> Reports { get; } = [];

        public Func<bool> Refuse { get; set; } = () => false;

        public ValueTask ReportAsync(string phase, long completedUnits = 0, long? totalUnits = null, string? unitName = null)
        {
            if (Refuse())
            {
                throw new OperationCanceledException();
            }

            Reports.Add((phase, completedUnits, totalUnits, unitName));
            return ValueTask.CompletedTask;
        }
    }

    [Test]
    public async Task DriveAsync_reports_each_slice_phase_values_and_total_until_terminal()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        grain.RunSliceAsync(OperationId).Returns(
            Slice(LatticeSchemaRemediationPhase.DryRun, 2, null),
            Slice(LatticeSchemaRemediationPhase.Build, 0, 5),
            Slice(LatticeSchemaRemediationPhase.Build, 4, 5),
            Slice(LatticeSchemaRemediationPhase.Cutover, 5, null),
            new SchemaRemediationSlice(Done, null));
        var progress = new RecordingProgress();

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.DryRun, 0), progress, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(report, Is.EqualTo(Done));
            Assert.That(progress.Reports, Is.EqualTo(new (string, long, long?, string?)[]
            {
                (SchemaOperationPhases.DryRun, 0, null, SchemaOperationPhases.ValuesUnit),
                (SchemaOperationPhases.DryRun, 2, null, SchemaOperationPhases.ValuesUnit),
                (SchemaOperationPhases.Build, 0, 5, SchemaOperationPhases.ValuesUnit),
                (SchemaOperationPhases.Build, 4, 5, SchemaOperationPhases.ValuesUnit),
                (SchemaOperationPhases.Cutover, 0, null, null),
            }));
        });
    }

    [Test]
    public async Task DriveAsync_of_an_already_terminal_report_runs_no_slice()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        var progress = new RecordingProgress();

        var report = await SchemaRemediationDriver.DriveAsync(grain, Done, progress, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(report, Is.EqualTo(Done));
            Assert.That(progress.Reports, Is.Empty);
        });
        await grain.DidNotReceive().RunSliceAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_turns_a_cancellation_into_a_cancel_of_the_followed_remediation()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        var cancelled = LatticeSchemaRemediationReport.Cancelled(2, OperationId);
        grain.CancelAsync(OperationId).Returns(cancelled);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 2), progress: null, cts.Token);

        Assert.That(report, Is.EqualTo(cancelled));
        await grain.Received(1).CancelAsync(OperationId);
        await grain.DidNotReceive().RunSliceAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_drives_on_to_completion_when_cutover_declines_the_cancel()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        grain.CancelAsync(OperationId).Returns(InFlight(LatticeSchemaRemediationPhase.Cutover, 5));
        grain.RunSliceAsync(OperationId).Returns(new SchemaRemediationSlice(Done, null));
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Cutover, 5), progress: null, cts.Token);

        Assert.That(report.Succeeded, Is.True);
        await grain.Received(1).CancelAsync(OperationId);
        await grain.Received(1).RunSliceAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_still_cancels_the_remediation_when_the_sink_refuses_reports_after_cancellation()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        using var cts = new CancellationTokenSource();
        var slices = 0;
        grain.RunSliceAsync(OperationId).Returns(_ =>
        {
            // The first slice is where cancellation lands; any further slice ends
            // the run, so a driver that ignored the request fails on the report
            // rather than looping.
            cts.Cancel();
            return ++slices == 1 ? Slice(LatticeSchemaRemediationPhase.Build, 3, 5) : new SchemaRemediationSlice(Done, null);
        });
        var cancelled = LatticeSchemaRemediationReport.Cancelled(3, OperationId);
        grain.CancelAsync(OperationId).Returns(cancelled);
        var progress = new RecordingProgress { Refuse = () => cts.IsCancellationRequested };

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 0), progress, cts.Token);

        Assert.That(report, Is.EqualTo(cancelled), "the sink's refusal must not abandon the remediation mid-phase");
        await grain.Received(1).RunSliceAsync(OperationId);
        await grain.Received(1).CancelAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_retries_a_slice_that_outran_the_call_timeout_and_drives_on_to_completion()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        var calls = 0;
        grain.RunSliceAsync(OperationId).Returns(_ => ++calls switch
        {
            1 => Slice(LatticeSchemaRemediationPhase.Build, 2, 5),
            2 => throw new TimeoutException("Response did not arrive on time in 00:00:30"),
            3 => Slice(LatticeSchemaRemediationPhase.Build, 4, 5),
            _ => new SchemaRemediationSlice(Done, null),
        });
        var progress = new RecordingProgress();

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 0), progress, CancellationToken.None, NoBackoff);

        Assert.Multiple(() =>
        {
            Assert.That(report, Is.EqualTo(Done), "a slow slice must not end the operation");
            Assert.That(progress.Reports.Select(r => r.Completed), Is.EqualTo(new long[] { 0, 2, 4 }));
        });
        await grain.Received(4).RunSliceAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_retries_a_slice_cancelled_by_a_deadline_it_does_not_own()
    {
        // Issue #6675: a destination activation cancelled under brownout surfaced from
        // the Build slice as a TaskCanceledException and failed the operation.
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        var calls = 0;
        grain.RunSliceAsync(OperationId).Returns(_ => ++calls switch
        {
            1 => throw new TaskCanceledException("A task was canceled."),
            2 => Slice(LatticeSchemaRemediationPhase.Build, 4, 5),
            _ => new SchemaRemediationSlice(Done, null),
        });

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 2), progress: null, CancellationToken.None, NoBackoff);

        Assert.That(report, Is.EqualTo(Done), "a deadline cancellation must not end the operation");
        await grain.Received(3).RunSliceAsync(OperationId);
    }

    [Test]
    public void IsSliceDeadline_does_not_retry_a_cancellation_the_driver_itself_requested()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        Assert.Multiple(() =>
        {
            Assert.That(SchemaRemediationDriver.IsSliceDeadline(new TaskCanceledException(), CancellationToken.None), Is.True);
            Assert.That(SchemaRemediationDriver.IsSliceDeadline(new TimeoutException(), cts.Token), Is.True);
            Assert.That(SchemaRemediationDriver.IsSliceDeadline(new OperationCanceledException(), cts.Token), Is.False);
            Assert.That(SchemaRemediationDriver.IsSliceDeadline(new InvalidOperationException(), CancellationToken.None), Is.False);
        });
    }

    [Test]
    public async Task DriveAsync_fails_with_the_cause_once_the_bounded_consecutive_timeouts_are_exhausted()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        grain.RunSliceAsync(OperationId).Returns<SchemaRemediationSlice>(
            _ => throw new TimeoutException("Response did not arrive on time"));

        var thrown = Assert.ThrowsAsync<TimeoutException>(async () => await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 0), progress: null, CancellationToken.None, NoBackoff));

        Assert.Multiple(() =>
        {
            Assert.That(thrown!.Message, Does.Contain($"{SchemaRemediationDriver.MaxConsecutiveSliceTimeouts} consecutive times"));
            Assert.That(thrown.Message, Does.Contain("Response did not arrive on time"));
            Assert.That(thrown.InnerException, Is.TypeOf<TimeoutException>());
        });
        await grain.Received(SchemaRemediationDriver.MaxConsecutiveSliceTimeouts).RunSliceAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_resets_the_timeout_count_after_a_slice_completes()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        var limit = SchemaRemediationDriver.MaxConsecutiveSliceTimeouts;
        var calls = 0;
        grain.RunSliceAsync(OperationId).Returns(_ =>
        {
            calls++;
            if (calls == limit)
            {
                return Slice(LatticeSchemaRemediationPhase.Build, 3, 5);
            }

            if (calls < 2 * limit)
            {
                throw new TimeoutException("slow");
            }

            return new SchemaRemediationSlice(Done, null);
        });

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 0), progress: null, CancellationToken.None, NoBackoff);

        Assert.That(report, Is.EqualTo(Done), "timeouts separated by a completed slice are not consecutive");
        await grain.Received(2 * limit).RunSliceAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_keeps_retrying_timed_out_slices_while_the_status_shows_progress()
    {
        // Issue #6377: under saturated storage every call can outrun its timeout while
        // the slices behind them still land progress.
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        var timeouts = 3 * SchemaRemediationDriver.MaxConsecutiveSliceTimeouts;
        var calls = 0;
        grain.RunSliceAsync(OperationId).Returns(_ => ++calls <= timeouts
            ? throw new TimeoutException("slow")
            : new SchemaRemediationSlice(Done, null));
        var scanned = 0;
        grain.GetStatusAsync().Returns(_ => InFlight(LatticeSchemaRemediationPhase.Build, ++scanned));
        var progress = new RecordingProgress();

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 0), progress, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(report, Is.EqualTo(Done), "timeouts with progress between them are not a stall");
            Assert.That(progress.Reports.Select(r => r.Completed), Is.EqualTo(Enumerable.Range(0, timeouts + 1).Select(i => (long)i).ToArray()));
        });
        await grain.Received(timeouts + 1).RunSliceAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_still_fails_when_the_status_shows_no_progress_between_timeouts()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        grain.RunSliceAsync(OperationId).Returns<SchemaRemediationSlice>(_ => throw new TimeoutException("slow"));
        grain.GetStatusAsync().Returns(InFlight(LatticeSchemaRemediationPhase.Build, 3));

        Assert.ThrowsAsync<TimeoutException>(async () => await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 3), progress: null, CancellationToken.None, NoBackoff));
        await grain.Received(SchemaRemediationDriver.MaxConsecutiveSliceTimeouts).RunSliceAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_returns_the_terminal_status_read_after_a_timed_out_slice()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        grain.RunSliceAsync(OperationId).Returns<SchemaRemediationSlice>(_ => throw new TimeoutException("slow"));
        grain.GetStatusAsync().Returns(Done);

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 0), progress: null, CancellationToken.None);

        Assert.That(report, Is.EqualTo(Done));
        await grain.Received(1).RunSliceAsync(OperationId);
    }

    private static readonly IReadOnlyList<TimeSpan> NoBackoff = [TimeSpan.Zero];

    [Test]
    public async Task DriveAsync_backs_off_and_reruns_a_slice_refused_by_saturation_until_completion()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        var calls = 0;
        grain.RunSliceAsync(OperationId).Returns(_ => ++calls switch
        {
            1 => Slice(LatticeSchemaRemediationPhase.Build, 2, 5),
            2 => throw new LatticeSaturatedException("WAL admission call budget exhausted", "t"),
            3 => throw new InvalidOperationException(
                "slice failed", new Exception("Status: 503 (The WAL saturation signal short-circuited the call)")),
            4 => Slice(LatticeSchemaRemediationPhase.Build, 4, 5),
            _ => new SchemaRemediationSlice(Done, null),
        });
        var progress = new RecordingProgress();

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 0), progress, CancellationToken.None, NoBackoff);

        Assert.Multiple(() =>
        {
            Assert.That(report, Is.EqualTo(Done), "a saturated slice must not end the operation");
            Assert.That(progress.Reports.Select(r => r.Completed), Is.EqualTo(new long[] { 0, 2, 4 }));
        });
        await grain.Received(5).RunSliceAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_waits_out_a_cutover_deferred_to_a_bootstrap_copy_past_the_saturation_budget()
    {
        // Issue #6490: the cutover defers while a replication bootstrap copy holds the
        // tree. The copy cuts over on its own schedule, so the wait is not bounded by
        // the saturation budget and is reported once as waiting for an alias operation.
        var deferrals = SchemaRemediationDriver.MaxConsecutiveSliceSaturations + 2;
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        var calls = 0;
        grain.RunSliceAsync(OperationId).Returns(_ => ++calls <= deferrals
            ? throw new LatticeAliasOperationInProgressException("t", "resize:bootstrap")
            : new SchemaRemediationSlice(Done, null));
        var progress = new RecordingProgress();

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Cutover, 5), progress, CancellationToken.None, NoBackoff);

        Assert.Multiple(() =>
        {
            Assert.That(report, Is.EqualTo(Done), "a deferred cutover must not end the operation");
            Assert.That(
                progress.Reports.Count(r => r.Phase == SchemaOperationPhases.WaitingForAliasOperation),
                Is.EqualTo(1),
                "the wait is reported once");
        });
        await grain.Received(deferrals + 1).RunSliceAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_rethrows_the_saturation_once_the_bounded_consecutive_refusals_are_exhausted()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        var refusal = new LatticeSaturatedException("WAL admission call budget exhausted", "t");
        grain.RunSliceAsync(OperationId).Returns<SchemaRemediationSlice>(_ => throw refusal);

        var thrown = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 0), progress: null, CancellationToken.None, NoBackoff));

        Assert.That(thrown, Is.SameAs(refusal));
        await grain.Received(SchemaRemediationDriver.MaxConsecutiveSliceSaturations).RunSliceAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_reruns_a_build_slice_whose_destination_write_hit_a_wal_offset_overlap()
    {
        // Issue #6342: the WAL overlap guard refused a destination append because an
        // offset was reissued beneath a batch still in motion. The guard is correct and
        // the slice banked its cursor; its writes are idempotent, so re-run it.
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        var calls = 0;
        grain.RunSliceAsync(OperationId).Returns(_ => ++calls switch
        {
            1 => throw new InvalidOperationException(
                "Append batch for 't/remediated/x/0' covering offsets 21..23 overlaps the batch starting at offset 22 "
                + "(in motion on this instance); a WAL offset must not be written twice."),
            2 => throw new Exception(
                "slice failed",
                new InvalidOperationException("Append batch for 't/remediated/x/0' overlaps an existing entry: offset 3 is already persisted.")),
            _ => new SchemaRemediationSlice(Done, null),
        });

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 0), progress: null, CancellationToken.None, NoBackoff);

        Assert.That(report, Is.EqualTo(Done), "a WAL offset overlap must not end the operation");
        await grain.Received(3).RunSliceAsync(OperationId);
    }

    [Test]
    public void DriveAsync_rethrows_the_wal_offset_overlap_once_the_bounded_consecutive_overlaps_are_exhausted()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        var overlap = new InvalidOperationException(
            "Append batch for 't/remediated/x/0' covering offsets 0..1 overlaps the batch starting at offset 1 "
            + "(already written); a WAL offset must not be written twice.");
        grain.RunSliceAsync(OperationId).Returns<SchemaRemediationSlice>(_ => throw overlap);

        var thrown = Assert.ThrowsAsync<InvalidOperationException>(async () => await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 0), progress: null, CancellationToken.None, NoBackoff));

        Assert.That(thrown, Is.SameAs(overlap));
        _ = grain.Received(SchemaRemediationDriver.MaxConsecutiveSliceOverlaps).RunSliceAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_does_not_retry_a_slice_fault_that_is_not_saturation()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        grain.RunSliceAsync(OperationId).Returns<SchemaRemediationSlice>(
            _ => throw new InvalidOperationException("schema mismatch"));

        Assert.ThrowsAsync<InvalidOperationException>(async () => await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 0), progress: null, CancellationToken.None, NoBackoff));
        await grain.Received(1).RunSliceAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_cancels_the_remediation_when_cancelled_during_a_saturation_backoff()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        using var cts = new CancellationTokenSource();
        grain.RunSliceAsync(OperationId).Returns<SchemaRemediationSlice>(_ =>
        {
            cts.Cancel();
            throw new LatticeSaturatedException("saturated", "t");
        });
        var cancelled = LatticeSchemaRemediationReport.Cancelled(0, OperationId);
        grain.CancelAsync(OperationId).Returns(cancelled);

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 0), progress: null, cts.Token, [TimeSpan.FromMinutes(5)]);

        Assert.That(report, Is.EqualTo(cancelled));
        await grain.Received(1).CancelAsync(OperationId);
    }

    [Test]
    public async Task DriveAsync_backs_off_after_a_timed_out_slice_that_made_no_progress()
    {
        // Issue #6331: a slice timing out on a saturated destination WAL was retried at
        // once, so every retry hit the same contention and the run failed. The driver
        // now waits out the backoff first; a cancel landing in that wait proves it.
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        using var cts = new CancellationTokenSource();
        grain.RunSliceAsync(OperationId).Returns<SchemaRemediationSlice>(_ =>
        {
            cts.CancelAfter(TimeSpan.FromMilliseconds(50));
            throw new TimeoutException("Response did not arrive on time");
        });
        grain.GetStatusAsync().Returns(InFlight(LatticeSchemaRemediationPhase.Build, 0));
        var cancelled = LatticeSchemaRemediationReport.Cancelled(0, OperationId);
        grain.CancelAsync(OperationId).Returns(cancelled);

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 0), progress: null, cts.Token, [TimeSpan.FromMinutes(5)]);

        Assert.That(report, Is.EqualTo(cancelled));
        await grain.Received(1).RunSliceAsync(OperationId);
        await grain.Received(1).CancelAsync(OperationId);
    }

    [Test]
    public void DriveAsync_rejects_a_null_grain() =>
        Assert.That(
            async () => await SchemaRemediationDriver.DriveAsync(null!, Done, null, CancellationToken.None),
            Throws.ArgumentNullException);

    [Test]
    public async Task DriveAsync_stops_without_reporting_a_slice_of_another_operations_remediation()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        var followed = InFlight(LatticeSchemaRemediationPhase.Build, 3);
        grain.RunSliceAsync(OperationId).Returns(
            Slice(LatticeSchemaRemediationPhase.Build, 3, 5),
            new SchemaRemediationSlice(
                LatticeSchemaRemediationReport.InFlight(LatticeSchemaRemediationPhase.DryRun, 0, "t/remediated/y", "op-later"),
                null));
        var progress = new RecordingProgress();

        var report = await SchemaRemediationDriver.DriveAsync(grain, followed, progress, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(report, Is.EqualTo(InFlight(LatticeSchemaRemediationPhase.Build, 3)), "the last report of the followed remediation");
            Assert.That(SchemaRemediationDriver.IsSuperseded(report), Is.True);
            Assert.That(progress.Reports.Select(r => r.Phase), Has.None.EqualTo(SchemaOperationPhases.DryRun), "the later remediation's progress is never reported");
        });
        await grain.Received(2).RunSliceAsync(OperationId);
        await grain.DidNotReceive().RunSliceAsync();
    }

    [Test]
    public async Task DriveAsync_stops_when_a_cancel_finds_another_operations_remediation()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        grain.CancelAsync(OperationId).Returns(
            LatticeSchemaRemediationReport.InFlight(LatticeSchemaRemediationPhase.Build, 1, "t/remediated/y", "op-later"));
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.Build, 2), progress: null, cts.Token);

        Assert.That(report, Is.EqualTo(InFlight(LatticeSchemaRemediationPhase.Build, 2)));
        await grain.DidNotReceive().RunSliceAsync(Arg.Any<string>());
    }

    [Test]
    public async Task DriveAsync_reports_the_followed_remediations_terminal_report_the_coordinator_still_holds()
    {
        var grain = Substitute.For<ILatticeSchemaRemediationGrain>();
        var aborted = LatticeSchemaRemediationReport.Aborted(1, "k0", "bad", [], OperationId);
        grain.RunSliceAsync(OperationId).Returns(new SchemaRemediationSlice(aborted, null));

        var report = await SchemaRemediationDriver.DriveAsync(
            grain, InFlight(LatticeSchemaRemediationPhase.DryRun, 0), progress: null, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(report, Is.EqualTo(aborted));
            Assert.That(SchemaRemediationDriver.IsSuperseded(report), Is.False);
        });
    }

    [Test]
    public void RequireTerminal_throws_for_a_superseded_report_and_returns_a_terminal_one()
    {
        Assert.Multiple(() =>
        {
            Assert.That(SchemaRemediationDriver.RequireTerminal(Done), Is.EqualTo(Done));
            Assert.That(
                () => SchemaRemediationDriver.RequireTerminal(InFlight(LatticeSchemaRemediationPhase.Build, 2)),
                Throws.InvalidOperationException.With.Message.Contains($"'{OperationId}'"));
        });
    }

    [TestCase(LatticeSchemaRemediationPhase.DryRun, SchemaOperationPhases.DryRun)]
    [TestCase(LatticeSchemaRemediationPhase.Build, SchemaOperationPhases.Build)]
    [TestCase(LatticeSchemaRemediationPhase.Cutover, SchemaOperationPhases.Cutover)]
    [TestCase(LatticeSchemaRemediationPhase.Completed, "Completed")]
    public void PhaseName_maps_each_phase_to_its_operation_phase(LatticeSchemaRemediationPhase phase, string expected) =>
        Assert.That(SchemaRemediationDriver.PhaseName(phase), Is.EqualTo(expected));
}
