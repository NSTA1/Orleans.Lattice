using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.Storage;

/// <summary>
/// The per-silo estate load governor (epic #6907, item #6910): the gate every
/// consumer of background estate work asks, the input the storage-pressure
/// signals feed, and the timer that keeps idle targets current. Time is fully
/// virtual: nothing here reads the wall clock.
/// </summary>
[TestFixture]
public sealed partial class EstateLoadGovernorTests
{
    private static readonly TimeSpan Recovery = LatticeOptions.DefaultEstateLoadSheddingRecoveryWindow;
    private static readonly TimeSpan MaxDeferral = LatticeOptions.DefaultEstateLoadSheddingMaxDeferral;
    private static readonly TimeSpan Window = EstateLoadTargetMachine.WindowLength;

    private static readonly StorageTargetKey AccountA = Account("a");
    private static readonly StorageTargetKey AccountB = Account("b");

    private static StorageTargetKey Account(string name)
    {
        Assert.That(StorageTargetKey.TryForAccount(name + ".table.core.windows.net", out var key), Is.True);
        return key;
    }

    [Test]
    public void TryAdmit_admits_when_no_target_has_tripped()
    {
        using var h = new Harness();

        var admission = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null);

        Assert.Multiple(() =>
        {
            Assert.That(admission.Decision, Is.EqualTo(EstateAdmissionDecision.Admit));
            Assert.That(admission.MayRun, Is.True);
            Assert.That(admission.DeferredSince, Is.Null);
            Assert.That(admission.Ticket, Is.Zero);
        });
    }

    [Test]
    public void TryAdmit_defers_work_on_a_shedding_target_and_stamps_the_first_deferral()
    {
        using var h = new Harness();
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, "3 of 120 requests throttled");
        h.Time.Advance(TimeSpan.FromSeconds(1));

        var admission = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null);

        Assert.Multiple(() =>
        {
            Assert.That(admission.Decision, Is.EqualTo(EstateAdmissionDecision.Defer));
            Assert.That(admission.MayRun, Is.False);
            Assert.That(admission.DeferredSince, Is.EqualTo(h.Time.GetUtcNow()),
                "the gate stamps the first deferral itself, so a consumer needs no clock");
        });
    }

    [Test]
    public void TryAdmit_keeps_the_original_stamp_on_a_repeat_deferral()
    {
        using var h = new Harness();
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        var first = h.Governor.TryAdmit(EstateWorkKind.CoverageLagDrive, AccountA, null);
        h.Time.Advance(TimeSpan.FromSeconds(3));

        var again = h.Governor.TryAdmit(EstateWorkKind.CoverageLagDrive, AccountA, first.DeferredSince);

        Assert.Multiple(() =>
        {
            Assert.That(again.Decision, Is.EqualTo(EstateAdmissionDecision.Defer));
            Assert.That(again.DeferredSince, Is.EqualTo(first.DeferredSince));
        });
    }

    [Test]
    public void Items_deferred_at_the_same_instant_get_distinct_stamps()
    {
        using var h = new Harness();
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);

        var stamps = Enumerable.Range(0, 5)
            .Select(_ => h.Governor.TryAdmit(EstateWorkKind.CoverageLagDrive, AccountA, null).DeferredSince)
            .ToList();

        Assert.That(stamps, Is.Unique, "distinct stamps keep same-instant deferrals distinct contenders for the trickle token");
    }

    [Test]
    public void Shedding_on_one_account_does_not_defer_work_on_another()
    {
        using var h = new Harness();
        h.Governor.ReportTrip(AccountA, EstateLoadCause.StorageStall, "slowest call 14 s");

        Assert.Multiple(() =>
        {
            Assert.That(h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountB, null).Decision, Is.EqualTo(EstateAdmissionDecision.Admit),
                "load shedding is scoped per storage account");
            Assert.That(h.Governor.GetState(AccountB), Is.EqualTo(EstateLoadState.Normal));
            Assert.That(h.Governor.GetState(AccountA), Is.EqualTo(EstateLoadState.Shedding));
        });
    }

    [Test]
    public void Work_touching_several_targets_defers_if_any_one_of_them_sheds()
    {
        using var h = new Harness();
        h.Governor.ReportTrip(AccountB, EstateLoadCause.WalSaturation, null);

        var admission = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, [AccountA, AccountB], null);

        Assert.That(admission.Decision, Is.EqualTo(EstateAdmissionDecision.Defer));
    }

    [Test]
    public void Empty_and_duplicate_targets_are_ignored()
    {
        using var h = new Harness();
        h.Governor.ReportTrip(AccountB, EstateLoadCause.WalSaturation, null);

        Assert.Multiple(() =>
        {
            Assert.That(h.Governor.TryAdmit(EstateWorkKind.WalGcPass, [default, AccountA, AccountA], null).Decision,
                Is.EqualTo(EstateAdmissionDecision.Admit));
            Assert.That(h.Governor.TryAdmit(EstateWorkKind.WalGcPass, ReadOnlySpan<StorageTargetKey>.Empty, null).Decision,
                Is.EqualTo(EstateAdmissionDecision.Admit));
            Assert.That(h.Governor.TryAdmit(EstateWorkKind.WalGcPass, default(StorageTargetKey), null).Decision,
                Is.EqualTo(EstateAdmissionDecision.Admit));
        });
    }

    [Test]
    public void A_disabled_governor_admits_everything_and_ignores_trips()
    {
        using var h = new Harness(o => o.EstateLoadSheddingEnabled = false);

        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);

        Assert.Multiple(() =>
        {
            Assert.That(h.Governor.IsEnabled, Is.False);
            Assert.That(h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null).Decision, Is.EqualTo(EstateAdmissionDecision.Admit));
            Assert.That(h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, h.Time.GetUtcNow() - MaxDeferral).Decision,
                Is.EqualTo(EstateAdmissionDecision.Admit), "disabled means always Admit, never Overdue");
            Assert.That(h.Governor.GetState(AccountA), Is.EqualTo(EstateLoadState.Normal));
            Assert.That(h.Governor.IsAnyTargetShedding, Is.False);
            Assert.That(h.Time.TimersCreated, Is.Zero, "a disabled governor arms no window timer");
        });
    }

    [TestCase((int)EstateLoadCause.Recovered)]
    [TestCase((int)EstateLoadCause.Released)]
    public void ReportTrip_rejects_a_cause_that_is_not_an_input(int cause)
    {
        using var h = new Harness();

        Assert.Throws<ArgumentOutOfRangeException>(() => h.Governor.ReportTrip(AccountA, (EstateLoadCause)cause, null));
    }

    [Test]
    public void GetState_and_IsAnyTargetShedding_follow_the_target_through_an_episode()
    {
        using var h = new Harness();
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        var shedding = (h.Governor.GetState(AccountA), h.Governor.IsAnyTargetShedding);

        h.Time.Advance(Recovery);
        var resuming = (h.Governor.GetState(AccountA), h.Governor.IsAnyTargetShedding);

        h.Time.Advance(Window);
        var normal = (h.Governor.GetState(AccountA), h.Governor.IsAnyTargetShedding);

        Assert.Multiple(() =>
        {
            Assert.That(shedding, Is.EqualTo((EstateLoadState.Shedding, true)));
            Assert.That(resuming, Is.EqualTo((EstateLoadState.Resuming, false)),
                "a resuming target is not shedding: only Shedding caps the GC share");
            Assert.That(normal, Is.EqualTo((EstateLoadState.Normal, false)));
            Assert.That(h.Governor.NonNormalTargetCount, Is.Zero);
        });
    }

    [Test]
    public void The_window_timer_moves_an_idle_target_through_recovery_and_release()
    {
        using var h = new Harness();
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);

        h.Time.Advance(Recovery - Window);
        var beforeRecovery = h.Governor.GetState(AccountA);
        h.Time.Advance(Window);
        var recovered = h.Governor.GetState(AccountA);
        h.Time.Advance(Window);

        Assert.Multiple(() =>
        {
            Assert.That(beforeRecovery, Is.EqualTo(EstateLoadState.Shedding));
            Assert.That(recovered, Is.EqualTo(EstateLoadState.Resuming));
            Assert.That(h.Governor.GetState(AccountA), Is.EqualTo(EstateLoadState.Normal),
                "with nothing asking, the timer still releases the target");
        });
    }

    [Test]
    public void Deferred_work_resumes_in_paced_batches_never_all_at_once()
    {
        using var h = new Harness();
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        var pending = Enumerable.Range(0, 10)
            .Select(_ => h.Governor.TryAdmit(EstateWorkKind.CoverageLagDrive, AccountA, null).DeferredSince)
            .ToList();
        h.Time.Advance(Recovery);
        Assert.That(h.Governor.GetState(AccountA), Is.EqualTo(EstateLoadState.Resuming));

        var perWindow = new List<int>();
        while (pending.Count > 0 && perWindow.Count < 10)
        {
            var released = 0;
            foreach (var stamp in pending.ToList())
            {
                if (h.Governor.TryAdmit(EstateWorkKind.CoverageLagDrive, AccountA, stamp).MayRun)
                {
                    pending.Remove(stamp);
                    released++;
                }
            }

            perWindow.Add(released);
            h.Time.Advance(Window);
        }

        Assert.Multiple(() =>
        {
            Assert.That(perWindow, Is.EqualTo(new[] { 4, 6 }),
                "the first window releases the initial batch; the doubled batch then covers the residue");
            Assert.That(h.Governor.GetState(AccountA), Is.EqualTo(EstateLoadState.Normal));
        });
    }

    [Test]
    public void A_trip_during_the_paced_release_sheds_again_at_once()
    {
        using var h = new Harness();
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        h.Time.Advance(Recovery);

        h.Governor.ReportTrip(AccountA, EstateLoadCause.BackgroundStall, "census timed out");

        Assert.Multiple(() =>
        {
            Assert.That(h.Governor.GetState(AccountA), Is.EqualTo(EstateLoadState.Shedding));
            Assert.That(h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null).Decision,
                Is.EqualTo(EstateAdmissionDecision.Defer));
        });
    }

    [Test]
    public void ReportClean_evaluates_recovery_at_the_inputs_cadence()
    {
        using var h = new Harness();
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        h.Governor.Dispose();
        h.Time.Advance(Recovery);
        Assert.That(h.Governor.GetState(AccountA), Is.EqualTo(EstateLoadState.Shedding),
            "with the window timer stopped nothing has evaluated the target yet");

        h.Governor.ReportClean(AccountA);

        Assert.That(h.Governor.GetState(AccountA), Is.EqualTo(EstateLoadState.Resuming));
    }

    [Test]
    public void ReportClean_on_a_target_that_never_tripped_creates_no_state()
    {
        using var h = new Harness();
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);

        h.Governor.ReportClean(AccountB);
        h.Governor.ReportClean(default);

        Assert.Multiple(() =>
        {
            Assert.That(h.Governor.GetState(AccountB), Is.EqualTo(EstateLoadState.Normal));
            Assert.That(h.Governor.NonNormalTargetCount, Is.EqualTo(1));
        });
    }

    [Test]
    public void The_governor_reads_its_options_from_the_default_named_options()
    {
        var monitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        monitor.Get(Options.DefaultName).Returns(new LatticeOptions { EstateLoadSheddingEnabled = false });
        using var governor = new EstateLoadGovernor(monitor, new Logger<EstateLoadGovernor>(new RecordingLoggerFactory()), new VirtualTimeProvider());

        Assert.That(governor.IsEnabled, Is.False);
    }

    /// <summary>One governor on a virtual clock, with its log captured.</summary>
    private sealed class Harness : IDisposable
    {
        public Harness(Action<LatticeOptions>? configure = null)
        {
            var options = new LatticeOptions();
            configure?.Invoke(options);
            Time = new VirtualTimeProvider();
            Logs = new RecordingLoggerFactory();
            Governor = new EstateLoadGovernor(options, new Logger<EstateLoadGovernor>(Logs), Time);
        }

        public VirtualTimeProvider Time { get; }

        public RecordingLoggerFactory Logs { get; }

        public EstateLoadGovernor Governor { get; }

        public void Dispose() => Governor.Dispose();
    }
}
