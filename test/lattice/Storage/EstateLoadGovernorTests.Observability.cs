using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.Storage;

/// <summary>
/// What the governor reports: the deferred-work counter and its zero priming,
/// the deferral-age histogram, the transitions counter, the state gauge, the
/// entry and exit logs, and the allocation-free admit path.
/// </summary>
public sealed partial class EstateLoadGovernorTests
{
    [Test]
    [NonParallelizable]
    public void PrimeDeferredWork_records_a_zero_for_every_work_kind_and_disposition()
    {
        var primed = new ConcurrentQueue<(long Value, string? Work, string? Disposition, string? Tenant)>();
        using (MeterListening.StartForInstrument(
                   LatticeMetrics.EstateDeferredWork,
                   l => l.SetMeasurementEventCallback<long>((_, value, tags, _) =>
                       primed.Enqueue((value, Tag(tags, LatticeMetrics.TagEstateWork), Tag(tags, LatticeMetrics.TagEstateDisposition), Tag(tags, LatticeTenantLabel.TagTenant))))))
        {
            EstateLoadGovernor.PrimeDeferredWork();
        }

        var expectedPairs = Enum.GetValues<EstateWorkKind>().Length * Enum.GetValues<EstateDeferralDisposition>().Length;
        Assert.Multiple(() =>
        {
            Assert.That(primed, Has.Count.EqualTo(expectedPairs));
            Assert.That(primed.Select(p => p.Value), Is.All.Zero);
            Assert.That(primed.Select(p => (p.Work, p.Disposition)), Is.Unique);
            Assert.That(primed.Select(p => p.Disposition).Distinct(), Is.EquivalentTo(new[] { "deferred", "overdue", "resumed" }));
            Assert.That(primed.Select(p => p.Tenant), Is.All.EqualTo(LatticeTenantLabel.PlatformTenant));
        });
    }

    [Test]
    [NonParallelizable]
    public void A_deferred_item_is_counted_deferred_once_then_resumed_once_with_its_deferral_age()
    {
        using var h = new Harness();
        var counted = new ConcurrentQueue<string?>();
        var ages = new ConcurrentQueue<double>();
        using var counter = ListenDeferredWork("storage_usage_poll", counted);
        using var histogram = MeterListening.StartForInstrument(
            LatticeMetrics.EstateDeferralAge,
            l => l.SetMeasurementEventCallback<double>((_, value, tags, _) =>
            {
                if (Tag(tags, LatticeMetrics.TagEstateWork) == "storage_usage_poll")
                    ages.Enqueue(value);
            }));
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);

        var stamp = h.Governor.TryAdmit(EstateWorkKind.StorageUsagePoll, AccountA, null).DeferredSince;
        h.Time.Advance(TimeSpan.FromSeconds(10));
        h.Governor.TryAdmit(EstateWorkKind.StorageUsagePoll, AccountA, stamp);
        h.Time.Advance(Recovery);
        var resumed = h.Governor.TryAdmit(EstateWorkKind.StorageUsagePoll, AccountA, stamp);

        Assert.Multiple(() =>
        {
            Assert.That(resumed.Decision, Is.EqualTo(EstateAdmissionDecision.Admit));
            Assert.That(counted, Is.EqualTo(new[] { "deferred", "resumed" }),
                "a repeat deferral of the same item is not counted again");
            Assert.That(ages, Is.EqualTo(new[] { (TimeSpan.FromSeconds(10) + Recovery).TotalSeconds }));
        });
    }

    [Test]
    [NonParallelizable]
    public void Resumed_work_after_the_episode_ended_is_still_counted_resumed()
    {
        using var h = new Harness();
        var counted = new ConcurrentQueue<string?>();
        using var counter = ListenDeferredWork("tombstone_compaction", counted);
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        var stamp = h.Governor.TryAdmit(EstateWorkKind.TombstoneCompaction, AccountA, null).DeferredSince;
        h.Time.Advance(Recovery);
        h.Time.Advance(Window);
        Assert.That(h.Governor.NonNormalTargetCount, Is.Zero);

        h.Governor.TryAdmit(EstateWorkKind.TombstoneCompaction, AccountA, stamp);

        Assert.That(counted, Is.EqualTo(new[] { "deferred", "resumed" }));
    }

    [Test]
    [NonParallelizable]
    public void An_overdue_admission_is_counted_overdue()
    {
        using var h = new Harness(ShedForAnHour);
        var counted = new ConcurrentQueue<string?>();
        using var counter = ListenDeferredWork("hot_shard_split", counted);
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        var stamp = h.Governor.TryAdmit(EstateWorkKind.HotShardSplit, AccountA, null).DeferredSince;
        h.Time.Advance(MaxDeferral);

        using var overdue = h.Governor.TryAdmit(EstateWorkKind.HotShardSplit, AccountA, stamp);

        Assert.That(counted, Is.EqualTo(new[] { "deferred", "overdue" }));
    }

    [Test]
    [NonParallelizable]
    public void Transitions_are_counted_with_state_cause_target_and_the_platform_tenant()
    {
        using var h = new Harness();
        var target = Account("transitions-" + Guid.NewGuid().ToString("N")[..8]);
        var transitions = new ConcurrentQueue<(string? State, string? Cause, string? Tenant)>();
        using var listener = MeterListening.StartForInstrument(
            LatticeMetrics.EstateLoadSheddingTransitions,
            l => l.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                if (value == 1 && Tag(tags, LatticeMetrics.TagEstateTarget) == target.Value)
                    transitions.Enqueue((Tag(tags, LatticeMetrics.TagEstateState), Tag(tags, LatticeMetrics.TagEstateCause), Tag(tags, LatticeTenantLabel.TagTenant)));
            }));

        h.Governor.ReportTrip(target, EstateLoadCause.WalSaturation, null);
        h.Time.Advance(Recovery);
        h.Governor.ReportTrip(target, EstateLoadCause.StorageStall, null);
        h.Time.Advance(Recovery);
        h.Time.Advance(Window);

        Assert.That(transitions, Is.EqualTo(new (string?, string?, string?)[]
        {
            ("shedding", "wal_saturation", LatticeTenantLabel.PlatformTenant),
            ("resuming", "recovered", LatticeTenantLabel.PlatformTenant),
            ("shedding", "storage_stall", LatticeTenantLabel.PlatformTenant),
            ("resuming", "recovered", LatticeTenantLabel.PlatformTenant),
            ("normal", "released", LatticeTenantLabel.PlatformTenant),
        }));
    }

    [Test]
    [NonParallelizable]
    public void The_state_gauge_reports_each_tripped_target_and_nothing_for_the_rest()
    {
        using var h = new Harness();
        var tripped = Account("gauge-" + Guid.NewGuid().ToString("N")[..8]);
        var untouched = Account("gauge-" + Guid.NewGuid().ToString("N")[..8]);
        h.Governor.ReportTrip(tripped, EstateLoadCause.Throttle, null);

        long? Read(StorageTargetKey key) => GaugeScrape.ReadSingle(
            LatticeMetrics.Meter, LatticeMetrics.EstateLoadSheddingStateGaugeName, LatticeMetrics.TagEstateTarget, key.Value!);

        var shedding = Read(tripped);
        h.Time.Advance(Recovery);
        var resuming = Read(tripped);
        h.Time.Advance(Window);
        var normal = Read(tripped);

        Assert.Multiple(() =>
        {
            Assert.That(shedding, Is.EqualTo((long)EstateLoadState.Shedding));
            Assert.That(resuming, Is.EqualTo((long)EstateLoadState.Resuming));
            Assert.That(normal, Is.EqualTo((long)EstateLoadState.Normal),
                "a recovered target reads a measured zero rather than leaving a stale series");
            Assert.That(Read(untouched), Is.Null, "a target that never tripped has no series");
        });
    }

    [Test]
    [NonParallelizable]
    public void The_state_gauge_reports_every_live_governor_in_the_process()
    {
        using var siloOne = new Harness();
        var siloTwo = new Harness();
        var onlyOne = Account("silo-one-" + Guid.NewGuid().ToString("N")[..8]);
        var onlyTwo = Account("silo-two-" + Guid.NewGuid().ToString("N")[..8]);
        var shared = Account("shared-" + Guid.NewGuid().ToString("N")[..8]);
        siloOne.Governor.ReportTrip(onlyOne, EstateLoadCause.Throttle, null);
        siloTwo.Governor.ReportTrip(onlyTwo, EstateLoadCause.Throttle, null);
        siloOne.Governor.ReportTrip(shared, EstateLoadCause.Throttle, null);
        siloTwo.Governor.ReportTrip(shared, EstateLoadCause.Throttle, null);
        siloTwo.Time.Advance(Recovery);

        long? Read(StorageTargetKey key) => GaugeScrape.ReadSingle(
            LatticeMetrics.Meter, LatticeMetrics.EstateLoadSheddingStateGaugeName, LatticeMetrics.TagEstateTarget, key.Value!);

        var bothLive = (One: Read(onlyOne), Two: Read(onlyTwo), Shared: Read(shared));
        siloTwo.Dispose();
        var oneLive = (One: Read(onlyOne), Two: Read(onlyTwo), Shared: Read(shared));

        Assert.Multiple(() =>
        {
            Assert.That(bothLive.One, Is.EqualTo((long)EstateLoadState.Shedding),
                "the older governor's targets are reported, not only the newest's");
            Assert.That(bothLive.Two, Is.EqualTo((long)EstateLoadState.Resuming));
            Assert.That(bothLive.Shared, Is.EqualTo((long)EstateLoadState.Shedding),
                "a target two silos know is one series, at the more severe state");
            Assert.That(oneLive.One, Is.EqualTo((long)EstateLoadState.Shedding),
                "disposing one governor leaves the other's targets reported");
            Assert.That(oneLive.Two, Is.Null);
            Assert.That(oneLive.Shared, Is.EqualTo((long)EstateLoadState.Shedding));
        });
    }

    [Test]
    [NonParallelizable]
    public void A_disposed_governor_no_longer_reports_to_the_gauge()
    {
        var h = new Harness();
        var tripped = Account("disposed-" + Guid.NewGuid().ToString("N")[..8]);
        h.Governor.ReportTrip(tripped, EstateLoadCause.Throttle, null);

        h.Dispose();

        Assert.That(
            GaugeScrape.ReadSingle(LatticeMetrics.Meter, LatticeMetrics.EstateLoadSheddingStateGaugeName, LatticeMetrics.TagEstateTarget, tripped.Value!),
            Is.Null);
    }

    [Test]
    public void Entering_shedding_logs_a_warning_naming_the_target_cause_and_evidence()
    {
        using var h = new Harness();

        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, "3 of 120 requests throttled");
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, "4 of 130 requests throttled");

        var warning = h.Logs.Warnings.Single();
        Assert.Multiple(() =>
        {
            Assert.That(warning.Value("Target"), Is.EqualTo(AccountA.Value));
            Assert.That(warning.Value("Cause"), Is.EqualTo(EstateLoadCause.Throttle));
            Assert.That(warning.Value("Evidence"), Is.EqualTo("3 of 120 requests throttled"),
                "only the entry logs; a trip that extends the episode does not repeat it");
        });
    }

    [Test]
    public void Releasing_to_normal_logs_an_information_line_with_the_duration_and_counts()
    {
        using var h = new Harness();
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        var stamp = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null).DeferredSince;
        h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountB, null);
        h.Time.Advance(Recovery);
        h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, stamp);
        h.Time.Advance(Window);

        var exit = h.Logs.Entries.Single(e => e.Level == LogLevel.Information && e.State.ContainsKey("Duration"));
        Assert.Multiple(() =>
        {
            Assert.That(exit.Value("Target"), Is.EqualTo(AccountA.Value));
            Assert.That(exit.Value("Duration"), Is.EqualTo(Recovery + Window));
            Assert.That(exit.Int64("Deferred"), Is.EqualTo(1));
            Assert.That(exit.Int64("Overdue"), Is.Zero);
            Assert.That(exit.Int64("Resumed"), Is.EqualTo(1));
        });
    }

    [Test]
    public void Admitting_work_on_a_normal_target_allocates_nothing()
    {
        using var idle = new Harness();
        using var busy = new Harness();
        busy.Governor.ReportTrip(AccountB, EstateLoadCause.Throttle, null);
        Assert.That(busy.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null).MayRun, Is.True);

        long Growth(EstateLoadGovernor governor) => AllocationProbe.Growth(
            _ => governor,
            (g, size) =>
            {
                for (var i = 0; i < size; i++)
                {
                    using var admission = g.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null);
                    AllocationProbe.ScalarSink += (long)admission.Decision;
                }
            },
            smallSize: 100,
            largeSize: 10_000);

        Assert.Multiple(() =>
        {
            Assert.That(Growth(idle.Governor), Is.Zero, "nothing shedding: one volatile read");
            Assert.That(Growth(busy.Governor), Is.Zero, "another target shedding: a lookup and a volatile read, still no allocation");
        });
    }

    private static IDisposable ListenDeferredWork(string work, ConcurrentQueue<string?> dispositions)
        => MeterListening.StartForInstrument(
            LatticeMetrics.EstateDeferredWork,
            l => l.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                if (value == 1 && Tag(tags, LatticeMetrics.TagEstateWork) == work)
                    dispositions.Enqueue(Tag(tags, LatticeMetrics.TagEstateDisposition));
            }));

    private static string? Tag(ReadOnlySpan<KeyValuePair<string, object?>> tags, string key)
    {
        foreach (var tag in tags)
        {
            if (string.Equals(tag.Key, key, StringComparison.Ordinal))
                return tag.Value as string;
        }

        return null;
    }
}
