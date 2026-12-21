namespace Orleans.Lattice.Tests.Storage;

/// <summary>
/// The bounded-deferral rule: work deferred for the maximum deferral runs while
/// its target still sheds, on one trickle token per target per silo, oldest
/// first.
/// </summary>
public sealed partial class EstateLoadGovernorTests
{
    /// <summary>Options under which a tripped target sheds for the whole test.</summary>
    private static void ShedForAnHour(LatticeOptions options) => options.EstateLoadSheddingRecoveryWindow = TimeSpan.FromHours(1);

    [Test]
    public void Work_deferred_for_the_maximum_runs_overdue_on_the_trickle_token()
    {
        using var h = new Harness(ShedForAnHour);
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        var stamp = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null).DeferredSince;

        h.Time.Advance(MaxDeferral - TimeSpan.FromSeconds(1));
        var early = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, stamp);
        h.Time.Advance(TimeSpan.FromSeconds(1));
        using var overdue = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, stamp);

        Assert.Multiple(() =>
        {
            Assert.That(early.Decision, Is.EqualTo(EstateAdmissionDecision.Defer));
            Assert.That(overdue.Decision, Is.EqualTo(EstateAdmissionDecision.Overdue));
            Assert.That(overdue.MayRun, Is.True);
            Assert.That(overdue.Ticket, Is.Positive);
            Assert.That(overdue.DeferredSince, Is.EqualTo(stamp));
            Assert.That(h.Governor.GetState(AccountA), Is.EqualTo(EstateLoadState.Shedding),
                "overdue work runs while the target still sheds; it does not end the episode");
        });
    }

    [Test]
    public void A_second_overdue_item_waits_until_the_first_returns_the_token()
    {
        using var h = new Harness(ShedForAnHour);
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        var first = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null).DeferredSince;
        var second = h.Governor.TryAdmit(EstateWorkKind.CoverageLagDrive, AccountA, null).DeferredSince;
        h.Time.Advance(MaxDeferral + TimeSpan.FromSeconds(1));

        var running = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, first);
        var waiting = h.Governor.TryAdmit(EstateWorkKind.CoverageLagDrive, AccountA, second);
        running.Dispose();
        using var next = h.Governor.TryAdmit(EstateWorkKind.CoverageLagDrive, AccountA, second);

        Assert.Multiple(() =>
        {
            Assert.That(running.Decision, Is.EqualTo(EstateAdmissionDecision.Overdue));
            Assert.That(waiting.Decision, Is.EqualTo(EstateAdmissionDecision.Defer),
                "one trickle token per target per silo");
            Assert.That(next.Decision, Is.EqualTo(EstateAdmissionDecision.Overdue));
        });
    }

    [Test]
    public void Overdue_items_take_the_token_oldest_first()
    {
        using var h = new Harness(ShedForAnHour);
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        var holder = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null).DeferredSince;
        h.Time.Advance(TimeSpan.FromSeconds(10));
        var oldest = h.Governor.TryAdmit(EstateWorkKind.CoverageLagDrive, AccountA, null).DeferredSince;
        h.Time.Advance(TimeSpan.FromSeconds(10));
        var youngest = h.Governor.TryAdmit(EstateWorkKind.CoverageLagDrive, AccountA, null).DeferredSince;
        h.Time.Advance(MaxDeferral + TimeSpan.FromSeconds(1));

        var held = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, holder);
        h.Governor.TryAdmit(EstateWorkKind.CoverageLagDrive, AccountA, oldest);
        h.Governor.TryAdmit(EstateWorkKind.CoverageLagDrive, AccountA, youngest);
        held.Dispose();

        var youngestFirst = h.Governor.TryAdmit(EstateWorkKind.CoverageLagDrive, AccountA, youngest);
        using var oldestNext = h.Governor.TryAdmit(EstateWorkKind.CoverageLagDrive, AccountA, oldest);

        Assert.Multiple(() =>
        {
            Assert.That(held.Decision, Is.EqualTo(EstateAdmissionDecision.Overdue));
            Assert.That(youngestFirst.Decision, Is.EqualTo(EstateAdmissionDecision.Defer),
                "the younger item asked first after the release, but the older one is still waiting");
            Assert.That(oldestNext.Decision, Is.EqualTo(EstateAdmissionDecision.Overdue));
        });
    }

    [Test]
    public void Overdue_work_on_several_targets_takes_every_token_or_none()
    {
        using var h = new Harness(ShedForAnHour);
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        h.Governor.ReportTrip(AccountB, EstateLoadCause.Throttle, null);
        var onA = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null).DeferredSince;
        var onBoth = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, [AccountB, AccountA], null).DeferredSince;
        var onB = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountB, null).DeferredSince;
        h.Time.Advance(MaxDeferral + TimeSpan.FromSeconds(1));

        var holdingA = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, onA);
        var bothWhileAHeld = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, [AccountB, AccountA], onBoth);
        holdingA.Dispose();
        var both = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, [AccountB, AccountA], onBoth);
        var bWhileBothHeld = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountB, onB);
        both.Dispose();
        using var bAfterRelease = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountB, onB);

        Assert.Multiple(() =>
        {
            Assert.That(bothWhileAHeld.Decision, Is.EqualTo(EstateAdmissionDecision.Defer),
                "it could take B's token but not A's, so it must take neither");
            Assert.That(both.Decision, Is.EqualTo(EstateAdmissionDecision.Overdue));
            Assert.That(bWhileBothHeld.Decision, Is.EqualTo(EstateAdmissionDecision.Defer),
                "the two-target item holds B's token as well as A's");
            Assert.That(bAfterRelease.Decision, Is.EqualTo(EstateAdmissionDecision.Overdue),
                "disposing the two-target admission returns both tokens");
        });
    }

    [Test]
    public void A_rolled_back_token_is_not_held_by_the_deferred_item()
    {
        using var h = new Harness(ShedForAnHour);
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        h.Governor.ReportTrip(AccountB, EstateLoadCause.Throttle, null);
        var onBoth = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, [AccountB, AccountA], null).DeferredSince;
        h.Time.Advance(TimeSpan.FromSeconds(1));
        var onA = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null).DeferredSince;
        var onB = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountB, null).DeferredSince;
        h.Time.Advance(MaxDeferral + TimeSpan.FromSeconds(1));
        using var holdingA = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, onA);

        // Takes B's token, is refused A's, and must hand B's straight back.
        var both = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, [AccountB, AccountA], onBoth);
        var bYounger = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountB, onB);
        h.Time.Advance(EstateLoadTargetMachine.TrickleContenderTimeout + TimeSpan.FromSeconds(1));
        using var bAfterTimeout = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountB, onB);

        Assert.Multiple(() =>
        {
            Assert.That(holdingA.Decision, Is.EqualTo(EstateAdmissionDecision.Overdue));
            Assert.That(both.Decision, Is.EqualTo(EstateAdmissionDecision.Defer));
            Assert.That(bYounger.Decision, Is.EqualTo(EstateAdmissionDecision.Defer),
                "the rolled-back item is older and keeps its place at the head of B's queue");
            Assert.That(bAfterTimeout.Decision, Is.EqualTo(EstateAdmissionDecision.Overdue),
                "B's token was returned by the rollback, not leaked to the deferred item");
        });
    }

    [Test]
    public void Disposing_an_overdue_admission_twice_does_not_release_a_later_holder()
    {
        using var h = new Harness(ShedForAnHour);
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        var first = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null).DeferredSince;
        var second = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null).DeferredSince;
        var third = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null).DeferredSince;
        h.Time.Advance(MaxDeferral + TimeSpan.FromSeconds(1));

        var a = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, first);
        a.Dispose();
        using var b = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, second);
        a.Dispose();
        var c = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, third);

        Assert.Multiple(() =>
        {
            Assert.That(b.Decision, Is.EqualTo(EstateAdmissionDecision.Overdue));
            Assert.That(c.Decision, Is.EqualTo(EstateAdmissionDecision.Defer),
                "a stale ticket must not free the token its successor holds");
        });
    }

    [Test]
    public void Overdue_work_on_a_resuming_target_takes_a_release_slot_before_a_token()
    {
        using var h = new Harness();
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        var stamp = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, null).DeferredSince;
        h.Time.Advance(MaxDeferral + TimeSpan.FromSeconds(1));
        h.Governor.ReportTrip(AccountA, EstateLoadCause.Throttle, null);
        h.Time.Advance(Recovery);
        Assert.That(h.Governor.GetState(AccountA), Is.EqualTo(EstateLoadState.Resuming));

        var admission = h.Governor.TryAdmit(EstateWorkKind.WalGcPass, AccountA, stamp);

        Assert.Multiple(() =>
        {
            Assert.That(admission.Decision, Is.EqualTo(EstateAdmissionDecision.Admit),
                "a paced release slot admits it as resumed work, leaving the token for work that cannot get one");
            Assert.That(admission.Ticket, Is.Zero);
        });
    }

    [Test]
    public void EstateAdmission_factories_reject_an_overdue_admission_without_an_owner_or_ticket()
    {
        using var h = new Harness();
        var now = h.Time.GetUtcNow();

        Assert.Multiple(() =>
        {
            Assert.Throws<ArgumentNullException>(() => EstateAdmission.Overdue(now, null!, 1));
            Assert.Throws<ArgumentOutOfRangeException>(() => EstateAdmission.Overdue(now, h.Governor, 0));
            Assert.That(EstateAdmission.Defer(now).MayRun, Is.False);
            Assert.DoesNotThrow(() => default(EstateAdmission).Dispose());
        });
    }
}
