namespace Orleans.Lattice.Tests.Storage;

/// <summary>
/// The pure per-target estate load-shedding state machine (epic #6907, item
/// #6910). Every test passes the time explicitly, so nothing here reads a clock.
/// </summary>
[TestFixture]
public sealed class EstateLoadTargetMachineTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 21, 12, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Recovery = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Lease = TimeSpan.FromMinutes(15);
    private static readonly TimeSpan Window = EstateLoadTargetMachine.WindowLength;

    private static EstateLoadTargetMachine Create()
    {
        StorageTargetKey.TryForAccount("acct.table.core.windows.net", out var target);
        return new EstateLoadTargetMachine(target, Recovery, Lease);
    }

    private static EstateLoadTargetMachine CreateResuming(DateTimeOffset at)
    {
        var machine = Create();
        machine.Trip(at - Recovery, EstateLoadCause.Throttle, null);
        Assert.That(machine.Evaluate(at)?.To, Is.EqualTo(EstateLoadState.Resuming));
        return machine;
    }

    [Test]
    public void Constructor_rejects_a_non_positive_recovery_window_or_lease()
    {
        Assert.Multiple(() =>
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => new EstateLoadTargetMachine(default, TimeSpan.Zero, Lease));
            Assert.Throws<ArgumentOutOfRangeException>(() => new EstateLoadTargetMachine(default, Recovery, TimeSpan.FromSeconds(-1)));
        });
    }

    [Test]
    public void Trip_from_normal_enters_shedding_at_once_with_its_cause_and_evidence()
    {
        var machine = Create();

        var transition = machine.Trip(T0, EstateLoadCause.StorageStall, "slowest call 12 s");

        Assert.Multiple(() =>
        {
            Assert.That(machine.State, Is.EqualTo(EstateLoadState.Shedding));
            Assert.That(transition, Is.Not.Null);
            Assert.That(transition!.Value.From, Is.EqualTo(EstateLoadState.Normal));
            Assert.That(transition.Value.To, Is.EqualTo(EstateLoadState.Shedding));
            Assert.That(transition.Value.Cause, Is.EqualTo(EstateLoadCause.StorageStall));
            Assert.That(transition.Value.Evidence, Is.EqualTo("slowest call 12 s"));
            Assert.That(transition.Value.Target, Is.EqualTo(machine.Target));
        });
    }

    [Test]
    public void Trip_while_shedding_restarts_the_recovery_window_without_a_transition()
    {
        var machine = Create();
        machine.Trip(T0, EstateLoadCause.Throttle, null);

        Assert.That(machine.Trip(T0 + TimeSpan.FromSeconds(20), EstateLoadCause.Throttle, null), Is.Null);
        Assert.That(machine.Evaluate(T0 + Recovery), Is.Null,
            "the second trip restarted the clean window, so 30 s after the first trip is only 10 s clean");
        Assert.That(machine.State, Is.EqualTo(EstateLoadState.Shedding));
        Assert.That(machine.Evaluate(T0 + TimeSpan.FromSeconds(20) + Recovery)?.To, Is.EqualTo(EstateLoadState.Resuming));
    }

    [Test]
    public void Shedding_stays_until_the_recovery_window_has_passed_clean_then_resumes()
    {
        var machine = Create();
        machine.Trip(T0, EstateLoadCause.WalSaturation, null);

        Assert.That(machine.Evaluate(T0 + Recovery - TimeSpan.FromTicks(1)), Is.Null);
        var transition = machine.Evaluate(T0 + Recovery);

        Assert.Multiple(() =>
        {
            Assert.That(machine.State, Is.EqualTo(EstateLoadState.Resuming));
            Assert.That(transition?.Cause, Is.EqualTo(EstateLoadCause.Recovered));
            Assert.That(machine.ReleaseBatch, Is.EqualTo(EstateLoadTargetMachine.InitialReleaseBatch));
        });
    }

    [Test]
    public void Release_slots_stop_at_the_batch_in_each_window()
    {
        var machine = CreateResuming(T0);

        var granted = Enumerable.Range(0, EstateLoadTargetMachine.InitialReleaseBatch + 3)
            .Count(_ => machine.TryTakeReleaseSlot(deferredWork: true));

        Assert.Multiple(() =>
        {
            Assert.That(granted, Is.EqualTo(EstateLoadTargetMachine.InitialReleaseBatch),
                "a paced release must never release more than the batch in one window (#3402)");
            Assert.That(machine.ReleasedInWindow, Is.EqualTo(EstateLoadTargetMachine.InitialReleaseBatch));
        });
    }

    [Test]
    public void A_window_with_unmet_demand_doubles_the_batch_and_keeps_resuming()
    {
        var machine = CreateResuming(T0);
        for (var i = 0; i <= EstateLoadTargetMachine.InitialReleaseBatch; i++)
            machine.TryTakeReleaseSlot(deferredWork: true);

        var transition = machine.Evaluate(T0 + Window);

        Assert.Multiple(() =>
        {
            Assert.That(transition, Is.Null);
            Assert.That(machine.State, Is.EqualTo(EstateLoadState.Resuming));
            Assert.That(machine.ReleaseBatch, Is.EqualTo(EstateLoadTargetMachine.InitialReleaseBatch * 2));
            Assert.That(machine.ReleasedInWindow, Is.Zero, "a new window starts with its whole batch available");
        });
    }

    [Test]
    public void The_release_is_level_triggered_so_the_residue_drains_on_later_windows()
    {
        // 20 callers keep asking every window. The first window releases 4, the
        // next 8, and the third - whose 16 slots cover the 8 still waiting -
        // releases the rest, with no transition in between to trigger it.
        var machine = CreateResuming(T0);
        var waiting = 20;
        var perWindow = new List<int>();
        var now = T0;
        while (machine.State == EstateLoadState.Resuming && perWindow.Count < 10)
        {
            var asking = waiting;
            var released = 0;
            for (var i = 0; i < asking; i++)
            {
                if (machine.TryTakeReleaseSlot(deferredWork: true))
                    released++;
            }

            waiting -= released;
            perWindow.Add(released);
            now += Window;
            machine.Evaluate(now);
        }

        Assert.Multiple(() =>
        {
            Assert.That(perWindow, Is.EqualTo(new[] { 4, 8, 8 }));
            Assert.That(waiting, Is.Zero);
            Assert.That(machine.State, Is.EqualTo(EstateLoadState.Normal),
                "the window in which every caller fit releases the target");
        });
    }

    [Test]
    public void A_window_in_which_every_caller_fit_releases_to_normal_with_the_episode_counts()
    {
        var machine = Create();
        machine.Trip(T0, EstateLoadCause.Throttle, null);
        machine.NoteDeferred();
        machine.NoteDeferred();
        machine.Evaluate(T0 + Recovery);
        machine.TryTakeReleaseSlot(deferredWork: true);
        machine.TryTakeReleaseSlot(deferredWork: false);

        var transition = machine.Evaluate(T0 + Recovery + Window);

        Assert.Multiple(() =>
        {
            Assert.That(machine.State, Is.EqualTo(EstateLoadState.Normal));
            Assert.That(transition?.Cause, Is.EqualTo(EstateLoadCause.Released));
            Assert.That(transition?.EpisodeDuration, Is.EqualTo(Recovery + Window));
            Assert.That(transition?.Deferred, Is.EqualTo(2));
            Assert.That(transition?.Resumed, Is.EqualTo(1), "only previously deferred work counts as resumed");
            Assert.That(machine.ReleaseBatch, Is.Zero);
        });
    }

    [Test]
    public void A_further_unobserved_window_releases_even_after_a_metered_one()
    {
        var machine = CreateResuming(T0);
        for (var i = 0; i <= EstateLoadTargetMachine.InitialReleaseBatch; i++)
            machine.TryTakeReleaseSlot(deferredWork: false);

        Assert.That(machine.Evaluate(T0 + Window + Window)?.To, Is.EqualTo(EstateLoadState.Normal),
            "no caller asked during the second window, or it would have closed the first, so demand fits");
    }

    [Test]
    public void A_trip_while_resuming_returns_to_shedding_and_resets_the_release()
    {
        var machine = CreateResuming(T0);
        machine.TryTakeReleaseSlot(deferredWork: true);

        var transition = machine.Trip(T0 + TimeSpan.FromSeconds(2), EstateLoadCause.BackgroundStall, "census timed out");

        Assert.Multiple(() =>
        {
            Assert.That(transition?.From, Is.EqualTo(EstateLoadState.Resuming));
            Assert.That(transition?.To, Is.EqualTo(EstateLoadState.Shedding));
            Assert.That(machine.ReleaseBatch, Is.Zero);
            Assert.That(machine.Evaluate(T0 + TimeSpan.FromSeconds(2) + Recovery)?.To, Is.EqualTo(EstateLoadState.Resuming),
                "the resumed release restarts at the initial batch only after a fresh clean window");
            Assert.That(machine.ReleaseBatch, Is.EqualTo(EstateLoadTargetMachine.InitialReleaseBatch));
        });
    }

    [Test]
    public void A_release_slot_exists_only_while_resuming()
    {
        var machine = Create();
        Assert.Throws<InvalidOperationException>(() => machine.TryTakeReleaseSlot(deferredWork: false));
    }

    [Test]
    public void A_returned_release_slot_is_available_again()
    {
        var machine = CreateResuming(T0);
        for (var i = 0; i < EstateLoadTargetMachine.InitialReleaseBatch; i++)
            machine.TryTakeReleaseSlot(deferredWork: true);

        machine.ReturnReleaseSlot(deferredWork: true);

        Assert.That(machine.TryTakeReleaseSlot(deferredWork: true), Is.True);
    }

    [Test]
    public void The_trickle_token_is_held_by_one_ticket_until_it_is_returned()
    {
        var machine = Create();
        machine.Trip(T0, EstateLoadCause.Throttle, null);
        var now = T0 + Lease;

        Assert.Multiple(() =>
        {
            Assert.That(machine.TryTakeTrickleToken(now, T0, ticket: 1, out _), Is.True);
            Assert.That(machine.TryTakeTrickleToken(now, T0 + TimeSpan.FromSeconds(1), ticket: 2, out _), Is.False,
                "one trickle token per target: a second overdue item waits");
            Assert.That(machine.ReturnTrickleToken(ticket: 2), Is.False, "a ticket that does not hold the token returns nothing");
            Assert.That(machine.ReturnTrickleToken(ticket: 1), Is.True);
            Assert.That(machine.TryTakeTrickleToken(now, T0 + TimeSpan.FromSeconds(1), ticket: 2, out _), Is.True);
        });
    }

    [Test]
    public void The_trickle_token_goes_to_the_oldest_waiting_contender()
    {
        var machine = Create();
        machine.Trip(T0, EstateLoadCause.Throttle, null);
        var now = T0 + Lease;
        var oldest = T0 - TimeSpan.FromMinutes(5);
        var younger = T0;

        machine.TryTakeTrickleToken(now, T0 - TimeSpan.FromMinutes(1), ticket: 1, out _);
        Assert.That(machine.TryTakeTrickleToken(now, oldest, ticket: 2, out _), Is.False);
        Assert.That(machine.TryTakeTrickleToken(now, younger, ticket: 3, out _), Is.False);
        machine.ReturnTrickleToken(ticket: 1);

        Assert.Multiple(() =>
        {
            Assert.That(machine.TryTakeTrickleToken(now, younger, ticket: 4, out _), Is.False,
                "the younger contender asked first, but an older one is still waiting");
            Assert.That(machine.TryTakeTrickleToken(now, oldest, ticket: 5, out _), Is.True);
            Assert.That(machine.ContenderCount, Is.EqualTo(1));
        });
    }

    [Test]
    public void A_contender_that_stops_asking_loses_its_place()
    {
        var machine = Create();
        machine.Trip(T0, EstateLoadCause.Throttle, null);
        var now = T0 + Lease;
        machine.TryTakeTrickleToken(now, T0 - TimeSpan.FromMinutes(1), ticket: 1, out _);
        machine.TryTakeTrickleToken(now, T0 - TimeSpan.FromMinutes(5), ticket: 2, out _);
        machine.ReturnTrickleToken(ticket: 1);

        var later = now + EstateLoadTargetMachine.TrickleContenderTimeout + TimeSpan.FromSeconds(1);

        Assert.That(machine.TryTakeTrickleToken(later, T0, ticket: 3, out _), Is.True,
            "an older contender that has not asked within the timeout is presumed gone");
    }

    [Test]
    public void A_token_held_past_its_lease_is_reclaimed_and_reported()
    {
        var machine = Create();
        machine.Trip(T0, EstateLoadCause.Throttle, null);
        machine.TryTakeTrickleToken(T0 + Lease, T0, ticket: 7, out _);

        var granted = machine.TryTakeTrickleToken(T0 + Lease + Lease, T0 + TimeSpan.FromSeconds(1), ticket: 8, out var reclaimed);

        Assert.Multiple(() =>
        {
            Assert.That(granted, Is.True);
            Assert.That(reclaimed, Is.EqualTo(7));
            Assert.That(machine.TokenTicket, Is.EqualTo(8));
        });
    }

    [Test]
    public void A_rolled_back_token_keeps_the_caller_at_the_head_of_the_queue()
    {
        var machine = Create();
        machine.Trip(T0, EstateLoadCause.Throttle, null);
        var now = T0 + Lease;
        var stamp = T0 - TimeSpan.FromMinutes(2);
        machine.TryTakeTrickleToken(now, stamp, ticket: 1, out _);

        machine.ReturnTrickleToken(ticket: 1, (stamp, now));

        Assert.Multiple(() =>
        {
            Assert.That(machine.TokenTicket, Is.Zero);
            Assert.That(machine.TryTakeTrickleToken(now, T0, ticket: 2, out _), Is.False,
                "a younger caller must not take the token the rolled-back caller is still owed");
            Assert.That(machine.TryTakeTrickleToken(now, stamp, ticket: 3, out _), Is.True);
        });
    }
}
