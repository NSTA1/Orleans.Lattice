using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Detectors for the fence's deferred, coalesced close (#6940): a report of ended walks
/// closes nothing itself, one fence then closes every ended intent with heads that bound
/// its appends, an intent still walking is left alone, and an intent whose report or
/// activation is lost is closed by the reminder.
/// </summary>
public sealed partial class TreeRangeDeleteFenceGrainTests
{
    private static long Later => DateTime.UtcNow.AddMinutes(10).Ticks;

    private static string TokenOf(Guid intent) => TreeRangeDeleteFenceGrain.MarkerToken(intent);

    [Test]
    public async Task A_report_of_ended_walks_closes_nothing_until_the_fence_has_been_quiet()
    {
        var harness = new Harness();
        var intent = Guid.NewGuid();
        await harness.Grain.OpenIntentAsync(intent, "a", "b", Later, [0, 1]);
        harness.Claimed.Clear();
        var writes = harness.State.WriteCount;

        var report = harness.Grain.EndWalksAsync(intent);

        Assert.Multiple(() =>
        {
            Assert.That(report.IsCompletedSuccessfully, Is.True, "the report waits for nothing");
            Assert.That(harness.State.WriteCount, Is.EqualTo(writes), "the report writes nothing");
            Assert.That(harness.Claimed, Is.Empty, "the report claims nothing");
            Assert.That(harness.Closes, Is.Empty, "the report closes no marker");
            Assert.That(harness.CloseDue, Is.EqualTo(TreeRangeDeleteFenceGrain.CloseQuietPeriod));
        });

        await harness.FireCloseTimerAsync();

        Assert.Multiple(() =>
        {
            Assert.That(harness.State.State.Intents, Is.Empty);
            Assert.That(harness.Closes, Has.Count.EqualTo(2).And.All.Matches<(string Token, long[] Heads)>(c => c.Token == TokenOf(intent)),
                "one close per shard the intent opened");
            Assert.That(harness.State.WriteCount, Is.EqualTo(writes + 2),
                "one write marks it closing and raises the generation, one records the claim and the removal");
            Assert.That(harness.State.State.ClaimedGeneration, Is.EqualTo(harness.State.State.Generation), "the claim is recorded");
        });
    }

    [Test]
    public async Task A_coalesced_close_never_records_heads_below_an_ended_intents_last_stamped_append()
    {
        var harness = new Harness { Head = 0 };
        var first = Guid.NewGuid();
        var second = Guid.NewGuid();
        var generation = await harness.Grain.OpenIntentAsync(first, "a", "m", Later, [0]);
        await harness.Grain.OpenIntentAsync(second, "f", "z", Later, [0]);
        var last = harness.Append(generation);
        await harness.Grain.EndWalksAsync(first);
        last = harness.Append(generation) ?? last;
        await harness.Grain.EndWalksAsync(second);

        // A walk whose caller gave up can still append between the report and the close.
        last = harness.Append(generation) ?? last;
        await harness.FireCloseTimerAsync();
        var afterClose = harness.Append(generation);

        Assert.Multiple(() =>
        {
            Assert.That(last, Is.EqualTo(2), "precondition: every append before the close was admitted");
            Assert.That(harness.Closes, Has.Count.EqualTo(2));
            foreach (var (token, heads) in harness.Closes)
            {
                Assert.That(heads, Is.Not.Empty.And.All.GreaterThan(last ?? long.MaxValue), $"{token}: the heads bound every append of an ended walk");
            }

            Assert.That(afterClose, Is.Null, "a walk admitted before the close appends nothing above its heads");
        });
    }

    [Test]
    public async Task Every_ended_intents_markers_close_with_the_same_heads_by_one_raise_and_one_claim_per_partition()
    {
        var harness = new Harness();
        var intents = new[] { Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid() };
        foreach (var intent in intents)
        {
            await harness.Grain.OpenIntentAsync(intent, "a", "b", Later, [0, 1]);
        }

        var generation = harness.State.State.Generation;
        var claimsPerRound = harness.Claimed.Count;
        harness.Claimed.Clear();
        foreach (var intent in intents)
        {
            await harness.Grain.EndWalksAsync(intent);
        }

        await harness.FireCloseTimerAsync();

        Assert.Multiple(() =>
        {
            Assert.That(harness.State.State.Generation, Is.EqualTo(generation + 1), "one raise for every ended intent");
            Assert.That(harness.Claimed, Has.Count.EqualTo(claimsPerRound).And.All.EqualTo(generation + 1), "one claim per partition");
            Assert.That(harness.Closes.Select(c => c.Token), Is.EquivalentTo(intents.SelectMany(i => new[] { TokenOf(i), TokenOf(i) })));
            Assert.That(harness.Closes.Select(c => c.Heads), Is.All.EqualTo(harness.Closes[0].Heads), "every marker records the same heads");
            Assert.That(harness.State.State.Intents, Is.Empty);
        });
    }

    [Test]
    public async Task An_intent_still_walking_is_never_closed_by_another_intents_close_before_its_deadline()
    {
        var harness = new Harness();
        var ended = Guid.NewGuid();
        var walking = Guid.NewGuid();
        await harness.Grain.OpenIntentAsync(ended, "a", "m", Later, [0]);
        await harness.Grain.OpenIntentAsync(walking, "f", "z", Later, [0]);
        await harness.Grain.EndWalksAsync(ended);

        await harness.FireCloseTimerAsync();
        var waited = harness.Closes.Count;
        var remaining = harness.CloseDue;
        await harness.FireCloseTimerAsync();
        var stillOpen = await harness.Grain.GetOpenIntentGenerationAsync(walking);
        await harness.Grain.ReceiveReminder(TreeRangeDeleteFenceGrain.ReminderName, default);

        Assert.Multiple(() =>
        {
            Assert.That(waited, Is.Zero, "the close waits for the other walks, up to its bound");
            Assert.That(remaining, Is.EqualTo(TreeRangeDeleteFenceGrain.CloseMaxDelay - TreeRangeDeleteFenceGrain.CloseQuietPeriod),
                "the bound is measured from the report");
            Assert.That(harness.Closes.Select(c => c.Token), Is.EqualTo(new[] { TokenOf(ended) }), "only the ended intent's marker closed");
            Assert.That(stillOpen, Is.EqualTo(harness.State.State.Generation), "the walking intent re-stamps with the raised generation");
            Assert.That(harness.State.State.Intents.Keys, Is.EqualTo(new[] { walking }), "nor does a reminder tick close it before its deadline");
        });
    }

    [Test]
    public async Task An_intent_that_ends_during_a_close_is_closed_by_the_next_one()
    {
        var harness = new Harness();
        var first = Guid.NewGuid();
        var second = Guid.NewGuid();
        await harness.Grain.OpenIntentAsync(first, "a", "b", Later, [0]);
        await harness.Grain.OpenIntentAsync(second, "c", "d", Later, [0]);
        await harness.Grain.EndWalksAsync(first);
        await harness.FireCloseTimerAsync();
        harness.ClaimGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var close = harness.FireCloseTimerAsync();
        await harness.Grain.EndWalksAsync(second);
        var heldByRunningClose = harness.State.State.Intents[second].Closing;
        harness.ClaimGate.SetResult();
        await close;
        var closedByFirst = harness.Closes.Select(c => c.Token).ToArray();
        var due = harness.CloseDue;
        await harness.FireCloseTimerAsync();

        Assert.Multiple(() =>
        {
            Assert.That(heldByRunningClose, Is.False);
            Assert.That(closedByFirst, Is.EqualTo(new[] { TokenOf(first) }), "the running close keeps the snapshot it started with");
            Assert.That(due, Is.EqualTo(TreeRangeDeleteFenceGrain.CloseQuietPeriod), "the report armed the next close");
            Assert.That(harness.Closes.Select(c => c.Token), Is.EqualTo(new[] { TokenOf(first), TokenOf(second) }));
            Assert.That(harness.State.State.Generation, Is.EqualTo(3), "each close raises the generation once");
        });
    }

    [Test]
    public async Task A_fence_activation_lost_after_the_report_closes_the_intent_from_the_reminder_at_its_deadline()
    {
        var lost = new Harness();
        var intent = Guid.NewGuid();
        await lost.Grain.OpenIntentAsync(intent, "a", "b", DateTime.UtcNow.AddMinutes(-1).Ticks, [0]);
        await lost.Grain.EndWalksAsync(intent);

        // The report lived in memory only: a new activation starts from the same row.
        var next = new Harness(state: lost.State);
        await next.Grain.ReceiveReminder(TreeRangeDeleteFenceGrain.ReminderName, default);

        Assert.Multiple(() =>
        {
            Assert.That(lost.Closes, Is.Empty, "precondition: the first activation never closed it");
            Assert.That(next.Closes.Select(c => c.Token), Is.EqualTo(new[] { TokenOf(intent) }));
            Assert.That(next.State.State.Intents, Is.Empty);
        });
    }

    [Test]
    public async Task A_purge_between_the_report_and_the_close_leaves_no_marker_write_and_no_fence_state()
    {
        var storage = new EnumerableMemoryGrainStorage();
        var harness = new Harness(storage);
        var intent = Guid.NewGuid();
        await harness.Grain.OpenIntentAsync(intent, "a", "b", Later, [0]);
        await harness.Grain.EndWalksAsync(intent);
        var pending = harness.CloseTimer ?? throw new InvalidOperationException("The report armed no close.");

        await harness.Grain.RetireForPurgeAsync();
        var writes = harness.State.WriteCount;
        harness.Claimed.Clear();

        // A tick already queued behind the purge, and a report that arrives after it.
        await pending(CancellationToken.None);
        await harness.Grain.EndWalksAsync(intent);
        await harness.FireCloseTimerAsync();

        Assert.Multiple(() =>
        {
            Assert.That(harness.State.RecordExists, Is.False, "the purged fence's row is not re-created");
            Assert.That(harness.State.WriteCount, Is.EqualTo(writes));
            Assert.That(harness.Claimed, Is.Empty, "no generation is claimed for the purged incarnation");
            Assert.That(harness.Closes, Is.Empty, "no marker row is written after the purge retires them");
        });
    }

    [Test]
    public async Task A_report_that_overtakes_its_own_open_still_closes_the_intent()
    {
        // The caller of an open that failed reports the intent ended while the open is
        // still queued at the fence.
        var harness = new Harness();
        var intent = Guid.NewGuid();
        await harness.Grain.EndWalksAsync(intent);
        await harness.Grain.OpenIntentAsync(intent, "a", "b", Later, [0]);

        await harness.FireCloseTimerAsync();

        Assert.Multiple(() =>
        {
            Assert.That(harness.State.State.Intents, Is.Empty);
            Assert.That(harness.Closes.Select(c => c.Token), Is.EqualTo(new[] { TokenOf(intent) }));
        });
    }

    [Test]
    public async Task Ended_intents_are_closed_without_waiting_once_a_marker_could_not_retain_more_of_them()
    {
        var harness = new Harness();
        var walking = Guid.NewGuid();
        await harness.Grain.OpenIntentAsync(walking, "a", "b", Later, [0]);
        for (var i = 0; i < TreeRangeDeleteFenceGrain.MaxEndedIntents; i++)
        {
            var intent = Guid.NewGuid();
            await harness.Grain.OpenIntentAsync(intent, "a", "b", Later, [0]);
            await harness.Grain.EndWalksAsync(intent);
        }

        var due = harness.CloseDue;
        await harness.FireCloseTimerAsync();

        Assert.Multiple(() =>
        {
            Assert.That(due, Is.EqualTo(TimeSpan.Zero));
            Assert.That(harness.Closes, Has.Count.EqualTo(TreeRangeDeleteFenceGrain.MaxEndedIntents));
            Assert.That(TreeRangeDeleteFenceGrain.MaxEndedIntents, Is.LessThan(HandOffMarkerCore.MaxRetainedCloses));
            Assert.That(harness.State.State.Intents.Keys, Is.EqualTo(new[] { walking }));
        });
    }

    [Test]
    public async Task An_intent_whose_marker_close_fails_stays_closing_and_a_tick_closes_it_at_the_same_generation()
    {
        var harness = new Harness();
        var good = Guid.NewGuid();
        var bad = Guid.NewGuid();
        await harness.Grain.OpenIntentAsync(good, "a", "b", Later, [0]);
        await harness.Grain.OpenIntentAsync(bad, "c", "d", Later, [0]);
        await harness.Grain.EndWalksAsync(good);
        await harness.Grain.EndWalksAsync(bad);
        harness.FailClose = token => token == TokenOf(bad);

        await harness.FireCloseTimerAsync();
        var left = harness.State.State.Intents.Values.Select(i => (i.IntentId, i.Closing)).ToArray();
        var generation = harness.State.State.Generation;
        harness.FailClose = null;
        await harness.Grain.ReceiveReminder(TreeRangeDeleteFenceGrain.ReminderName, default);

        Assert.Multiple(() =>
        {
            Assert.That(left, Is.EqualTo(new[] { (bad, true) }), "only the intent whose marker did not close is kept");
            Assert.That(harness.State.State.Generation, Is.EqualTo(generation), "a re-driven close claims the generation it raised");
            Assert.That(harness.Closes.Select(c => c.Token), Is.EqualTo(new[] { TokenOf(good), TokenOf(bad) }));
            Assert.That(harness.State.State.Intents, Is.Empty);
        });
    }

    [Test]
    public async Task A_close_whose_closing_mark_is_not_durable_claims_nothing_and_leaves_the_intent_open()
    {
        var harness = new Harness();
        var intent = Guid.NewGuid();
        var handedOut = await harness.Grain.OpenIntentAsync(intent, "a", "b", Later, [0]);
        await harness.Grain.EndWalksAsync(intent);
        harness.Claimed.Clear();
        harness.State.ThrowOnWrite = new TimeoutException("storage");

        await harness.FireCloseTimerAsync();
        var claimed = harness.Claimed.Count;
        var openCheck = await harness.Grain.GetOpenIntentGenerationAsync(intent);
        await harness.Grain.ReceiveReminder(TreeRangeDeleteFenceGrain.ReminderName, default);

        Assert.Multiple(() =>
        {
            Assert.That(claimed, Is.Zero, "rule 1: no re-claim before the intent is durably closing");
            Assert.That(openCheck, Is.EqualTo(handedOut), "the open check answers from what is durable");
            Assert.That(harness.State.State.Intents, Is.Empty, "the next tick closes the ended intent, deadline or not");
            Assert.That(harness.Claimed, Is.Not.Empty.And.All.EqualTo(handedOut + 1));
        });
    }

    [Test]
    public async Task The_reminder_is_registered_once_and_unregistered_only_by_a_tick_that_finds_no_intent()
    {
        var harness = new Harness();
        var reminder = Substitute.For<IGrainReminder>();
        harness.Reminders.GetReminder(Arg.Any<GrainId>(), TreeRangeDeleteFenceGrain.ReminderName).Returns(reminder);
        for (var i = 0; i < 3; i++)
        {
            var intent = Guid.NewGuid();
            await harness.Grain.OpenIntentAsync(intent, "a", "b", Later, [0]);
            await harness.Grain.EndWalksAsync(intent);
            await harness.FireCloseTimerAsync();
        }

        await harness.Reminders.Received(1).RegisterOrUpdateReminder(
            Arg.Any<GrainId>(), TreeRangeDeleteFenceGrain.ReminderName, Arg.Any<TimeSpan>(), Arg.Any<TimeSpan>());
        await harness.Reminders.DidNotReceive().UnregisterReminder(Arg.Any<GrainId>(), Arg.Any<IGrainReminder>());

        await harness.Grain.ReceiveReminder(TreeRangeDeleteFenceGrain.ReminderName, default);

        await harness.Reminders.Received(1).UnregisterReminder(Arg.Any<GrainId>(), reminder);
    }
}
