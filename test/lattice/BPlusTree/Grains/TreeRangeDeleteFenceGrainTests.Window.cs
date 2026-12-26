using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Storage;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Detectors for the fence's range-delete window (#6941), against markers kept by the real
/// marker core: one ordinary token per burst holds every shard a delete reaches before the
/// delete is handed a generation, each delete lives in the fence's row only, and the window
/// hands its ranged closes over when it ends. The names in brackets are the mutations of
/// <c>spec/wal/WalRangeDeleteWindow.tla</c> a test would turn red.
/// </summary>
public sealed partial class TreeRangeDeleteFenceGrainTests
{
    private static readonly TimeSpan WindowIdle = TimeSpan.FromMinutes(5);

    /// <summary>A deadline that has passed, so the reminder's sweep reaches an intent that carries it.</summary>
    private static long LongPast => DateTime.UtcNow.AddHours(-1).Ticks;

    private static TreeRangeDeleteWindow WindowOf(Harness harness) =>
        harness.State.State.Window ?? throw new InvalidOperationException("No range-delete window is open.");

    /// <summary>The marker of <paramref name="shard"/> as its shard root projects it, refined by the fence's row.</summary>
    private static ShardHandOffState ViewOf(Harness harness, int shard) =>
        harness.State.State.Window is { } window
            ? HandOffMarkerCore.RefineByWindow(harness.Markers[shard], TokenOf(window.IntentId), window)
            : harness.Markers[shard];

    private static async Task<Guid> OpenAsync(Harness harness, string start, string end, int[] shards, long? deadline = null)
    {
        var intent = Guid.NewGuid();
        await harness.Grain.OpenIntentAsync(intent, start, end, deadline ?? Later, shards);
        return intent;
    }

    private static async Task CloseByReportAsync(Harness harness, params Guid[] intents)
    {
        foreach (var intent in intents)
        {
            await harness.Grain.EndWalksAsync(intent);
        }

        await harness.FireCloseTimerAsync();
    }

    /// <summary>A reminder tick once the window has been idle for its timeout.</summary>
    private static Task IdleTickAsync(Harness harness)
    {
        harness.Clock.Advance(WindowIdle);
        return TickAsync(harness);
    }

    private static Task TickAsync(Harness harness) => harness.Grain.ReceiveReminder(TreeRangeDeleteFenceGrain.ReminderName, default);

    [Test]
    public async Task A_burst_writes_one_marker_per_shard_and_records_each_delete_in_the_fences_row_only()
    {
        var harness = new Harness(window: WindowIdle);
        var intents = new List<Guid>();
        for (var i = 0; i < 16; i++)
        {
            var intent = await OpenAsync(harness, "a", "b", [0, 1, 2]);
            await CloseByReportAsync(harness, intent);
            intents.Add(intent);
        }

        var token = WindowOf(harness).IntentId;
        Assert.Multiple(() =>
        {
            Assert.That(harness.MarkerWrites, Is.EqualTo(3), "one token per shard for the whole burst");
            Assert.That(harness.ShardCalls.Select(c => c.Token), Is.All.EqualTo(TokenOf(token)), "no delete ever reached a shard's marker");
            Assert.That(harness.Markers.Values.SelectMany(m => m.Open.Values).ToArray(), Has.Length.EqualTo(3)
                .And.All.Matches<HandOffMarkerRange>(r => r.LowInclusive is null && r.HighExclusive is null), "the token covers the whole key range");
            Assert.That(harness.State.State.Intents.Keys, Is.EqualTo(new[] { token }),
                "a delete under the window is never an ordinary intent, so an older fence answers its open check 'not open' (OldFenceSeesWindowDeletes)");
            Assert.That(WindowOf(harness).Closes.Select(c => c.Token), Is.EqualTo(intents.Select(TokenOf)));
        });
    }

    [Test]
    public async Task No_generation_is_handed_out_before_the_token_is_open_on_every_shard_of_the_delete()
    {
        var harness = new Harness(window: WindowIdle);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        harness.OnShardCall = (shard, _) => shard == 1 ? gate.Task : Task.CompletedTask;
        var intent = Guid.NewGuid();
        int[]? recorded = null;
        harness.State.OnWriteState = s => recorded ??= s.Window?.Deletes.ContainsKey(intent) is true ? s.Intents[s.Window.IntentId].Shards : null;

        var open = harness.Grain.OpenIntentAsync(intent, "a", "b", Later, [0, 1]);
        var handedOutEarly = open.IsCompleted;
        var recordedBeforeOpen = recorded;
        gate.SetResult();
        await open;

        Assert.Multiple(() =>
        {
            Assert.That(handedOutEarly, Is.False, "shard 1 does not hold its leaves yet");
            Assert.That(recordedBeforeOpen, Is.EqualTo(new[] { 0, 1 }), "one write records the delete and its shards before any token opens");
            Assert.That(harness.Markers.Values.Select(m => m.Open.Count), Is.All.EqualTo(1));
        });
    }

    [Test]
    public async Task A_delete_that_reaches_a_shard_added_during_the_burst_opens_the_token_there_and_records_the_shard()
    {
        // [WindowMissesNewShard, WindowIntentMissesNewShard] An adaptive split or a reshard.
        var harness = new Harness(window: WindowIdle);
        await OpenAsync(harness, "a", "b", [0, 1]);
        var written = Array.Empty<int>();
        harness.State.OnWriteState = s => written = s.Intents[WindowOf(harness).IntentId].Shards;
        var coveredWhenRecorded = true;
        harness.OnShardCall = (shard, _) =>
        {
            coveredWhenRecorded &= written.Contains(shard);
            return Task.CompletedTask;
        };

        await OpenAsync(harness, "c", "d", [0, 2]);

        var token = TokenOf(WindowOf(harness).IntentId);
        Assert.Multiple(() =>
        {
            Assert.That(harness.Markers[2].Open.Keys, Is.EqualTo(new[] { token }), "the new shard is held before the walk that reaches it");
            Assert.That(coveredWhenRecorded, Is.True, "the token's intent names the shard before the token opens there");
            Assert.That(written, Is.EquivalentTo(new[] { 0, 1, 2 }), "an older fence closes the token on these shards only");
            Assert.That(harness.ShardCalls.Count(c => c.Shard == 0), Is.EqualTo(1), "a shard already confirmed is not asked again");
        });
    }

    [Test]
    public async Task A_new_activation_confirms_the_token_on_every_shard_before_it_hands_out_a_generation()
    {
        // [ConfirmedSurvivesTakeOver] Another activation may have closed the token meanwhile.
        var first = new Harness(window: WindowIdle);
        await OpenAsync(first, "a", "b", [0, 1]);
        var next = new Harness(state: first.State, window: WindowIdle, markers: first.Markers);

        await OpenAsync(next, "c", "d", [0, 1]);

        Assert.Multiple(() =>
        {
            Assert.That(next.ShardCalls.Select(c => (c.Shard, c.Call)), Is.EquivalentTo(new[] { (0, "open"), (1, "open") }));
            Assert.That(next.MarkerWrites, Is.Zero, "confirming an open token writes nothing");
        });
    }

    [Test]
    public async Task An_etag_conflict_forgets_every_shard_the_activation_confirmed()
    {
        // [ConfirmedSurvivesTakeOver] A conflict means another activation wrote the row.
        var harness = new Harness(window: WindowIdle);
        await OpenAsync(harness, "a", "b", [0, 1]);
        harness.ShardCalls.Clear();
        harness.State.ThrowOnWrite = new InconsistentStateException("taken over");

        Assert.That(async () => await OpenAsync(harness, "c", "d", [0, 1]), Throws.TypeOf<InconsistentStateException>(),
            "a delete whose row did not land is handed no generation");
        var afterConflict = harness.ShardCalls.Count;
        await OpenAsync(harness, "e", "f", [0, 1]);

        Assert.Multiple(() =>
        {
            Assert.That(afterConflict, Is.Zero);
            Assert.That(harness.ShardCalls.Select(c => c.Shard), Is.EquivalentTo(new[] { 0, 1 }), "every shard is confirmed again");
        });
    }

    [Test]
    public async Task A_close_under_the_window_calls_no_shard_and_records_its_heads_over_its_own_range()
    {
        var harness = new Harness(window: WindowIdle) { Head = 20 };
        var intent = await OpenAsync(harness, "c", "m", [0, 1]);
        var generation = harness.State.State.Generation;
        harness.ShardCalls.Clear();
        var closingWhenRaised = false;
        harness.State.OnWriteState = s => closingWhenRaised |=
            s.Generation == generation + 1 && s.ClaimedGeneration == generation && s.Window!.Deletes[intent].Closing;
        long? openCheckDuringClaim = -1;
        harness.ClaimGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var heldBefore = HandOffMarkerCore.IsHeldOpen(ViewOf(harness, 0), "d", "e");

        await harness.Grain.EndWalksAsync(intent);
        var close = harness.FireCloseTimerAsync();
        openCheckDuringClaim = await harness.Grain.GetOpenIntentGenerationAsync(intent);
        harness.ClaimGate.SetResult();
        await close;

        var view = ViewOf(harness, 0);
        Assert.Multiple(() =>
        {
            Assert.That(heldBefore, Is.True, "a leaf the open delete overlaps is held");
            Assert.That(closingWhenRaised, Is.True, "rule 1 holds under the window: closing and the raise are one write, before the first claim");
            Assert.That(openCheckDuringClaim, Is.Null, "and the open check answers 'not open' from then on");
            Assert.That(harness.ShardCalls, Is.Empty, "no shard root is called");
            Assert.That(HandOffMarkerCore.IsHeldOpen(view, "d", "e"), Is.False);
            Assert.That(HandOffMarkerCore.RequiredHeadsOrNull(view, "d", "e"), Is.Not.Null.And.All.EqualTo(20L), "an overlapping leaf owes the replay");
            Assert.That(HandOffMarkerCore.RequiredHeadsOrNull(view, "m", "z"), Is.Null, "a disjoint one owes none");
        });
    }

    [Test]
    public async Task An_idle_window_hands_its_ranged_closes_to_every_shard_and_a_late_open_of_its_token_changes_nothing()
    {
        // [WindowCloseDropsHeads] Shard 1 has left the map by the second delete; it is closed too.
        var harness = new Harness(window: WindowIdle) { Head = 20 };
        await CloseByReportAsync(harness, await OpenAsync(harness, "a", "c", [0, 1]));
        await CloseByReportAsync(harness, await OpenAsync(harness, "m", "p", [0]));
        var token = TokenOf(WindowOf(harness).IntentId);
        harness.Clock.Advance(WindowIdle - TimeSpan.FromSeconds(1));
        await TickAsync(harness);
        Assert.That(harness.State.State.Window, Is.Not.Null, "the timeout runs from the last use, not from the first");

        await IdleTickAsync(harness);
        var late = harness.Markers.Values.Select(m => HandOffMarkerCore.Open(m, token, null, null)).ToArray();

        Assert.Multiple(() =>
        {
            Assert.That(harness.State.State.Window, Is.Null);
            Assert.That(harness.State.State.Intents, Is.Empty);
            Assert.That(harness.MarkerWrites, Is.EqualTo(4), "one write to open and one to close, per shard");
            Assert.That(late, Is.All.False, "the token is recorded closed, so a late duplicate open cannot hold a leaf no one would release");
            foreach (var (shard, marker) in harness.Markers)
            {
                Assert.That(marker.Open, Is.Empty, $"shard {shard}");
                Assert.That(HandOffMarkerCore.RequiredHeadsOrNull(marker, "b", "c"), Is.Not.Null.And.All.EqualTo(20L), $"shard {shard}: an overlapping leaf still owes the replay");
                Assert.That(HandOffMarkerCore.RequiredHeadsOrNull(marker, "d", "e"), Is.Null, $"shard {shard}: a disjoint one owes none");
            }
        });
    }

    [Test]
    public async Task A_delete_after_a_window_ended_opens_a_new_token_on_every_shard()
    {
        // [ConfirmedOutlivesWindow]
        var harness = new Harness(window: WindowIdle);
        await CloseByReportAsync(harness, await OpenAsync(harness, "a", "c", [0, 1]));
        var ended = WindowOf(harness).IntentId;
        await IdleTickAsync(harness);

        await OpenAsync(harness, "a", "c", [0, 1]);

        var token = WindowOf(harness).IntentId;
        Assert.Multiple(() =>
        {
            Assert.That(token, Is.Not.EqualTo(ended));
            Assert.That(harness.Markers.Values.Select(m => m.Open.Keys.Single()), Is.All.EqualTo(TokenOf(token)));
        });
    }

    [Test]
    public async Task An_interrupted_window_close_is_finished_before_a_delete_opens_a_new_window()
    {
        // [DeleteJoinsClosingWindow] A shard that recorded the token closed ignores its open.
        var harness = new Harness(window: WindowIdle) { Head = 20 };
        await CloseByReportAsync(harness, await OpenAsync(harness, "a", "c", [0, 1]));
        var interrupted = WindowOf(harness).IntentId;
        harness.OnShardCall = (shard, call) => shard == 1 && call == "close-window" ? Task.FromException(new TimeoutException()) : Task.CompletedTask;
        await IdleTickAsync(harness);
        var stillClosing = WindowOf(harness).Closing;
        var openFailed = Assert.CatchAsync(() => OpenAsync(harness, "a", "c", [0, 1]));
        harness.OnShardCall = null;

        await OpenAsync(harness, "a", "c", [0, 1]);

        var window = WindowOf(harness);
        Assert.Multiple(() =>
        {
            Assert.That(stillClosing, Is.True, "precondition: one shard did not take the closes");
            Assert.That(openFailed, Is.TypeOf<TimeoutException>(), "the delete runs unfenced rather than under a closing window");
            Assert.That(window.IntentId, Is.Not.EqualTo(interrupted));
            Assert.That(window.Closing, Is.False);
            foreach (var marker in harness.Markers.Values)
            {
                Assert.That(marker.Open.Keys, Is.EqualTo(new[] { TokenOf(window.IntentId) }));
                Assert.That(HandOffMarkerCore.RequiredHeadsOrNull(marker, "a", "c"), Is.Not.Null.And.All.EqualTo(20L), "the ended window's heads were handed over");
            }
        });
    }

    [Test]
    public async Task The_deadline_sweep_never_closes_the_token_its_own_window_names()
    {
        // [ReminderClosesNamedWindow] The token's deadline has passed, but the window is in use.
        var harness = new Harness(window: TimeSpan.FromDays(1));
        await CloseByReportAsync(harness, await OpenAsync(harness, "a", "c", [0], LongPast));
        var window = WindowOf(harness);
        Assert.That(harness.State.State.Intents[window.IntentId].DeadlineUtcTicks, Is.LessThan(DateTime.UtcNow.Ticks), "precondition");
        harness.ShardCalls.Clear();

        await TickAsync(harness);

        Assert.Multiple(() =>
        {
            Assert.That(harness.State.State.Window, Is.SameAs(window));
            Assert.That(harness.ShardCalls, Is.Empty);
            Assert.That(harness.Markers[0].Open, Has.Count.EqualTo(1));
        });
    }

    [Test]
    public async Task An_open_delete_keeps_its_window_and_the_tokens_deadline_is_later_than_the_deletes()
    {
        var harness = new Harness(window: TimeSpan.FromTicks(1));
        var early = await OpenAsync(harness, "a", "c", [0], Later);
        var deadline = harness.State.State.Intents[WindowOf(harness).IntentId].DeadlineUtcTicks;
        var deleteDeadline = WindowOf(harness).Deletes[early].DeadlineUtcTicks;
        harness.Clock.Advance(TimeSpan.FromMinutes(1));

        await TickAsync(harness);

        Assert.Multiple(() =>
        {
            Assert.That(deadline, Is.GreaterThan(deleteDeadline));
            Assert.That(harness.State.State.Window, Is.Not.Null);
        });
    }

    [Test]
    public async Task A_token_no_window_names_is_an_ordinary_intent_closed_at_its_deadline_over_the_whole_range()
    {
        // An older fence rewrote the row: the window field is gone, its token is not.
        var harness = new Harness(window: WindowIdle) { Head = 20 };
        await CloseByReportAsync(harness, await OpenAsync(harness, "a", "c", [0, 1], LongPast));
        var token = WindowOf(harness).IntentId;
        harness.State.State.Window = null;
        var held = HandOffMarkerCore.IsHeldOpen(ViewOf(harness, 0), "x", "z");

        await TickAsync(harness);

        Assert.Multiple(() =>
        {
            Assert.That(held, Is.True, "a token its row does not name holds every leaf");
            Assert.That(harness.ShardCalls.Where(c => c.Call == "close").ToArray(), Has.Length.EqualTo(2).And.All.Matches<(int Shard, string Call, string Token)>(c => c.Token == TokenOf(token)));
            Assert.That(harness.State.State.Intents, Is.Empty);
            Assert.That(HandOffMarkerCore.RequiredHeadsOrNull(harness.Markers[1], "x", "z"), Is.Not.Null.And.All.EqualTo(20L), "its close heads bind every leaf");
        });
    }

    [Test]
    public async Task An_older_shard_root_closes_the_token_with_the_highest_heads_the_window_holds()
    {
        var harness = new Harness(window: WindowIdle) { Head = 20 };
        await CloseByReportAsync(harness, await OpenAsync(harness, "a", "c", [0]));
        harness.Head = 30;
        await CloseByReportAsync(harness, await OpenAsync(harness, "m", "p", [0]));
        harness.OnShardCall = (_, call) => call == "close-window"
            ? Task.FromException(new TypeLoadException($"{WalAppendFenceMethodProbe.UnresolvedAliasPrefix} \"[inv,x]\"."))
            : Task.CompletedTask;

        await IdleTickAsync(harness);

        Assert.Multiple(() =>
        {
            Assert.That(harness.State.State.Window, Is.Null);
            Assert.That(harness.Markers[0].Open, Is.Empty);
            Assert.That(HandOffMarkerCore.RequiredHeadsOrNull(harness.Markers[0], "x", "z"), Is.Not.Null.And.All.EqualTo(30L));
        });
    }

    [Test]
    public async Task A_close_the_window_no_longer_retains_still_binds_the_leaves_it_overlapped()
    {
        // More deletes than the window retains: the evicted heads bind every leaf, which only
        // makes a leaf replay further.
        var harness = new Harness(window: WindowIdle) { Head = 20 };
        await CloseByReportAsync(harness, await OpenAsync(harness, "a", "c", [0, 1]));
        harness.Head = 10;
        for (var i = 0; i < HandOffMarkerCore.MaxRetainedCloses + 3; i++)
        {
            await CloseByReportAsync(harness, await OpenAsync(harness, "m", "p", [0, 1]));
        }

        var retained = WindowOf(harness).Closes.Count;
        var duringWindow = HandOffMarkerCore.RequiredHeadsOrNull(ViewOf(harness, 0), "a", "c");
        await IdleTickAsync(harness);

        Assert.Multiple(() =>
        {
            Assert.That(retained, Is.EqualTo(HandOffMarkerCore.MaxRetainedCloses), "the row stays bounded");
            Assert.That(duringWindow, Is.Not.Null.And.All.EqualTo(20L));
            Assert.That(harness.State.State.Window, Is.Null);
            foreach (var (shard, marker) in harness.Markers)
            {
                Assert.That(HandOffMarkerCore.RequiredHeadsOrNull(marker, "a", "c"), Is.Not.Null.And.All.EqualTo(20L),
                    $"shard {shard} takes over the evicted heads with the rest");
            }
        });
    }

    [Test]
    public async Task A_purge_during_a_window_drops_it_with_the_fences_row()
    {
        var harness = new Harness(new EnumerableMemoryGrainStorage(), window: WindowIdle);
        await harness.Grain.EndWalksAsync(await OpenAsync(harness, "a", "c", [0, 1]));

        await harness.Grain.RetireForPurgeAsync();
        var writes = harness.State.WriteCount;
        harness.ShardCalls.Clear();
        await TickAsync(harness);

        Assert.Multiple(() =>
        {
            Assert.That(harness.State.State.Window, Is.Null);
            Assert.That(harness.State.RecordExists, Is.False);
            Assert.That(harness.State.WriteCount, Is.EqualTo(writes));
            Assert.That(harness.ShardCalls, Is.Empty, "no marker of the purged incarnation is written");
        });
    }
}
