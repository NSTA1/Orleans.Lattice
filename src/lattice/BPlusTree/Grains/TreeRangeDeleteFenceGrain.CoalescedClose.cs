using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The fence's close (#6940): reports of ended walks, the timer that closes every ended
/// intent together, and the close itself, which <see cref="CloseIntentAsync"/> and the
/// reminder also run.
/// </summary>
/// <remarks>
/// <para>
/// <b>Why one close serves many intents.</b> Every walk of every intent is stamped with
/// the tree's one generation. A close raises it and re-claims it at every partition, so
/// every walk admitted under any older generation is either allocated below the heads the
/// claims return or refused, whichever intent it belongs to. The same heads are therefore
/// valid for the markers of every intent whose walks have ended.
/// </para>
/// <para>
/// <b>What runs where.</b> A report interleaves and touches memory only. The timer and
/// the reminder are ordinary turns of this non-reentrant grain, so a close never
/// interleaves with an open check, another close or a purge.
/// </para>
/// </remarks>
internal sealed partial class TreeRangeDeleteFenceGrain
{
    /// <summary>
    /// How long the fence waits after the last report before it closes the ended intents.
    /// Longer than the gap between two deletes of one sequential caller, so a stepped
    /// delete or a delete loop shares a close, and short against the leaf's own checkpoint
    /// cadence, so an isolated delete's leaves re-arm on the tick they would have.
    /// </summary>
    internal static readonly TimeSpan CloseQuietPeriod = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// The longest an ended intent waits for the fence to fall quiet or for the walks of
    /// other intents to end. It bounds how long a steady stream of deletes keeps ended
    /// markers open, at one close per this interval.
    /// </summary>
    internal static readonly TimeSpan CloseMaxDelay = TimeSpan.FromSeconds(2);

    /// <summary>
    /// How many ended intents are closed at once without waiting further. Half of what a
    /// shard marker retains with their ranges: more closes with the same heads in one step
    /// would evict each other into the marker's un-ranged compacted heads, and every leaf
    /// of the shard would then owe a catch-up read instead of the overlapping ones.
    /// </summary>
    internal const int MaxEndedIntents = HandOffMarkerCore.MaxRetainedCloses / 2;

    /// <summary>
    /// The intents whose walks were reported ended and whose close has not begun. In memory
    /// only: with the activation lost, the reminder closes them at their deadline.
    /// </summary>
    private readonly HashSet<Guid> _ended = [];

    /// <summary>When the oldest report in <see cref="_ended"/> arrived, as a <see cref="Clock"/> timestamp.</summary>
    private long _oldestReport;

    /// <summary>The one-shot timer that runs the coalesced close; registered once, re-armed per report.</summary>
    private IGrainTimer? _closeTimer;

    /// <summary>Test seam for the clock the coalescing delays and the window's idle timeout are measured on.</summary>
    internal TimeProvider Clock { get; set; } = TimeProvider.System;

    /// <inheritdoc />
    public Task EndWalksAsync(Guid intentId)
    {
        if (_ended.Count == 0)
        {
            _oldestReport = Clock.GetTimestamp();
        }

        if (_ended.Add(intentId))
        {
            ArmCoalescedClose(_ended.Count >= MaxEndedIntents ? TimeSpan.Zero : CloseQuietPeriod);
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// The timer's turn: closes every ended intent, unless another intent is still walking
    /// and the oldest report is younger than <see cref="CloseMaxDelay"/>. Waiting for the
    /// walks spares each of them a rejected append and a re-stamp.
    /// </summary>
    private async Task OnCoalescedCloseAsync(CancellationToken cancellationToken)
    {
        if (_ended.Count == 0)
        {
            return;
        }

        if (_ended.Count < MaxEndedIntents
            && AnyIntentWalking()
            && Clock.GetElapsedTime(_oldestReport) < CloseMaxDelay)
        {
            ArmCoalescedClose(CloseMaxDelay);
            return;
        }

        await CloseDueIntentsAsync();
    }

    /// <summary>
    /// Closes, together, every intent that is due: its walks have ended, its deadline has
    /// passed, or an earlier close of it did not finish. A failure is logged and left to the
    /// next report or reminder tick: an open intent costs latency (its markers hold the
    /// overlapping leaves), never data. Writes nothing when no intent is due.
    /// </summary>
    private async Task CloseDueIntentsAsync()
    {
        var now = DateTime.UtcNow.Ticks;
        List<TreeRangeDeleteIntent>? due = null;
        foreach (var intent in Deletes())
        {
            if (intent.Closing || intent.DeadlineUtcTicks <= now || _ended.Contains(intent.IntentId))
            {
                (due ??= []).Add(intent);
            }
        }

        // A report whose intent the fence does not hold has nothing to close: the intent was
        // closed already, or its open never arrived. Reports made from here on, while this
        // close runs, are the next close's.
        _ended.RemoveWhere(id => FindDelete(id) is null);
        _oldestReport = Clock.GetTimestamp();
        if (due is null)
        {
            return;
        }

        try
        {
            await CloseCoreAsync(due);
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "Tree {TreeId}: could not close {Count} range-delete intents; the next close or reminder tick retries (epic #5605).",
                TreeId,
                due.Count);
            if (ex is InconsistentStateException)
            {
                // No request carries this failure out, so nothing else retires an activation
                // whose row another one has written.
                this.DeactivateOnIdle();
            }
        }
    }

    /// <summary>
    /// Closes <paramref name="intents"/> by one fence: marks them closing, durably, in the
    /// write that raises the generation (rule 1), re-claims it once per WAL partition,
    /// closes every marker they opened with the claim heads, and forgets them in the write
    /// that records the claim. A delete under the window opened no marker: its close is
    /// recorded in the window, over its own range, in that same write (#6941). An intent some
    /// shard root could not close stays closing, and the failure is thrown once the others are
    /// recorded.
    /// </summary>
    private async Task CloseCoreAsync(IReadOnlyList<TreeRangeDeleteIntent> intents)
    {
        await MarkClosingAsync(intents);
        var heads = await ClaimEverywhereAsync(persistClaim: false);

        var window = state.State.Window;
        var underWindow = new bool[intents.Count];
        var closes = new Task[intents.Count];
        for (var i = 0; i < closes.Length; i++)
        {
            underWindow[i] = window?.Deletes.ContainsKey(intents[i].IntentId) is true;
            closes[i] = underWindow[i] ? Task.CompletedTask : CloseMarkersAsync(intents[i], heads);
        }

        var allClosed = Task.WhenAll(closes);
        await allClosed.ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext | ConfigureAwaitOptions.SuppressThrowing);

        var closed = 0;
        for (var i = 0; i < closes.Length; i++)
        {
            if (!closes[i].IsCompletedSuccessfully)
            {
                continue;
            }

            if (underWindow[i])
            {
                window!.Deletes.Remove(intents[i].IntentId);
                window.LastUsedUtcTicks = Clock.GetUtcNow().UtcTicks;
                HandOffMarkerCore.Close(window, MarkerToken(intents[i].IntentId), heads);
            }
            else
            {
                state.State.Intents.Remove(intents[i].IntentId);
            }

            closed++;
        }

        if (closed > 0)
        {
            try
            {
                await WriteRowAsync();
            }
            catch
            {
                // The row still holds them, closing: keep them here too, so the reminder is
                // not unregistered over a row that names them.
                for (var i = 0; i < closes.Length; i++)
                {
                    if (!closes[i].IsCompletedSuccessfully)
                    {
                        continue;
                    }

                    if (underWindow[i])
                    {
                        window!.Deletes[intents[i].IntentId] = intents[i];
                    }
                    else
                    {
                        state.State.Intents[intents[i].IntentId] = intents[i];
                    }
                }

                throw;
            }

            for (var i = 0; i < closed; i++)
            {
                LatticeMetrics.RecordHandOffMarker(LatticeMetrics.HandOffKindRangeDelete, opened: false, TreeId);
            }
        }

        await allClosed;
    }

    /// <summary>
    /// Rule 1: marks <paramref name="intents"/> closing, durably, before the close's first
    /// re-claim, with the generation it will claim raised once in the same write, so a
    /// re-driven close claims the same one. Intents an interrupted close already marked need
    /// no further raise: every walk of theirs was admitted below the generation it raised.
    /// </summary>
    private async Task MarkClosingAsync(IReadOnlyList<TreeRangeDeleteIntent> intents)
    {
        List<TreeRangeDeleteIntent>? marked = null;
        foreach (var intent in intents)
        {
            if (!intent.Closing)
            {
                intent.Closing = true;
                (marked ??= new List<TreeRangeDeleteIntent>(intents.Count)).Add(intent);
            }
        }

        if (marked is not null)
        {
            var generation = state.State.Generation;
            state.State.Generation = Math.Max(generation, state.State.ClaimedGeneration) + 1;
            try
            {
                await WriteRowAsync();
            }
            catch
            {
                // Not known durable, so not closing: a later close marks them again.
                state.State.Generation = generation;
                foreach (var intent in marked)
                {
                    intent.Closing = false;
                }

                throw;
            }
        }

        foreach (var intent in intents)
        {
            _ended.Remove(intent.IntentId);
        }
    }

    private Task CloseMarkersAsync(TreeRangeDeleteIntent intent, long[] heads)
    {
        var token = MarkerToken(intent.IntentId);
        var closes = new Task[intent.Shards.Length];
        for (var i = 0; i < closes.Length; i++)
        {
            closes[i] = ShardRoot(intent.Shards[i]).CloseHandOffMarkerAsync(token, heads);
        }

        return Task.WhenAll(closes);
    }

    private bool AnyIntentWalking()
    {
        foreach (var intent in Deletes())
        {
            if (!intent.Closing && !_ended.Contains(intent.IntentId))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Arms the coalesced close after <paramref name="delay"/>, never later than
    /// <see cref="CloseMaxDelay"/> after the oldest report. A failure to register the timer
    /// leaves the ended intents to the reminder.
    /// </summary>
    private void ArmCoalescedClose(TimeSpan delay)
    {
        var remaining = CloseMaxDelay - Clock.GetElapsedTime(_oldestReport);
        var due = remaining < delay ? remaining : delay;
        if (due < TimeSpan.Zero)
        {
            due = TimeSpan.Zero;
        }

        try
        {
            if (_closeTimer is { } timer)
            {
                timer.Change(due, Timeout.InfiniteTimeSpan);
                return;
            }

            _closeTimer = this.RegisterGrainTimer(
                OnCoalescedCloseAsync,
                new GrainTimerCreationOptions(dueTime: due, period: Timeout.InfiniteTimeSpan));
        }
        catch (Exception ex)
        {
            logger.LogDebug(
                ex,
                "Tree {TreeId}: could not arm the coalesced range-delete close; the reminder closes the ended intents at their deadline (#6940).",
                TreeId);
        }
    }

    /// <summary>Forgets every report and stops the pending close: the intents they name are dropped with the state.</summary>
    private void CancelCoalescedClose()
    {
        _ended.Clear();
        _closeTimer?.Dispose();
        _closeTimer = null;
    }
}
