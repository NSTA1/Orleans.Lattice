using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The fence's range-delete window (#6941): one marker token per burst of deletes, opened
/// over the whole key range on every shard root, which the fence's own row refines
/// (<see cref="TreeRangeDeleteWindow"/>). A delete under an open window writes the fence's
/// row and no marker, so a burst costs one open and one close per shard instead of one pair
/// per delete.
/// </summary>
/// <remarks>
/// <b>Coverage is each delete's own shard list.</b> A delete is handed the generation only
/// once this activation knows the token is open on every shard it fans out to, so a shard an
/// adaptive split or a reshard adds during the burst is covered before the first walk that
/// reaches it.
/// </remarks>
internal sealed partial class TreeRangeDeleteFenceGrain
{
    /// <summary>
    /// The shards this activation has itself seen the window's token open on. In memory: a
    /// new activation asks every shard again, which writes nothing where it is open already.
    /// Forgotten when a window ends and on an ETag conflict (<see cref="WriteRowAsync"/>).
    /// </summary>
    private readonly HashSet<int> _windowShards = [];

    private TimeSpan WindowIdleTimeout => optionsResolver.GetConfiguredOptions(TreeId).RangeDeleteWindowIdleTimeout;

    /// <summary>
    /// Writes the fence's row. On an ETag conflict another activation has written it, and may
    /// have closed the window's token, so nothing this activation confirmed holds any more. A
    /// delete is handed a generation only after such a write of its own has succeeded, so a
    /// stale set is never used even before the runtime retires the activation.
    /// </summary>
    private async Task WriteRowAsync()
    {
        try
        {
            await state.WriteStateAsync();
        }
        catch (InconsistentStateException)
        {
            _windowShards.Clear();
            throw;
        }
    }

    /// <summary>Whether <paramref name="intentId"/> is the window's own token, which no delete owns.</summary>
    private bool IsWindowToken(Guid intentId) => state.State.Window is { } window && window.IntentId == intentId;

    /// <summary>Finds a delete's intent, under the window or on its own markers.</summary>
    private TreeRangeDeleteIntent? FindDelete(Guid intentId)
    {
        if (state.State.Window is { } window && window.Deletes.TryGetValue(intentId, out var under))
        {
            return under;
        }

        return !IsWindowToken(intentId) && state.State.Intents.TryGetValue(intentId, out var intent) ? intent : null;
    }

    /// <summary>Every delete's intent: those on their own markers, then those under the window.</summary>
    private IEnumerable<TreeRangeDeleteIntent> Deletes()
    {
        foreach (var intent in state.State.Intents.Values)
        {
            if (!IsWindowToken(intent.IntentId))
            {
                yield return intent;
            }
        }

        if (state.State.Window is { } window)
        {
            foreach (var intent in window.Deletes.Values)
            {
                yield return intent;
            }
        }
    }

    /// <summary>
    /// Opens <paramref name="intent"/> under the window, opening the window first if none is
    /// open: one write that records the delete, the shards the token must cover and the
    /// token's deadline, then the token on every shard this activation has not confirmed.
    /// </summary>
    private async Task OpenUnderWindowAsync(TreeRangeDeleteIntent intent, int[] shards)
    {
        if (state.State.Window is { Closing: true })
        {
            await CloseWindowAsync();
        }

        var window = state.State.Window;
        if (window is null)
        {
            _windowShards.Clear();
            window = new TreeRangeDeleteWindow { IntentId = Guid.NewGuid() };
            state.State.Window = window;
            state.State.Intents[window.IntentId] = new TreeRangeDeleteIntent { IntentId = window.IntentId };
        }

        var token = state.State.Intents[window.IntentId];
        token.Shards = Union(token.Shards, shards);
        token.DeadlineUtcTicks = Math.Max(
            token.DeadlineUtcTicks,
            intent.DeadlineUtcTicks == long.MaxValue ? long.MaxValue : intent.DeadlineUtcTicks + 1);
        window.Deletes[intent.IntentId] = intent;
        window.LastUsedUtcTicks = Clock.GetUtcNow().UtcTicks;
        HandOffMarkerCore.Open(window, MarkerToken(intent.IntentId), intent.StartInclusive, intent.EndExclusive);

        // Before any token opens: a crash leaves the delete and the shards for the reminder.
        await WriteRowAsync();
        await EnsureReminderAsync();
        await ConfirmWindowTokenAsync(window.IntentId, shards);
    }

    /// <summary>Opens the window's token on each of <paramref name="shards"/> this activation has not seen it open on.</summary>
    private async Task ConfirmWindowTokenAsync(Guid windowIntentId, int[] shards)
    {
        List<Task>? opens = null;
        var token = MarkerToken(windowIntentId);
        foreach (var shard in shards)
        {
            if (!_windowShards.Contains(shard))
            {
                (opens ??= new List<Task>(shards.Length)).Add(OpenOnShardAsync(shard));
            }
        }

        if (opens is not null)
        {
            await Task.WhenAll(opens);
        }

        async Task OpenOnShardAsync(int shard)
        {
            await ShardRoot(shard).OpenHandOffMarkerAsync(token, null, null);
            _windowShards.Add(shard);
        }
    }

    /// <summary>
    /// The reminder's part: finishes an interrupted window close, and closes a window no
    /// delete has used for <see cref="LatticeOptions.RangeDeleteWindowIdleTimeout"/>.
    /// </summary>
    private async Task CloseIdleWindowAsync()
    {
        if (state.State.Window is not { } window)
        {
            return;
        }

        if (!window.Closing
            && (window.Deletes.Count > 0 || Clock.GetUtcNow().UtcTicks - window.LastUsedUtcTicks < WindowIdleTimeout.Ticks))
        {
            return;
        }

        try
        {
            await CloseWindowAsync();
        }
        catch (Exception ex)
        {
            // The token stays open, refined by this row where a shard root reads it.
            logger.LogWarning(
                ex,
                "Tree {TreeId}: could not close its range-delete window; the next delete or reminder tick retries (#6941).",
                TreeId);
            if (ex is InconsistentStateException)
            {
                this.DeactivateOnIdle();
            }
        }
    }

    /// <summary>
    /// Closes the window: marks it closing, durably, then hands its closes, each over its own
    /// range, and its compacted heads to every shard root in the marker write that removes the
    /// token, then forgets it. Called only with no delete open under it. It claims nothing: the
    /// close of each delete already fenced every walk that delete stamped.
    /// </summary>
    private async Task CloseWindowAsync()
    {
        var window = state.State.Window!;
        var intent = state.State.Intents[window.IntentId];
        if (!window.Closing)
        {
            window.Closing = true;
            try
            {
                await WriteRowAsync();
            }
            catch
            {
                window.Closing = false;
                throw;
            }
        }

        var token = MarkerToken(window.IntentId);
        var closes = new Task[intent.Shards.Length];
        for (var i = 0; i < closes.Length; i++)
        {
            closes[i] = CloseWindowOnShardAsync(ShardRoot(intent.Shards[i]), token, window);
        }

        await Task.WhenAll(closes);
        state.State.Window = null;
        state.State.Intents.Remove(window.IntentId);
        try
        {
            await WriteRowAsync();
        }
        catch
        {
            state.State.Window = window;
            state.State.Intents[window.IntentId] = intent;
            throw;
        }

        _windowShards.Clear();
    }

    /// <summary>
    /// Closes the window's token on one shard root. One hosted by an older build does not know
    /// the hand-over; only on that definite failure is the token closed as an ordinary one,
    /// over the whole key range, with the highest heads the window holds.
    /// </summary>
    private static async Task CloseWindowOnShardAsync(IShardRootGrain shard, string token, TreeRangeDeleteWindow window)
    {
        try
        {
            await shard.CloseRangeDeleteWindowAsync(token, window.Closes, window.CompactedHeads);
        }
        catch (Exception ex) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(ex))
        {
            await shard.CloseHandOffMarkerAsync(token, HandOffMarkerCore.RequiredHeads(window, null, null));
        }
    }

    private static int[] Union(int[] held, int[] added)
    {
        var missing = 0;
        foreach (var shard in added)
        {
            if (!held.AsSpan().Contains(shard))
            {
                missing++;
            }
        }

        return missing == 0 ? held : [.. held.Union(added)];
    }
}
