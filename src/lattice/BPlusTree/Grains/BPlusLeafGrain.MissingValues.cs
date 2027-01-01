using Microsoft.Extensions.Logging;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Gets the value of a committed batch that this leaf refuses reads for (issue #7128).
/// </summary>
/// <remarks>
/// A division leaves the prepares of the keys it moves on the old leaf, and the batch's end brings their
/// values to the new one. If the batch's coordinator is lost, that takes until its reminder resumes it. Until then
/// the new leaf can only refuse reads of such a key. So it asks the old leaf to carry the batch out now, which
/// sends the values the way an opening leaf hands them on.
/// <para>
/// A read never waits for this: it is refused and asked again as before, and finds the value then. The
/// leaf that holds the prepare is to the left, because a division moves keys right only.
/// </para>
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>How long reads are refused before the leaf asks. A batch's end normally comes within milliseconds.</summary>
    private static readonly TimeSpan FirstPauseBeforeAsking = TimeSpan.FromSeconds(1);

    private static readonly TimeSpan LongestPauseBeforeAsking = TimeSpan.FromSeconds(16);

    /// <summary>How many leaves are asked at most in one go.</summary>
    private const int MostLeavesAsked = 16;

    /// <summary>Measures how long reads have been refused. A test replaces it.</summary>
    internal TimeProvider MissingValueClock { get; set; } = TimeProvider.System;

    private sealed class MissingValue
    {
        internal required long RefusedSince { get; set; }
        internal TimeSpan Pause { get; set; } = FirstPauseBeforeAsking;
        internal bool IsAsking { get; set; }
    }

    private Dictionary<Guid, MissingValue>? _missingValues;

    /// <summary>
    /// A read is refused because the value of the committed <paramref name="batch"/> is missing. Asks for it
    /// in the background, once at a time and with a growing pause, however many reads are refused.
    /// </summary>
    private void NoteMissingValue(Guid batch)
    {
        if (!(_missingValues ??= []).TryGetValue(batch, out var missing))
        {
            _missingValues[batch] = new() { RefusedSince = MissingValueClock.GetTimestamp() };
            return;
        }

        if (missing.IsAsking || MissingValueClock.GetElapsedTime(missing.RefusedSince) < missing.Pause)
            return;
        missing.IsAsking = true;
        _ = AskForMissingValueAsync(batch, missing);
    }

    /// <summary>How long reads of a key are refused before the leaf says so in the log.</summary>
    internal static readonly TimeSpan LastingRefusal = TimeSpan.FromMinutes(1);

    private const int MaxKeysRefused = 1_000;
    private const long RefusalReported = long.MinValue;

    /// <summary>Since when reads of a key have been refused for a batch.</summary>
    private Dictionary<(string Key, Guid Batch), long>? _keysRefusedSince;

    /// <summary>
    /// Warns once if reads of <paramref name="key"/> have been refused for more than <see cref="LastingRefusal"/>, and none has
    /// gone through. The value may never come: a leaf of v10.6.0 does not pass on what a batch did to a key it has handed over
    /// (issue #6990). The refusal itself names no key, and it fails a read of many keys as a whole.
    /// </summary>
    private void ReportLastingRefusal(string key, Guid batch)
    {
        if (!(_keysRefusedSince ??= []).TryGetValue((key, batch), out var since))
        {
            if (_keysRefusedSince.Count >= MaxKeysRefused)
                _keysRefusedSince.Clear();
            _keysRefusedSince[(key, batch)] = MissingValueClock.GetTimestamp();
            return;
        }

        if (since == RefusalReported || MissingValueClock.GetElapsedTime(since) < LastingRefusal)
            return;
        _keysRefusedSince[(key, batch)] = RefusalReported;
        ResolveLogger()?.LogWarning(
            "Leaf {Leaf} of tree {TreeId} has refused reads of key {Key} for more than a minute. The atomic batch {TransactionId} has "
            + "committed and changed the key, and that value has not come here. A read of many keys fails too if this key is among them. "
            + "If this goes on, write the key again: the new value is read at once.",
            context.GrainId, state.State.TreeId, key, batch);
    }

    private async Task AskForMissingValueAsync(Guid batch, MissingValue missing)
    {
        // Not the refused read's: this flow is the leaf's own.
        RequestContext.Clear();
        try
        {
            // This leaf first: it refuses scans while it holds the prepare of a key that it has given away.
            GrainId? next = context.GrainId;
            for (var asked = 0; asked < MostLeavesAsked && next is { } leaf; asked++)
            {
                next = await grainFactory.GetGrain<IBPlusLeafGrain>(leaf).CarryOutCommittedBatchAsync(batch);
                if (!Markers().Any(marked => marked.Value.Contains(batch) && AwaitsValue(batch, marked.Key)))
                    break;
            }
        }
        catch (Exception fault)
        {
            // Also from a leaf of an older build, which does not know the call. The batch's end brings the value.
            ResolveLogger()?.LogDebug(fault, "Leaf {Leaf} of tree {TreeId} could not get the values of the committed atomic batch {TransactionId} yet.",
                context.GrainId, state.State.TreeId, batch);
        }

        missing.RefusedSince = MissingValueClock.GetTimestamp();
        missing.Pause = missing.Pause * 2 is var longer && longer < LongestPauseBeforeAsking ? longer : LongestPauseBeforeAsking;
        missing.IsAsking = false;
    }

    /// <inheritdoc />
    public async Task<GrainId?> CarryOutCommittedBatchAsync(Guid transactionId)
    {
        await AwaitReplayBarrierAsync();
        EnsureInternalOrigin(LatticeOperation.Write);
        await CarryOutDeletesToldOfAsync(transactionId);
        if (_pendingTx?.ContainsKey(transactionId) != true || await GetRegistryTreeIdAsync() is not { } registryTreeId)
            return state.State.PrevSibling;

        // Asked here and not told by the caller. A commit on record counts as for an opening, also once it is no longer
        // reported to readers: they wait for this value, and nobody else may bring it any more.
        if (await RegistryOf(registryTreeId, transactionId).GetStatusForSettlementAsync(transactionId) != TxStatus.Committed
            || _pendingTx?.TryGetValue(transactionId, out var bucket) != true)
        {
            return state.State.PrevSibling;
        }

        // As when an opening leaf finds the batch's end: the keys that moved are handed on with their own
        // changes, not with whole values, so a delete that came between is not undone.
        using var _mutationScope = EnterMutationScope();
        string[] keys = [.. bucket!.Keys];
        await ApplyAheadOfItsEndAsync(transactionId, asReplay: true);
        var visibleStamp = HybridLogicalClock.Zero;
        foreach (var key in keys)
        {
            if (DeclaresKey(key) && Cache.TryGetRow(key, out var row) && row.Timestamp > visibleStamp)
                visibleStamp = row.Timestamp;
        }

        PublishVersionAdvance(visibleStamp);
        await PublishDigestUpwardInlineAsync();
        return state.State.PrevSibling;
    }

    /// <summary>
    /// The batch deletes keys that came here with a change made beside it, and this leaf was told what stays of them (issue #7131). It needs nothing more, and the leaf before may
    /// have ended the batch already and pass on nothing.
    /// </summary>
    private async Task CarryOutDeletesToldOfAsync(Guid batch)
    {
        string[] keys = [.. (_preparesOpenElsewhere ?? []).Where(open => open.Key.Batch == batch && open.Value.Deletes && ChangesNewerRow(batch, open.Key.Key)).Select(static open => open.Key.Key)];
        if (keys.Length == 0)
            return;
        using var _mutationScope = EnterMutationScope();
        foreach (var key in keys)
            await ApplyDecidedDeletesOfElsewhereAsync(key);
        await PublishDigestUpwardInlineAsync();
    }

    /// <summary>Whether the key has a marker of the batch and its value has not come: a read of it is refused once the batch has committed.</summary>
    private bool AwaitsValue(Guid batch, string key) =>
        TryGetShadowedSagas(key, out var batches)
        && batches.Contains(batch)
        && !IsTerminalWitnessed(batch, key)
        && !HasTakenIn(key, Cache.TryPeekRow(key, out var row, out _) ? row.Timestamp : default, batch);

    /// <summary>
    /// Removes the batch's markers of <paramref name="keys"/>, whose values have come. A leaf that hands on what
    /// it holds need not hold all of the batch, so the markers of other keys stay.
    /// </summary>
    private void ClearSagaShadow(Guid batch, IEnumerable<string> keys)
    {
        foreach (var key in keys)
        {
            ForgetBatchOpenElsewhere(batch, key);
            if (_shadowMarkerStamps?.TryGetValue(key, out var stamps) == true && stamps.Remove(batch) && stamps.Count == 0)
                _shadowMarkerStamps.Remove(key);
            if (_shadowedSagas?.TryGetValue(key, out var batches) == true && batches.Remove(batch) && batches.Count == 0)
                _shadowedSagas.Remove(key);
        }

        if ((_scansRefusedFor?.ContainsKey(batch) == true || _missingValues?.ContainsKey(batch) == true) && !Markers().Any(marked => marked.Value.Contains(batch)))
        {
            _scansRefusedFor?.Remove(batch);
            _missingValues?.Remove(batch);
        }
    }
}
