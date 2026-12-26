using System.Diagnostics;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Range reads of a leaf that is dividing (#6966).
/// </summary>
/// <remarks>
/// A division moves rows to a new sibling before this leaf narrows its range, and only
/// later does a parent route to the sibling. Until this leaf narrows, a scan or a count
/// takes it to answer for the whole range it declares: it ends there, resumes at its high
/// bound, or treats the sibling as a leaf that has no place in the chain. So it does answer
/// for all of it: its own rows, and the sibling's for the half that is moving.
/// <para>
/// Only for a shard root that says it understands such an answer
/// (<see cref="LatticeDividingReadContext"/>). Any other caller gets this leaf's own rows.
/// </para>
/// <para>
/// Its own rows are read first. A row is on the sibling before it leaves this leaf, so none
/// falls between the two reads, and a row this leaf still holds, a tombstone included, decides
/// the key. It is at least as new as the sibling's copy: a value that lands here after its key's
/// row has moved is stored on the sibling (#7047).
/// </para>
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>When this activation last narrowed after a division, or when it started.</summary>
    private long _lastDivided = Stopwatch.GetTimestamp();

    /// <summary>
    /// The sibling a division in flight is moving rows to and the first key it moves, when a
    /// read that ends at <paramref name="endExclusive"/> reaches that half.
    /// </summary>
    private bool TryGetMovingHalf(string? endExclusive, out GrainId sibling, out string from)
    {
        sibling = default;
        from = string.Empty;

        // No row leaves here before the chain names the sibling, and until its birth it
        // must not be called (issues #4654 and #4775).
        if (!HasInterruptedSplit
            || state.State.SplitSiblingId is not { } movingTo
            || state.State.NextSibling != movingTo
            || state.State.SplitKey is not { } splitKey
            || (endExclusive is not null && string.CompareOrdinal(splitKey, endExclusive) >= 0)
            || !LatticeDividingReadContext.IsActive)
        {
            return false;
        }

        sibling = movingTo;
        from = splitKey;
        return true;
    }

    /// <summary>The link that goes with a range read this leaf answered in the same turn.</summary>
    private LeafChainLink CurrentReadLink() => new()
    {
        KeyRange = CurrentKeyRange(),
        NextSibling = state.State.NextSibling,
        Dividing = TryGetMovingHalf(null, out _, out _),
    };

    /// <summary>The link that goes with an answer for this leaf's own rows only.</summary>
    private LeafChainLink CurrentOwnRowsLink() => new()
    {
        KeyRange = CurrentKeyRange(),
        NextSibling = state.State.NextSibling,
        NextBeginsBelowHigh = HasInterruptedSplit && LastDivisionSibling is not null,
    };

    /// <summary>
    /// The keys in [<paramref name="from"/>, <paramref name="to"/>) that this leaf's own rows
    /// decide, live or not. Read in the same turn as the rows themselves.
    /// </summary>
    private HashSet<string> OwnDecisions(
        string from,
        string? to,
        Dictionary<Guid, TxStatus> outcomes,
        Dictionary<string, (Guid txid, LwwValue<byte[]> value)> pendingKeys,
        long nowTicks)
    {
        var decided = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (windowStart, windowEnd) in Cache.GetFullScanWindowsWithoutHydrating())
        {
            if (!OrdinalStrings.TryIntersectBounds(windowStart, windowEnd, from, to, out var start, out var end))
            {
                continue;
            }

            foreach (var (key, _) in Cache.EnumerateRange(start, end))
            {
                decided.Add(key);
            }
        }

        // A prepared write this read surfaced or hid is decided too. Any other leaves the
        // key to its committed row, which may have moved.
        foreach (var (key, pending) in pendingKeys)
        {
            if (string.CompareOrdinal(key, from) >= 0
                && AtomicVisibilityGate.ResolveKey(
                    ResolveReadOutcome(outcomes, pending.txid, pendingKeys.Count),
                    IsRecentlyTerminal(pending.txid),
                    pending.value.IsTombstone || pending.value.IsExpired(nowTicks))
                    is PendingReadOutcome.Hidden or PendingReadOutcome.SurfacePrepared)
            {
                decided.Add(key);
            }
        }

        return decided;
    }

    /// <summary>
    /// Adds to <paramref name="rows"/> what the moving half's new owner answers for the keys
    /// this leaf does not decide itself, in key order. Returns the leaf after the last one
    /// asked when their answers together reach this leaf's upper bound, otherwise
    /// <see langword="null"/>.
    /// </summary>
    private async Task<GrainId?> AddMovedRowsAsync<TRow>(
        List<TRow> rows,
        HashSet<string> decided,
        GrainId sibling,
        string from,
        string? endExclusive,
        Func<IBPlusLeafGrain, string, Task<(List<TRow> Rows, LeafChainLink Link)>> read,
        Func<TRow, string> keyOf)
    {
        // This answer rests on another leaf's rows, which can change without this leaf's
        // revision changing, so no later walk may be served it again.
        PublishLeafTransactionalRead(context.GrainId);
        var declaredHigh = state.State.HighKeyExclusive;
        var high = OrdinalStrings.MinBound(declaredHigh, endExclusive);
        LeafChainLink link;
        while (true)
        {
            var leaf = grainFactory.GetGrain<IBPlusLeafGrain>(sibling);
            (var moved, link) = await read(leaf, from);
            foreach (var row in moved)
            {
                if (decided.Add(keyOf(row)))
                {
                    rows.Add(row);
                }
            }

            // The sibling may have divided in turn, and answers only for what it kept.
            if (link.KeyRange.HighKeyExclusive is not { } covered
                || link.NextSibling is not { } next
                || string.CompareOrdinal(covered, from) <= 0
                || (high is not null && string.CompareOrdinal(covered, high) >= 0))
            {
                break;
            }

            sibling = next;
            from = covered;
        }

        rows.Sort((a, b) => string.CompareOrdinal(keyOf(a), keyOf(b)));
        PublishLeafTransactionalRead(context.GrainId);
        return declaredHigh is not null && !link.Dividing && link.KeyRange.HighKeyExclusive == declaredHigh
            ? link.NextSibling
            : null;
    }
}
