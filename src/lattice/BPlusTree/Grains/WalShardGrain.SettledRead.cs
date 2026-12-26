namespace Orleans.Lattice.BPlusTree.Grains;

internal sealed partial class WalShardGrain
{
    /// <inheritdoc />
    public async ValueTask<WalShardPage> ReadSettledAsync(
        long fromSequence,
        long toSequenceInclusive,
        int maxEntries,
        WalKeyFilter filter,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.RangeRead);
        ArgumentOutOfRangeException.ThrowIfNegative(fromSequence);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxEntries, 1);
        EnsureInitialized();

        // Taken together, before the read: a record that is settled now stays settled, and an
        // append that settles during the read is one the reader need not see.
        var open = new List<(long Start, long EndExclusive)>();
        long through;
        lock (_stateGate)
        {
            through = Math.Min(toSequenceInclusive, _highestStored);
            foreach (var slot in _inFlight)
            {
                open.Add((slot.StartOffset, slot.EndOffsetExclusive));
            }

            AbandonedWindows()?.CopyUnsettledTo(open);
        }

        open.Sort();
        var from = fromSequence;
        foreach (var (start, endExclusive) in open)
        {
            if (from < start)
            {
                var page = await ReadUpToAsync(Math.Min(through, start - 1));
                if (page.Entries.Count != 0)
                {
                    return page;
                }
            }

            from = Math.Max(from, endExclusive);
        }

        var last = await ReadUpToAsync(through);
        return last.Entries.Count != 0 ? last : WalShardPage.Empty(Math.Max(from, through + 1));

        async ValueTask<WalShardPage> ReadUpToAsync(long upperInclusive) =>
            from > upperInclusive
                ? WalShardPage.Empty(from)
                : await ReadFilteredWindowAsync(from, upperInclusive, maxEntries, filter, cancellationToken);
    }
}
