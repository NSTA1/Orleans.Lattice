using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The chain of leaves a write was forwarded through before its authoring leaf was linked
/// (#5837, condition 4 and F2'), carried in the request context so the leaf grain
/// interface is unchanged and a build that does not read it ignores it. Each hop is a
/// (forwarder, narrow tag) pair, the tag being the id of the split sibling the forwarder's
/// narrow moved the key to (X2). The authoring leaf's append fence copies the chain into
/// its <see cref="WalAppendStamp"/>; the WAL shard attributes the record to every hop,
/// and only the first hop's narrow may ever be excluded from a reader's foreign high.
/// </summary>
/// <remarks>
/// A chain holds at most <see cref="WalAppendStamp.MaxForwardHops"/> hops. A forward past
/// that bound replaces it with the empty overflow marker, and a write carrying the marker
/// is appended unstamped, which every leaf sharing the partition is reported (C4); it is
/// never stamped with a truncated chain. Only a forward allocates: the chain is copied on
/// each hop, and an append that was not forwarded reads one absent context entry.
/// </remarks>
internal static class WalForwardChain
{
    /// <summary>The request-context key the chain travels under.</summary>
    internal const string ContextKey = "lattice.wal.fwd";

    private static readonly Guid[] Overflow = [];

    /// <summary>
    /// The leaf key <paramref name="leaf"/> is attributed under: its Guid key, or empty for
    /// a grain id that has none, whose forward is then not attributed.
    /// </summary>
    internal static Guid KeyOf(GrainId leaf) => leaf.TryGetGuidKey(out var key, out _) ? key : Guid.Empty;

    /// <summary>The chain of the call in flight, or <see langword="null"/> when it was not forwarded.</summary>
    internal static Guid[]? Current => RequestContext.Get(ContextKey) as Guid[];

    /// <summary><paramref name="chain"/> with a hop through <paramref name="forwarder"/> under <paramref name="tag"/> appended, or the overflow marker past the bound.</summary>
    internal static Guid[] Extend(Guid[]? chain, Guid forwarder, Guid tag)
    {
        if (chain is { Length: 0 })
        {
            return chain;
        }

        var hops = (chain?.Length ?? 0) / 2;
        if (hops >= WalAppendStamp.MaxForwardHops)
        {
            return Overflow;
        }

        var next = new Guid[(hops + 1) * 2];
        chain?.CopyTo(next, 0);
        next[hops * 2] = forwarder;
        next[(hops * 2) + 1] = tag;
        return next;
    }

    /// <summary>
    /// The request-context key of every leaf that has forwarded the write, in order (issue #7084). Apart from the
    /// chain, which forgets its hops past <see cref="WalAppendStamp.MaxForwardHops"/>.
    /// </summary>
    internal const string VisitedKey = "lattice.wal.fwd.visited";

    /// <summary>
    /// <paramref name="visited"/> with <paramref name="forwarder"/> added. Fails when it has forwarded the write twice
    /// already: a leaf sends a key above its range to the right and one below it to the left, so a leaf missing from
    /// the chain between two others would send a write for one of its keys back and forth for ever, and its shard would
    /// wait for it. One return is right: the leaf on the left can take over an empty neighbour's range meanwhile. A
    /// long way through many leaves is right too, so the hops are not counted.
    /// </summary>
    private static Guid[] Visit(Guid[]? visited, Guid forwarder)
    {
        if (visited is null)
            return [forwarder];

        if (visited.Count(leaf => leaf == forwarder) >= 2)
        {
            throw new InvalidOperationException(
                $"The leaf chain names no leaf that owns a key of this write: it has come back to leaf {forwarder} twice (issue #7084). The write was not carried out for that key.");
        }

        return [.. visited, forwarder];
    }

    /// <summary>
    /// Runs <paramref name="call"/>, a forward of a write to the sibling
    /// <paramref name="tag"/>'s narrow moved it to, with this hop added to the chain.
    /// </summary>
    internal static async Task<T> ForwardAsync<T>(Guid forwarder, Guid tag, Func<Task<T>> call)
    {
        if (forwarder == Guid.Empty)
        {
            return await call();
        }

        var previous = RequestContext.Get(ContextKey);
        var visited = RequestContext.Get(VisitedKey);
        RequestContext.Set(VisitedKey, Visit(visited as Guid[], forwarder));
        RequestContext.Set(ContextKey, Extend(previous as Guid[], forwarder, tag));
        try
        {
            return await call();
        }
        finally
        {
            Restore(ContextKey, previous);
            Restore(VisitedKey, visited);
        }
    }

    private static void Restore(string key, object? previous)
    {
        if (previous is null)
        {
            RequestContext.Remove(key);
        }
        else
        {
            RequestContext.Set(key, previous);
        }
    }

    /// <summary>The <see cref="ForwardAsync{T}"/> of a forward that returns no value.</summary>
    internal static Task ForwardAsync(Guid forwarder, Guid tag, Func<Task> call) =>
        ForwardAsync(forwarder, tag, async () =>
        {
            await call();
            return true;
        });

    /// <summary>
    /// Copies <paramref name="chain"/> into <paramref name="stamp"/>. Returns
    /// <see langword="false"/> for an overflowed chain, whose write must be appended
    /// unstamped.
    /// </summary>
    internal static bool TryApply(ref WalAppendStamp stamp, Guid[]? chain)
    {
        if (chain is null)
        {
            return true;
        }

        if (chain.Length == 0)
        {
            return false;
        }

        stamp = stamp with
        {
            Forwarder = chain[0],
            ForwarderTag = chain[1],
            Forwarder2 = chain.Length >= 4 ? chain[2] : Guid.Empty,
            ForwarderTag2 = chain.Length >= 4 ? chain[3] : Guid.Empty,
            Forwarder3 = chain.Length >= 6 ? chain[4] : Guid.Empty,
            ForwarderTag3 = chain.Length >= 6 ? chain[5] : Guid.Empty,
        };
        return true;
    }
}
