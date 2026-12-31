using Orleans.Lattice.Primitives;

namespace Orleans.Lattice;

/// <summary>
/// The change that takes away all that a counter, set, map, register, sequence or flag shows now. A batch that deletes such a key in a replicated tree stages it instead
/// of the delete (issue #7192). Another cluster cannot tell which part of its row an older delete has seen. It adds this as any other change, so the order in which the clusters hear of things does not
/// matter, and what the deleting cluster had not seen stays. A kind that only grows has none.
/// </summary>
internal static class CrdtRemoval
{
    /// <summary>
    /// Begins the replica names under which a removal is entered, so that it never meets a caller's own. In a counter, <c>lattice-removal:a</c> stands for what was taken away of replica <c>a</c>.
    /// </summary>
    internal const string Reserved = "lattice-removal:";

    /// <summary>
    /// What is taken away goes along. A cluster of v10.6.0 can have dropped an older increase with a delete of its own: it gets that back with its removal, and does not fall below zero.
    /// </summary>
    internal static PnCounterDelta Of(PnCounter seen)
    {
        PnCounterDelta removal = new() { Increments = new(StringComparer.Ordinal), Decrements = new(StringComparer.Ordinal) };
        Enter(seen.Increments, seen.Decrements, removal.Increments, removal.Decrements);
        Enter(seen.Decrements, seen.Increments, removal.Decrements, removal.Increments);
        return removal;

        static void Enter(Dictionary<string, long> counted, Dictionary<string, long> against, Dictionary<string, long> again, Dictionary<string, long> removed)
        {
            foreach (var (replica, amount) in counted)
            {
                var name = Reserved + replica;
                if (replica.StartsWith(Reserved, StringComparison.Ordinal) || against.GetValueOrDefault(name) >= amount)
                    continue;
                again[replica] = amount;
                removed[name] = amount;
            }
        }
    }

    internal static OrSetDelta Of(OrSet seen) => new() { Adds = [], Removes = LiveDots(seen.Adds, seen.Tombstones) };

    internal static RwSetDelta Of(RwSet seen, string replica)
    {
        var dot = Next(ObservedRemoveDots.NextCounter(seen, replica), replica);
        return new() { Adds = [], Tombstones = [], Removes = [.. seen.Elements().Select(element => new OrSetDeltaDot { Element = element, ReplicaId = dot.ReplicaId, Counter = dot.Counter })] };
    }

    internal static OrMapDelta<TKey, TValue> Of<TKey, TValue>(OrMap<TKey, TValue> seen)
        where TKey : notnull
        where TValue : ICrdt<TValue>, new()
    {
        List<OrMapDeltaTombstone<TKey>> removes = [];
        foreach (var (key, entries) in seen.Adds)
        {
            seen.Tombstones.TryGetValue(key, out var gone);
            foreach (var entry in entries)
            {
                if (gone?.Contains(new() { ReplicaId = entry.ReplicaId, Counter = entry.Counter }) != true)
                    removes.Add(new() { Key = key, ReplicaId = entry.ReplicaId, Counter = entry.Counter });
            }
        }

        return new() { Adds = [], Tombstones = removes };
    }

    /// <summary>A write that puts nothing in the place of the values it has seen.</summary>
    internal static MvRegisterDelta Of(MvRegister seen)
    {
        Dictionary<string, long> observed = new(StringComparer.Ordinal);
        foreach (var entry in seen.Entries)
            observed[entry.ReplicaId] = Math.Max(entry.Counter, observed.GetValueOrDefault(entry.ReplicaId));
        return new() { Entries = [], Context = observed };
    }

    internal static RgaDelta Of(Rga seen) => new() { Inserts = [], Tombstones = [.. seen.Nodes.Where(static node => !node.IsTombstone).Select(static node => node.Dot)] };

    internal static OrFlagDelta Of(OrFlag seen) => new() { Enables = [], Disables = seen.IsEnabled ? [.. seen.Enables] : [] };

    internal static RwFlagDelta Of(RwFlag seen, string replica) =>
        new() { Enables = [], Tombstones = [], Disables = seen.IsEnabled ? [Next(ObservedRemoveDots.NextCounter(seen, replica), replica)] : [] };

    private static OrSetDot Next(long counter, string replica) => new() { ReplicaId = replica, Counter = counter };

    private static List<OrSetDeltaDot> LiveDots(Dictionary<string, List<OrSetDot>> adds, Dictionary<string, List<OrSetDot>> tombstones)
    {
        List<OrSetDeltaDot> live = [];
        foreach (var (element, dots) in adds)
        {
            tombstones.TryGetValue(element, out var gone);
            byte[]? bytes = null;
            foreach (var dot in dots)
            {
                if (gone is null || !OrSetDotCompaction.Covers(gone, dot))
                    live.Add(new() { Element = bytes ??= Convert.FromBase64String(element), ReplicaId = dot.ReplicaId, Counter = dot.Counter });
            }
        }

        return live;
    }
}
