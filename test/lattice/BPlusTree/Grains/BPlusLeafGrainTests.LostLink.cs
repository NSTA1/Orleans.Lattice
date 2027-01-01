using System.Reflection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf on a silo of v10.6.0 has divided, and its shard root never heard of it. The parents lead to it for keys that it
/// has handed on, and it does not pass reads and single CRDT changes on.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A leaf as v10.6.0 has it, for the keys past its end: it looks into its own rows alone, and applies a CRDT change there
    /// (BPlusLeafGrain.GetAsync and ApplyCrdtDeltaCoreAsync of v10.6.0 have no look at the range).
    /// </summary>
    private sealed class LeafOfV1060
    {
        internal Dictionary<string, GCounter> Rows { get; } = [];
        internal List<string> Asked { get; } = [];

        internal object? Answer(DeferredWorkLeaf leaf, MethodInfo method, object?[] args)
        {
            bool IsPast(string key) => leaf.State.State.HighKeyExclusive is { } end && string.CompareOrdinal(key, end) >= 0;
            byte[]? Own(string key) => Rows.TryGetValue(key, out var row) ? JsonLatticeSerializer<GCounter>.Default.Serialize(row) : null;
            LwwEntry? Raw(string key) => Own(key) is { } value ? new LwwEntry(key, LwwValue<byte[]>.Create(value, HybridLogicalClock.Tick(HybridLogicalClock.Zero)), LatticeMergeMode.GCounter) : null;

            if (method.Name == nameof(IBPlusLeafGrain.GetCacheRefreshAsync))
                return WithoutEndAsync(leaf.Grain.GetCacheRefreshAsync((LeafDeliveryCursor)args[0]!));
            if (args.Length > 0 && args[0] is List<KeyValuePair<string, byte[]>> changes && method.Name.StartsWith(nameof(IBPlusLeafGrain.ApplyCrdtDeltaManyAsync)[..^5], StringComparison.Ordinal))
                return ApplyManyAsync(changes, (LatticeMergeMode)args[1]!);
            switch (method.Name)
            {
                case nameof(IBPlusLeafGrain.GetKeysAsync):
                    return KeysAsync(leaf.Grain.GetKeysAsync((string?)args[0], (string?)args[1], (string?)args[2], (string?)args[3]));
                case nameof(IBPlusLeafGrain.GetEntriesAsync):
                    return EntriesAsync(leaf.Grain.GetEntriesAsync((string?)args[0], (string?)args[1], (string?)args[2], (string?)args[3]));
                case nameof(IBPlusLeafGrain.CountAndNextSiblingAsync):
                    return CountedAsync(leaf.Grain.CountAndNextSiblingAsync((string?)args[0], (string?)args[1]));
            }

            if (args.Length == 0 || (args[0] as string ?? (args[0] as List<string>)?.Max(StringComparer.Ordinal)) is not { } last || !IsPast(last))
                return null;
            Asked.Add(method.Name);
            return method.Name switch
            {
                nameof(IBPlusLeafGrain.GetAsync) => Task.FromResult(Own(last)),
                nameof(IBPlusLeafGrain.ExistsAsync) => Task.FromResult(Rows.ContainsKey(last)),
                nameof(IBPlusLeafGrain.GetWithVersionAsync) => Task.FromResult(new VersionedValue { Value = Own(last) }),
                nameof(IBPlusLeafGrain.GetRawEntryAsync) => Task.FromResult(Raw(last)),
                nameof(IBPlusLeafGrain.GetRawEntriesAsync) => RawAsync((List<string>)args[0]!),
                nameof(IBPlusLeafGrain.GetManyAsync) => ManyAsync((List<string>)args[0]!),
                nameof(IBPlusLeafGrain.ApplyCrdtDeltaAsync) or nameof(IBPlusLeafGrain.ApplyCrdtDeltaStampedAsync) => Task.FromResult(Apply(last, (byte[])args[2]!)),
                nameof(IBPlusLeafGrain.GetOrSetAsync) or nameof(IBPlusLeafGrain.GetOrSetStampedAsync) => SetForNothingAsync(last, (byte[])args[1]!),
                nameof(IBPlusLeafGrain.SetIfVersionAsync) or nameof(IBPlusLeafGrain.SetIfVersionStampedAsync) => Task.FromResult(new CasResult { Success = false }),
                _ => throw new InvalidOperationException($"{method.Name} decides on a leaf that has handed the key on"),
            };

            // A range read of v10.6.0 shows every row the leaf holds, its end or not.
            IEnumerable<string> Strays() => Rows.Keys.Order(StringComparer.Ordinal).Where(key => IsPast(key)
                && (args[0] is not string start || string.CompareOrdinal(key, start) >= 0) && (args[1] is not string end || string.CompareOrdinal(key, end) < 0)
                && (args.Length < 3 || ((args[2] is not string after || string.CompareOrdinal(key, after) > 0) && (args[3] is not string before || string.CompareOrdinal(key, before) < 0))));
            async Task<List<string>> KeysAsync(Task<List<string>> own) => [.. await own, .. Strays()];
            async Task<List<KeyValuePair<string, byte[]>>> EntriesAsync(Task<List<KeyValuePair<string, byte[]>>> own) => [.. await own, .. Strays().Select(key => KeyValuePair.Create(key, Own(key)!))];
            async Task<LeafCountPage> CountedAsync(Task<LeafCountPage> own) => await own is var page ? page with { Count = page.Count + Strays().Count() } : page;

            CrdtApplyResult Apply(string key, byte[] delta)
            {
                if (!Rows.TryGetValue(key, out var row))
                    Rows[key] = row = new();
                row.MergeDelta(JsonLatticeSerializer<GCounterDelta>.Default.Deserialize(delta));
                return new() { Version = HybridLogicalClock.Tick(HybridLogicalClock.Zero) };
            }

            async Task<SplitResult?> ApplyManyAsync(List<KeyValuePair<string, byte[]>> all, LatticeMergeMode mode)
            {
                foreach (var (key, delta) in all.Where(change => IsPast(change.Key)))
                    Apply(key, delta);
                return await leaf.Grain.ApplyCrdtDeltaManyAsync([.. all.Where(change => !IsPast(change.Key))], mode);
            }

            // It finds nothing in its rows, and its write is passed on.
            async Task<GetOrSetResult> SetForNothingAsync(string key, byte[] value)
            {
                await leaf.Grain.SetAsync(key, value);
                return new();
            }

            async Task<List<LwwEntry?>> RawAsync(List<string> keys)
            {
                var found = await leaf.Grain.GetRawEntriesAsync(keys);
                return [.. keys.Select((key, i) => IsPast(key) ? Raw(key) : found[i])];
            }

            async Task<Dictionary<string, byte[]>> ManyAsync(List<string> keys)
            {
                var found = await leaf.Grain.GetManyAsync([.. keys.Where(key => !IsPast(key))]);
                foreach (var key in keys.Where(key => IsPast(key) && Rows.ContainsKey(key)))
                    found[key] = Own(key)!;
                return found;
            }

            static async Task<(List<string>, StateDelta)> WithoutEndAsync(Task<(List<string> PendingKeys, StateDelta Delta)> refresh)
            {
                var (pending, delta) = await refresh;
                return (pending, delta with { HighKeyExclusive = null });
            }
        }
    }

    private static byte[] Increase(string writer, long total) =>
        JsonLatticeSerializer<GCounterDelta>.Default.Serialize(new GCounterDelta { Increments = new() { [writer] = total } });

    private static long? Total(byte[]? value) => value is null ? null : JsonLatticeSerializer<GCounter>.Default.Deserialize(value).Value;

    private static string LostLinkKey(int i) => $"k{i:D2}";

    /// <summary>A shard whose one leaf has divided and lost the answer. Each key holds its number plus one.</summary>
    private static async Task<(StoryShard Shard, LeafOfV1060 Old, DeferredWorkLeaf OldLeaf)> WithLostLinkAsync(bool rootIsLeaf, bool mayRunOlderSilo = true, bool plain = false)
    {
        var shard = new StoryShard(maxLeafKeys: 8, plain ? LatticeMergeMode.LwwRegister : LatticeMergeMode.GCounter) { MayRunOlderSilo = mayRunOlderSilo };
        await shard.OpenRootAsync();
        for (var i = 0; i < (rootIsLeaf ? 8 : 12); i++)
            await (plain ? (Task)shard.Root.SetAsync(LostLinkKey(i), [(byte)i]) : shard.Root.ApplyCrdtDeltaAsync(LostLinkKey(i), LatticeMergeMode.GCounter, Increase("a", i + 1)));
        var (id, leaf) = shard.Leaves.OrderByDescending(static known => known.Value.State.State.LowKeyInclusive, StringComparer.Ordinal).First();
        var before = shard.Leaves.Count;
        for (var i = rootIsLeaf ? 8 : 12; shard.Leaves.Count == before; i++)
            await (plain ? (Task)leaf.Grain.SetAsync(LostLinkKey(i), [(byte)i]) : leaf.Grain.ApplyCrdtDeltaAsync(LostLinkKey(i), LatticeMergeMode.GCounter, Increase("a", i + 1)));
        var old = new LeafOfV1060();
        shard.InPlaceOfLeaf = (called, its, method, args) => called == id ? old.Answer(its, method, args) : null;
        return (shard, old, leaf);
    }

    private static async Task<long?> ReadAsync(StoryShard shard, string how, string key)
    {
        switch (how)
        {
            case "get":
                var early = await shard.Root.TryGetOptimisticAsync(key);
                return Total(early.IsValidated ? early.Value : await shard.Root.GetAsync(key));
            case "exists":
                return await shard.Root.ExistsAsync(key) ? int.Parse(key[1..]) + 1 : null;
            case "version":
                return Total((await shard.Root.GetWithVersionAsync(key)).Value);
            case "raw":
                return Total((await shard.Root.GetRawEntryAsync(key))?.Value);
            case "raws":
                return Total((await shard.Root.GetRawEntriesAsync([LostLinkKey(0), key]))[1]?.Value);
            default:
                var found = await shard.Root.GetManyAsync([LostLinkKey(0), key]);
                Assert.That(Total(found[LostLinkKey(0)]), Is.EqualTo(1));
                return Total(found.GetValueOrDefault(key));
        }
    }

    [Test]
    public async Task Root_finds_a_key_behind_an_old_leaf_whose_division_it_never_heard_of(
        [Values] bool rootIsLeaf, [Values] bool oldLeafHasARow, [Values("get", "exists", "version", "raw", "raws", "many")] string how)
    {
        var (shard, old, leaf) = await WithLostLinkAsync(rootIsLeaf);
        var key = LostLinkKey(rootIsLeaf ? 7 : 11);
        Assert.That(string.CompareOrdinal(key, leaf.State.State.HighKeyExclusive), Is.GreaterThanOrEqualTo(0), "precondition: the key was handed on");
        if (oldLeafHasARow)
            old.Rows[key] = new GCounter();

        Assert.That(await ReadAsync(shard, how, key), Is.EqualTo(int.Parse(key[1..]) + 1));

        // The link is there now, so the old leaf is not asked any more.
        old.Asked.Clear();
        Assert.That(await ReadAsync(shard, how, key), Is.EqualTo(int.Parse(key[1..]) + 1));
        Assert.That(old.Asked, Is.Empty);
    }

    [Test]
    public async Task Increase_reaches_the_leaf_behind_an_old_one_whose_division_the_root_never_heard_of([Values] bool rootIsLeaf, [Values] bool many)
    {
        var (shard, old, _) = await WithLostLinkAsync(rootIsLeaf);
        var key = LostLinkKey(rootIsLeaf ? 7 : 11);

        if (many)
            await shard.Root.ApplyCrdtDeltaManyAsync([new(LostLinkKey(0), Increase("b", 1)), new(key, Increase("b", 30))], LatticeMergeMode.GCounter);
        else
            await shard.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, Increase("b", 30));

        old.Rows.Clear();
        Assert.That(await ReadAsync(shard, "get", key), Is.EqualTo(int.Parse(key[1..]) + 1 + 30));
        Assert.That(await ReadAsync(shard, "get", LostLinkKey(0)), Is.EqualTo(many ? 2 : 1));
    }

    /// <summary>
    /// The increase that finds the link missing leaves a row on the old leaf, past its end. So does one that a shard root of
    /// v10.6.0 sent there before, and then the link is still missing.
    /// </summary>
    [Test]
    public async Task Scans_and_counts_leave_out_what_an_old_leaf_holds_past_its_end(
        [Values] bool rootIsLeaf, [Values] bool linkIsMissing, [Values] bool reverse, [Values] bool entries, [Values(1, 100)] int pageSize, [Values] bool fromPastTheEnd)
    {
        var (shard, old, leaf) = await WithLostLinkAsync(rootIsLeaf);
        var last = LostLinkKey(rootIsLeaf ? 7 : 11);
        var end = leaf.State.State.HighKeyExclusive!;
        var owner = shard.Leaves.Values.OrderByDescending(static known => known.State.State.LowKeyInclusive, StringComparer.Ordinal).First();
        List<string> expected = [];
        for (var i = 0; i < 30; i++)
        {
            if (string.CompareOrdinal(LostLinkKey(i), end) < 0 || await owner.Grain.ExistsAsync(LostLinkKey(i)))
                expected.Add(LostLinkKey(i));
        }

        var count = expected.Count;
        if (linkIsMissing)
            (old.Rows[last] = new()).MergeDelta(JsonLatticeSerializer<GCounterDelta>.Default.Deserialize(Increase("b", 30)));
        else
            await shard.Root.ApplyCrdtDeltaAsync(last, LatticeMergeMode.GCounter, Increase("b", 30));
        Assert.That(old.Rows, Does.ContainKey(last), "precondition: the old leaf holds a row past its end");
        expected.RemoveAll(key => fromPastTheEnd && string.CompareOrdinal(key, end) < 0);
        if (reverse)
            expected.Reverse();
        var start = fromPastTheEnd ? end : null;

        for (var turn = 0; turn < 2; turn++)
        {
            var seen = new List<string>();
            long? shown = null;
            for (string? token = null, resume = null; ;)
            {
                bool more;
                List<string> keys;
                if (entries)
                {
                    var page = reverse ? await shard.Root.GetSortedEntriesBatchReverseAsync(start, null, pageSize, token, null, resume) : await shard.Root.GetSortedEntriesBatchAsync(start, null, pageSize, token, null, resume);
                    shown = page.Entries.Where(row => row.Key == last).Select(static row => Total(row.Value)).FirstOrDefault() ?? shown;
                    (keys, more, resume) = ([.. page.Entries.Select(static row => row.Key)], page.HasMore, page.ResumeFromKey);
                }
                else
                {
                    var page = reverse ? await shard.Root.GetSortedKeysBatchReverseAsync(start, null, pageSize, token, null, resume) : await shard.Root.GetSortedKeysBatchAsync(start, null, pageSize, token, null, resume);
                    (keys, more, resume) = (page.Keys, page.HasMore, page.ResumeFromKey);
                }

                seen.AddRange(keys);
                if (!more)
                    break;
                token = keys.Count > 0 ? keys[^1] : token;
            }

            Assert.That(seen, Is.EqualTo(expected));
            if (entries)
                Assert.That(shown, Is.EqualTo(int.Parse(last[1..]) + 1 + (linkIsMissing ? 0 : 30)));
        }

        Assert.That(await shard.Root.CountAsync(start, null), Is.EqualTo(expected.Count));
        Assert.That(await shard.Root.CountAsync(), Is.EqualTo(count));
    }

    [Test]
    public async Task Conditional_write_is_decided_by_the_leaf_behind_an_old_one_whose_division_the_root_never_heard_of([Values] bool rootIsLeaf, [Values] bool getOrSet)
    {
        var (shard, _, leaf) = await WithLostLinkAsync(rootIsLeaf, plain: true);
        var number = rootIsLeaf ? 7 : 11;
        var key = LostLinkKey(number);
        Assert.That(string.CompareOrdinal(key, leaf.State.State.HighKeyExclusive), Is.GreaterThanOrEqualTo(0), "precondition: the key was handed on");
        var owner = shard.Leaves.Values.OrderByDescending(static known => known.State.State.LowKeyInclusive, StringComparer.Ordinal).First();

        if (getOrSet)
        {
            Assert.That(await shard.Root.GetOrSetAsync(key, [99]), Is.EqualTo(new[] { (byte)number }));
            Assert.That(await owner.Grain.GetAsync(key), Is.EqualTo(new[] { (byte)number }));
        }
        else
        {
            var version = (await owner.Grain.GetWithVersionAsync(key)).Version;
            Assert.That(await shard.Root.SetIfVersionAsync(key, [99], version), Is.True);
            Assert.That(await owner.Grain.GetAsync(key), Is.EqualTo(new byte[] { 99 }));
        }
    }

    [Test]
    public async Task Root_whose_routing_table_is_older_than_the_link_makes_no_second_one()
    {
        var (shard, old, leaf) = await WithLostLinkAsync(rootIsLeaf: false);
        var parent = shard.ForCoordinator().GetGrain<IBPlusInternalGrain>(leaf.State.State.ParentId!.Value);
        await parent.AcceptSplitAsync(leaf.State.State.HighKeyExclusive!, leaf.State.State.NextSibling!.Value);
        shard.Calls.Clear();

        Assert.That(await ReadAsync(shard, "get", LostLinkKey(11)), Is.EqualTo(12));
        Assert.That(old.Asked, Is.Not.Empty, "precondition: the root went by its older table");
        Assert.That(shard.Calls, Does.Not.ContainKey(nameof(IBPlusInternalGrain.AcceptSplitAsync)));

        old.Asked.Clear();
        Assert.That(await ReadAsync(shard, "get", LostLinkKey(11)), Is.EqualTo(12));
        Assert.That(old.Asked, Is.Empty);
    }

    [Test]
    public async Task Outdated_root_that_cannot_make_the_link_answers_right_and_goes([Values] bool isOutdated)
    {
        var (shard, _, _) = await WithLostLinkAsync(rootIsLeaf: false);
        shard.RootRowFault = isOutdated ? new InconsistentStateException("another activation has written the row") : new IOException("the store is away");

        Assert.That(await ReadAsync(shard, "get", LostLinkKey(11)), Is.EqualTo(12));
        Assert.That(shard.Root.DeactivationRequested, Is.EqualTo(isOutdated));
    }

    [Test]
    public async Task Root_asks_no_leaf_for_its_end_once_no_old_silo_runs()
    {
        var (shard, _, _) = await WithLostLinkAsync(rootIsLeaf: false, mayRunOlderSilo: false);
        shard.InPlaceOfLeaf = null;
        shard.Calls.Clear();

        await ReadAsync(shard, "get", LostLinkKey(0));
        await ReadAsync(shard, "get", "k00x");
        await ReadAsync(shard, "many", "k00x");
        await shard.Root.ApplyCrdtDeltaAsync(LostLinkKey(0), LatticeMergeMode.GCounter, Increase("b", 1));

        Assert.That(shard.Calls, Does.Not.ContainKey(nameof(IBPlusLeafGrain.GetKeyRangeAndNextSiblingAsync)));
    }
}
