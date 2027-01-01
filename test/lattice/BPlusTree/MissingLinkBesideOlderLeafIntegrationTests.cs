using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// An update from v10.6.0 on its way: a leaf that still runs there has divided, and the parent was never told.
/// The leaf acts as that version does. It takes an increase of a key it no longer owns and starts it from nothing,
/// it answers "not there" for such a key, and a conditional write decides by what it finds there, which is nothing,
/// and then reaches the owner. The shard root, the caches and the parent are of this version.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class MissingLinkBesideOlderLeafIntegrationTests
{
    private static readonly OlderLeaves Older = new();
    private static volatile bool s_mixed;
    private static readonly ConcurrentDictionary<string, int> Calls = new();
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        s_mixed = false;
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
        await _cluster.WaitForAppendFenceGateAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        s_mixed = false;
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    private sealed record Tree(string Id, ILattice Lattice, IShardRootGrain Root, GrainId First);

    private static byte[] B(string text) => Encoding.UTF8.GetBytes(text);

    /// <summary>A tree whose first leaf has divided below "n", and its second too if asked. No parent was told of either.</summary>
    private async Task<Tree> TreeWithMissingLinkAsync(bool dividedAgain)
    {
        Older.Clear();
        s_mixed = true;
        var id = $"{MapTree}{(dividedAgain ? "-twice" : "")}-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(id, new TreeRegistryEntry { MaxLeafKeys = 16, ShardCount = 1 });
        var lattice = _cluster.Client.GetGrain<ILattice>(id);
        for (var i = 0; i < 8; i++)
            await lattice.SetAsync($"a{i}", B($"a{i}"));
        await lattice.GCounter("n-count").IncrementAsync("w", 20);
        await lattice.PnCounter("n-pn").IncrementAsync("w", 20);
        await lattice.GSet("n-set").AddAsync(B("old"));
        await lattice.OrSet("n-orset").AddAsync(B("old"), "w");
        await lattice.GCounter("n-batch").IncrementAsync("w", 20);
        await lattice.SetAsync("n-plain", B("old"));
        await lattice.SetAsync("n-cas", B("old"));
        await lattice.SetAsync("n-zero", B("old"));
        var root = _cluster.Client.GetGrain<IShardRootGrain>($"{id}/0");
        var first = (await root.GetLeftmostLeafIdAsync())!.Value;
        Older.LoseReportsOf(first);
        await lattice.SetAsync("a8", B("a8"));
        var (end, next) = await EndOfAsync(first);
        Assert.That(end is not null && string.CompareOrdinal(end, "n") < 0 && next is not null, Is.True, $"precondition: the first leaf has divided below the keys ({end})");
        if (dividedAgain)
        {
            Older.LoseReportsOf(next!.Value);
            for (var i = 0; i < 16; i++)
                await lattice.SetAsync($"b{i:D2}", B("b"));
            var (secondEnd, _) = await EndOfAsync(next.Value);
            Assert.That(secondEnd is not null && string.CompareOrdinal(secondEnd, "n") < 0, Is.True, $"precondition: the second leaf has divided too ({secondEnd})");
            Older.Imitate(next.Value, secondEnd!);
        }

        Older.Imitate(first, end!);
        return new(id, lattice, root, first);
    }

    private async Task<(string? End, GrainId? Next)> EndOfAsync(GrainId leaf)
    {
        var link = await _cluster.Client.GetGrain<IBPlusLeafGrain>(leaf).GetKeyRangeAndNextSiblingAsync();
        return (link.KeyRange.HighKeyExclusive, link.NextSibling);
    }

    /// <param name="first">What the tree is asked first. That call has to find the missing link by itself.</param>
    [Test, CancelAfter(120_000)]
    public async Task Every_call_finds_the_owner_of_its_key(
        [Values("increase", "pn", "set", "orset", "batch", "get", "get version", "exists", "get many", "get or set", "set if version", "set if absent", "get or set new", "increase new")] string first,
        [Values] bool dividedAgainAndRootReplaced,
        CancellationToken cancelled)
    {
        var tree = await TreeWithMissingLinkAsync(dividedAgainAndRootReplaced);
        var (lattice, calls) = (tree.Lattice, new Dictionary<string, Func<Task<object?>>>());
        calls["increase"] = async () =>
        {
            for (var i = 0; i < 3; i++)
                await lattice.GCounter("n-count").IncrementAsync("w", 1, cancelled);
            return (await lattice.GCounter("n-count").GetAsync(cancelled)).Value;
        };
        calls["pn"] = async () =>
        {
            for (var i = 0; i < 3; i++)
                await lattice.PnCounter("n-pn").IncrementAsync("w", 1, cancelled);
            return (await lattice.PnCounter("n-pn").GetAsync(cancelled)).Value;
        };
        calls["set"] = async () =>
        {
            await lattice.GSet("n-set").AddAsync(B("new"), cancelled);
            return Members(await lattice.GSet("n-set").GetAsync(cancelled));
        };
        calls["orset"] = async () =>
        {
            await lattice.OrSet("n-orset").AddAsync(B("new"), "w", cancelled);
            return Members(await lattice.OrSet("n-orset").GetAsync(cancelled));
        };
        calls["batch"] = async () =>
        {
            var increases = new List<KeyValuePair<string, byte[]>> { new("a-batch", CounterDelta(5)), new("n-batch", CounterDelta(23)), new("n-batch-new", CounterDelta(4)) };
            await lattice.ApplyCrdtDeltaManyAsync(increases, LatticeMergeMode.GCounter, cancelled);
            return string.Join(",", (await lattice.GCounter("a-batch").GetAsync(cancelled)).Value, (await lattice.GCounter("n-batch").GetAsync(cancelled)).Value, (await lattice.GCounter("n-batch-new").GetAsync(cancelled)).Value);
        };
        calls["get"] = async () => Text(await lattice.GetAsync("n-plain", cancelled));
        calls["get version"] = async () => Text((await lattice.GetWithVersionAsync("n-plain", cancelled)).Value);
        calls["exists"] = async () => await lattice.ExistsAsync("n-plain", cancelled);
        calls["get many"] = async () => string.Join(",", (await lattice.GetManyAsync(["a0", "n-cas", "n-nobody", "n-plain"], cancelled)).Keys.Order(StringComparer.Ordinal));
        calls["get or set"] = async () => Text(await lattice.GetOrSetAsync("n-plain", B("overwritten"), cancelled));
        calls["set if version"] = async () =>
        {
            var version = (await lattice.GetWithVersionAsync("n-cas", cancelled)).Version;
            return (await lattice.SetIfVersionAsync("n-cas", B("new"), version, cancelled), Text(await lattice.GetAsync("n-cas", cancelled)));
        };
        calls["set if absent"] = async () => (await lattice.SetIfVersionAsync("n-zero", B("overwritten"), HybridLogicalClock.Zero, cancelled), Text(await lattice.GetAsync("n-zero", cancelled)));
        calls["get or set new"] = async () => (Text(await lattice.GetOrSetAsync("n-new", B("1"), cancelled)), Text(await lattice.GetOrSetAsync("n-new", B("2"), cancelled)));
        calls["increase new"] = async () =>
        {
            await lattice.GCounter("n-count-new").IncrementAsync("w", 2, cancelled);
            await lattice.GCounter("n-count-new").IncrementAsync("x", 3, cancelled);
            return (await lattice.GCounter("n-count-new").GetAsync(cancelled)).Value;
        };
        var right = new Dictionary<string, object?>
        {
            ["increase"] = 23L, ["pn"] = 23L, ["set"] = "new,old", ["orset"] = "new,old", ["batch"] = "5,23,4", ["get"] = "old", ["get version"] = "old", ["exists"] = true,
            ["get many"] = "a0,n-cas,n-plain", ["get or set"] = "old", ["set if version"] = (true, "new"), ["set if absent"] = (false, "old"), ["get or set new"] = ((string?)null, "1"), ["increase new"] = 5L,
        };

        var wrong = new List<string>();
        foreach (var name in calls.Keys.OrderBy(name => name != first))
        {
            if (dividedAgainAndRootReplaced)
                await tree.Root.ForceDeactivateAsync();
            var answer = await calls[name]();
            if (!Equals(answer, right[name]))
                wrong.Add($"{name}: {answer ?? "nothing"} in place of {right[name]}");
        }

        Assert.That(wrong, Is.Empty);

        // The update is over. The older leaves open on this version, and what they held beside their range is gone.
        Older.Clear();
        s_mixed = false;
        await _cluster.Client.GetGrain<IBPlusLeafGrain>(tree.First).ForceDeactivateAsync();
        await tree.Root.ForceDeactivateAsync();
        Assert.Multiple(async () =>
        {
            Assert.That((await lattice.GCounter("n-count").GetAsync(cancelled)).Value, Is.EqualTo(23), "after the update");
            Assert.That((await lattice.PnCounter("n-pn").GetAsync(cancelled)).Value, Is.EqualTo(23), "after the update");
            Assert.That((await lattice.GCounter("n-batch").GetAsync(cancelled)).Value, Is.EqualTo(23), "after the update");
            Assert.That(Members(await lattice.GSet("n-set").GetAsync(cancelled)), Is.EqualTo("new,old"), "after the update");
            Assert.That(Text(await lattice.GetAsync("n-plain", cancelled)), Is.EqualTo("old"), "after the update");
        });
    }

    /// <summary>An older leaf has taken a change of a key past its end, and keeps it. No walk over the leaves shows that, and none misses a key for it.</summary>
    /// <param name="sentBy">Whose shard root gave the change to the leaf. Ours has made the link then, and the older one has not.</param>
    [Test, CancelAfter(120_000)]
    public async Task A_change_that_an_older_leaf_kept_is_seen_by_no_scan_count_or_range_delete(
        [Values] bool dividedAgain, [Values("this version", "this version, in a batch", "v10.6.0")] string sentBy, CancellationToken cancelled)
    {
        var tree = await TreeWithMissingLinkAsync(dividedAgain);
        var lattice = tree.Lattice;
        if (sentBy == "v10.6.0")
            await _cluster.Client.GetGrain<IBPlusLeafGrain>(tree.First).ApplyCrdtDeltaAsync("n-count", LatticeMergeMode.GCounter, CounterDelta(3));
        else if (sentBy == "this version")
            await lattice.ApplyCrdtDeltaAsync("n-count", LatticeMergeMode.GCounter, CounterDelta(3), cancelled);
        else
            await lattice.ApplyCrdtDeltaManyAsync([new("n-count", CounterDelta(3))], LatticeMergeMode.GCounter, cancelled);
        Assert.That(Older.Kept, Is.EqualTo(1), "precondition: the older leaf keeps a row that is not its own");

        string[] all = [.. Enumerable.Range(0, 9).Select(static i => $"a{i}"), .. Enumerable.Range(0, dividedAgain ? 16 : 0).Select(static i => $"b{i:D2}"),
            "n-batch", "n-cas", "n-count", "n-orset", "n-plain", "n-pn", "n-set", "n-zero"];
        var wrong = new List<string>();
        foreach (var (from, to) in new (string?, string?)[] { (null, null), ("n", null), ("n-count", "n-d"), ("a5", "n-pn"), (null, "b") })
        {
            var keys = all.Where(key => (from is null || string.CompareOrdinal(key, from) >= 0) && (to is null || string.CompareOrdinal(key, to) < 0)).ToArray();
            foreach (var reverse in new[] { false, true })
            {
                var expected = reverse ? keys.Reverse().ToArray() : keys;
                foreach (var pageSize in new[] { 1, 3, 8, 9, 500 })
                {
                    Check($"keys by {pageSize}", expected, await PagesAsync(async (after, resume) =>
                    {
                        var page = reverse
                            ? await tree.Root.GetSortedKeysBatchReverseAsync(from, to, pageSize, after, null, resume)
                            : await tree.Root.GetSortedKeysBatchAsync(from, to, pageSize, after, null, resume);
                        return (page.Keys, page.HasMore, page.ResumeFromKey);
                    }));
                    Check($"entries by {pageSize}", expected, await PagesAsync(async (after, resume) =>
                    {
                        var page = reverse
                            ? await tree.Root.GetSortedEntriesBatchReverseAsync(from, to, pageSize, after, null, resume)
                            : await tree.Root.GetSortedEntriesBatchAsync(from, to, pageSize, after, null, resume);
                        CheckCounter(page.Entries);
                        return (page.Entries.Select(static e => e.Key).ToList(), page.HasMore, page.ResumeFromKey);
                    }));
                }

                var scanned = new List<KeyValuePair<string, byte[]>>();
                await foreach (var row in lattice.ScanEntriesAsync(from, to, reverse, cancellationToken: cancelled))
                    scanned.Add(row);
                CheckCounter(scanned);
                Check("entries of the tree", expected, scanned.ConvertAll(static e => e.Key));

                void Check(string what, string[] right, List<string> got)
                {
                    if (!right.SequenceEqual(got))
                        wrong.Add($"{what} {from ?? "-"}..{to ?? "-"}{(reverse ? " in reverse" : "")}: {got.Count} of {right.Length}, missing {string.Join(" ", right.Except(got).Take(4))}, twice {string.Join(" ", got.GroupBy(static g => g).Where(static g => g.Count() > 1).Select(static g => g.Key).Take(4))}");
                }

                void CheckCounter(List<KeyValuePair<string, byte[]>> rows)
                {
                    foreach (var row in rows.Where(static row => row.Key == "n-count"))
                    {
                        var value = ((GCounter)CrdtShape.ForGCounter().DeserializeState(row.Value)).Value;
                        if (value != 20)
                            wrong.Add($"the counter shows {value} in {from ?? "-"}..{to ?? "-"}{(reverse ? " in reverse" : "")}");
                    }
                }
            }

            var count = await lattice.CountAsync(from, to, cancelled);
            if (count != keys.Length)
                wrong.Add($"count {from ?? "-"}..{to ?? "-"}: {count} of {keys.Length}");
        }

        var whole = (await lattice.CountAsync(cancelled), (await lattice.CountPerShardAsync(cancelled)).Sum());
        if (whole != (all.Length, all.Length))
            wrong.Add($"count of the tree and by shard: {whole} of {all.Length}");
        Assert.That(wrong.Distinct(), Is.Empty);

        await lattice.DeleteRangeAsync("n-cas", "n-d", cancelled);
        string[] left = [.. all.Except(["n-cas", "n-count"])];
        var after = new List<string>();
        await foreach (var key in lattice.ScanKeysAsync(cancellationToken: cancelled))
            after.Add(key);
        Assert.That(after, Is.EqualTo(left), "after the range delete");
        Assert.That(await lattice.GetAsync("n-count", cancelled), Is.Null);

        async Task<List<string>> PagesAsync(Func<string?, string?, Task<(List<string> Keys, bool HasMore, string? Resume)>> next)
        {
            var got = new List<string>();
            string? resume = null;
            for (var pages = 0; pages < 200; pages++)
            {
                var page = await next(got.LastOrDefault(), resume);
                got.AddRange(page.Keys);
                if (!page.HasMore)
                    return got;
                resume = page.Resume;
            }

            return [.. got, "no end after 200 pages"];
        }
    }

    /// <summary>A leaf divides between a scan's question for its end and its rows, or right after these. What it has moved is in the next leaf by then.</summary>
    [CancelAfter(120_000)]
    [TestCase(false, false, false)]
    [TestCase(false, false, true)]
    [TestCase(false, true, false)]
    [TestCase(true, false, false)]
    [TestCase(true, false, true)]
    [TestCase(true, true, false)]
    public async Task A_leaf_that_divides_while_a_scan_reads_it_loses_no_key(bool entries, bool reverse, bool beforeItsRows, CancellationToken cancelled)
    {
        Older.Clear();
        s_mixed = true;
        var id = $"{MapTree}-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(id, new TreeRegistryEntry { MaxLeafKeys = 16, ShardCount = 1 });
        var lattice = _cluster.Client.GetGrain<ILattice>(id);
        string[] keys = [.. Enumerable.Range(0, 16).Select(static i => $"k{i:D2}")];
        foreach (var key in keys)
            await lattice.SetAsync(key, B(key), cancelled);
        var root = _cluster.Client.GetGrain<IShardRootGrain>($"{id}/0");
        var leaf = (await root.GetLeftmostLeafIdAsync())!.Value;
        Older.LoseReportsOf(leaf);
        Older.DivideDuringNextScanOf(leaf, beforeItsRows, async grain =>
        {
            // The leaf can put the division off until it has read its log.
            for (var tries = 0; tries < 100 && (await grain.GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive is null; tries++)
            {
                await _cluster.Client.GetGrain<IBPlusLeafGrain>(leaf).SetAsync("k00-late", B("late"));
                await Task.Delay(20, cancelled);
            }
        });
        var found = entries
            ? (reverse ? await root.GetSortedEntriesBatchReverseAsync(null, null, 100) : await root.GetSortedEntriesBatchAsync(null, null, 100)).Entries.ConvertAll(static e => e.Key)
            : (reverse ? await root.GetSortedKeysBatchReverseAsync(null, null, 100) : await root.GetSortedKeysBatchAsync(null, null, 100)).Keys;
        var (end, _) = await EndOfAsync(leaf);
        Assert.That(end, Is.Not.Null, "precondition: the leaf has divided meanwhile");
        found.Remove("k00-late");
        Assert.That(found, Is.EqualTo(reverse ? keys.Reverse() : keys));
    }

    /// <summary>The shard root goes again and again while two writers increase. Each increase that was confirmed counts.</summary>
    [Test, CancelAfter(120_000)]
    public async Task No_confirmed_increase_is_lost_while_the_shard_root_is_replaced([Values] bool dividedAgain, CancellationToken cancelled)
    {
        var tree = await TreeWithMissingLinkAsync(dividedAgain);
        var (confirmed, tried) = (0L, 0L);
        var writers = new[] { "w", "x" }.Select(async writer =>
        {
            for (var i = 0; i < 40; i++)
            {
                Interlocked.Increment(ref tried);
                try
                {
                    await tree.Lattice.GCounter("n-count").IncrementAsync(writer, 1, cancelled);
                    Interlocked.Increment(ref confirmed);
                }
                catch (Exception) when (!cancelled.IsCancellationRequested)
                {
                }
            }
        }).ToArray();
        var all = Task.WhenAll(writers);
        while (!all.IsCompleted)
        {
            await tree.Root.ForceDeactivateAsync();
            await Task.WhenAny(all, Task.Delay(20, cancelled));
        }

        await all;
        var value = (await tree.Lattice.GCounter("n-count").GetAsync(cancelled)).Value - 20;
        Assert.That(confirmed, Is.GreaterThan(0));
        Assert.That(value, Is.InRange(confirmed, tried));
    }

    /// <summary>Once no older silo is there, no call asks a leaf for its range, and a call by key is one call to a leaf.</summary>
    [Test, CancelAfter(120_000)]
    public async Task No_call_is_added_once_every_silo_is_of_this_version(CancellationToken cancelled)
    {
        Older.Clear();
        s_mixed = false;
        var id = $"plain-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(id, new TreeRegistryEntry { MaxLeafKeys = 64, ShardCount = 1 });
        var lattice = _cluster.Client.GetGrain<ILattice>(id);
        for (var i = 0; i < 30; i++)
            await lattice.SetAsync($"a{i:D2}", B("1"), cancelled);
        await lattice.GCounter("n").IncrementAsync("w", 1, cancelled);
        Calls.Clear();
        for (var i = 0; i < 10; i++)
        {
            await lattice.GetAsync($"nobody-{i}", cancelled);
            await lattice.ExistsAsync($"nobody-{i}", cancelled);
            await lattice.GetWithVersionAsync($"nobody-{i}", cancelled);
            await lattice.GCounter("n").IncrementAsync("w", 1, cancelled);
            await lattice.GetOrSetAsync("a01", B("2"), cancelled);
            await lattice.SetIfVersionAsync("a02", B("2"), HybridLogicalClock.Zero, cancelled);
            await lattice.GetManyAsync(["a03", $"nobody-{i}"], cancelled);
        }

        Assert.That(Calls.GetValueOrDefault(nameof(IBPlusLeafGrain.GetKeyRangeAndNextSiblingAsync)), Is.Zero);
        Assert.That(Calls.Where(static c => c.Key.StartsWith("ApplyCrdtDelta", StringComparison.Ordinal)).Sum(static c => c.Value), Is.EqualTo(10));
    }

    private static string? Text(byte[]? value) => value is null ? null : Encoding.UTF8.GetString(value);

    private static string Members(GSet set) => string.Join(",", set.Elements.Select(static e => Encoding.UTF8.GetString(Convert.FromBase64String(e))).Order(StringComparer.Ordinal));

    private static string Members(OrSet set) => string.Join(",", set.Elements().Select(static e => Encoding.UTF8.GetString(e)).Order(StringComparer.Ordinal));

    private static byte[] CounterDelta(long total) => JsonLatticeSerializer<GCounterDelta>.Default.Serialize(new GCounterDelta { Increments = new() { ["w"] = total } });

    private const string MapTree = "behind";

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name)).UseInMemoryReminderService();
            siloBuilder.ConfigureLattice(static options => (options.CacheTtl, options.AsyncLeafSplitCompletion) = (TimeSpan.Zero, false));
            siloBuilder.Services.AddSingleton<IRoutedIncarnationGate, MixedCluster>();
            siloBuilder.AddIncomingGrainCallFilter<Filter>();
        }
    }

    private sealed class MixedCluster : IRoutedIncarnationGate
    {
        public bool IsOpen => !s_mixed;
        public bool MayRunOlderSilo => s_mixed;
    }

    private sealed class Filter : IIncomingGrainCallFilter
    {
        public Task Invoke(IIncomingGrainCallContext context)
        {
            if (context.Grain is BPlusLeafGrain && context.InterfaceMethod.DeclaringType == typeof(IBPlusLeafGrain))
                Calls.AddOrUpdate(context.InterfaceMethod.Name, 1, static (_, count) => count + 1);
            return Older.InvokeAsync(context);
        }
    }

    /// <summary>What v10.6.0's <c>BPlusLeafGrain</c> does with keys past its end, and where its reports of a division go: nowhere.</summary>
    private sealed class OlderLeaves
    {
        private readonly ConcurrentDictionary<GrainId, string?> _ends = new();
        private readonly ConcurrentDictionary<(GrainId, string), LwwValue<byte[]>> _rows = new();
        private HybridLogicalClock _clock;
        private (GrainId Leaf, bool BeforeRows, Func<BPlusLeafGrain, Task> Divide)? _duringScan;

        internal void Clear()
        {
            _ends.Clear();
            _rows.Clear();
        }

        internal int Kept => _rows.Count;

        internal void DivideDuringNextScanOf(GrainId leaf, bool beforeRows, Func<BPlusLeafGrain, Task> divide) => _duringScan = (leaf, beforeRows, divide);

        internal void LoseReportsOf(GrainId leaf) => _ends[leaf] = null;

        internal void Imitate(GrainId leaf, string end) => _ends[leaf] = end;

        internal async Task InvokeAsync(IIncomingGrainCallContext context)
        {
            var (name, request) = (context.InterfaceMethod.Name, context.Request);
            if (context.Grain is ShardRootGrain)
            {
                if (name == nameof(IShardRootGrain.RequestLeafDivisionAsync) && _ends.ContainsKey((GrainId)request.GetArgument(0)!))
                {
                    context.Result = true;
                    return;
                }

                if (name == nameof(IShardRootGrain.LinkLeafSplitFromCaptureAsync) && ((SplitResult)request.GetArgument(0)!).Donor is { } donor && _ends.ContainsKey(donor))
                    throw new InvalidOperationException("the outdated shard root could not store the link");
            }

            if (context.Grain is not BPlusLeafGrain || !_ends.TryGetValue(context.TargetId, out var end))
            {
                await context.Invoke();
                return;
            }

            if (end is not null && context.InterfaceMethod.DeclaringType == typeof(IBPlusLeafGrain) && await ActAsync(context, name, end))
                return;
            var divides = name is "GetEntriesAsync" or "GetKeysAsync" && _duringScan?.Leaf == context.TargetId ? _duringScan : null;
            if (divides is not null)
                _duringScan = null;
            if (divides is { BeforeRows: true } first)
                await first.Divide((BPlusLeafGrain)context.Grain);
            await context.Invoke();
            if (divides is { BeforeRows: false } then)
                await then.Divide((BPlusLeafGrain)context.Grain);

            context.Result = context.Result switch
            {
                SplitResult split => Kept(split),
                GetOrSetResult r => r with { Split = Kept(r.Split) },
                CasResult r => r with { Split = Kept(r.Split) },
                CrdtApplyResult r => r with { Split = Kept(r.Split) },
                _ => context.Result,
            };

            SplitResult? Kept(SplitResult? split) => split?.Donor is { } donor && _ends.ContainsKey(donor) ? null : split;
        }

        /// <summary>Whether the call is answered with that.</summary>
        private async Task<bool> ActAsync(IIncomingGrainCallContext context, string name, string end)
        {
            var (leaf, request) = (context.TargetId, context.Request);
            bool IsPast(string key) => string.CompareOrdinal(key, end) >= 0;
            LwwValue<byte[]>? Row(string key) => _rows.TryGetValue((leaf, key), out var row) ? row : null;
            if (name is "CarryOutCommittedBatchAsync" or "CompleteRequestedDivisionAsync" or "SetManyPreparedAsync")
                throw new TypeLoadException(WalAppendFenceMethodProbe.UnresolvedAliasPrefix + $" '{name}'");

            if (request.GetArgumentCount() > 0 && request.GetArgument(0) is string key && IsPast(key))
            {
                switch (name)
                {
                    case "GetAsync":
                        context.Result = Row(key)?.Value;
                        return true;
                    case "ExistsAsync":
                        context.Result = Row(key) is not null;
                        return true;
                    case "GetWithVersionAsync":
                        context.Result = Row(key) is { } versioned ? new VersionedValue { Value = versioned.Value, Version = versioned.Timestamp } : new VersionedValue();
                        return true;
                    case "GetRawEntryAsync":
                        context.Result = Row(key) is { } raw ? new LwwEntry(key, raw) : (LwwEntry?)null;
                        return true;
                    case "ApplyCrdtDeltaAsync" or "ApplyCrdtDeltaStampedAsync":
                        context.Result = new CrdtApplyResult { Version = Take(leaf, key, (LatticeMergeMode)request.GetArgument(1)!, (byte[])request.GetArgument(2)!) };
                        return true;
                    case "GetOrSetAsync" or "GetOrSetStampedAsync":
                        context.Result = Row(key) is { } held
                            ? new GetOrSetResult { ExistingValue = held.Value }
                            : new GetOrSetResult { Split = await PassOnAsync() };
                        return true;
                    case "SetIfVersionAsync" or "SetIfVersionStampedAsync":
                        var found = Row(key)?.Timestamp ?? HybridLogicalClock.Zero;
                        context.Result = found == (HybridLogicalClock)request.GetArgument(2)!
                            ? new CasResult { Success = true, Split = await PassOnAsync() }
                            : new CasResult { Success = false, CurrentVersion = found };
                        return true;
                }

                // Its plain write goes to the next leaf by itself.
                async Task<SplitResult?> PassOnAsync()
                {
                    var next = (await ((BPlusLeafGrain)context.Grain).GetKeyRangeAndNextSiblingAsync()).NextSibling!.Value;
                    return await Factory(context).GetGrain<IBPlusLeafGrain>(next).SetAsync(key, (byte[])request.GetArgument(1)!);
                }
            }

            switch (name)
            {
                case "GetManyAsync":
                    var keys = (List<string>)request.GetArgument(0)!;
                    request.SetArgument(0, keys.Where(k => !IsPast(k)).ToList());
                    await context.Invoke();
                    var many = new Dictionary<string, byte[]>((Dictionary<string, byte[]>)context.Result!);
                    foreach (var past in keys.Where(IsPast))
                    {
                        if (Row(past) is { } row)
                            many[past] = row.Value!;
                    }

                    context.Result = many;
                    return true;
                case "GetRawEntriesAsync":
                    var asked = (List<string>)request.GetArgument(0)!;
                    await context.Invoke();
                    var entries = new List<LwwEntry?>((List<LwwEntry?>)context.Result!);
                    for (var i = 0; i < asked.Count; i++)
                    {
                        if (IsPast(asked[i]))
                            entries[i] = Row(asked[i]) is { } row ? new LwwEntry(asked[i], row) : null;
                    }

                    context.Result = entries;
                    return true;
                case "ApplyCrdtDeltaManyAsync" or "ApplyCrdtDeltaManyStampedAsync":
                    var deltas = (List<KeyValuePair<string, byte[]>>)request.GetArgument(0)!;
                    foreach (var (past, delta) in deltas.Where(d => IsPast(d.Key)))
                        Take(leaf, past, (LatticeMergeMode)request.GetArgument(1)!, delta);
                    var own = deltas.Where(d => !IsPast(d.Key)).ToList();
                    context.Result = null;
                    if (own.Count == 0)
                        return true;
                    request.SetArgument(0, own);
                    return false;
                case "GetCacheRefreshAsync":
                    await context.Invoke();
                    var (pending, delta2) = ((List<string>, StateDelta))context.Result!;
                    context.Result = (pending, new StateDelta
                    {
                        Entries = delta2.Entries, Version = delta2.Version, SplitKey = delta2.SplitKey,
                        MovedAwaySlots = delta2.MovedAwaySlots, MovedAwayVsc = delta2.MovedAwayVsc, DeliveryCursor = delta2.DeliveryCursor,
                    });
                    return true;
                case "GetEntriesAsync":
                    await context.Invoke();
                    context.Result = ((List<KeyValuePair<string, byte[]>>)context.Result!).Concat(Scanned().Select(r => new KeyValuePair<string, byte[]>(r.Key, r.Value.Value!))).ToList();
                    return true;
                case "GetKeysAsync":
                    await context.Invoke();
                    context.Result = ((List<string>)context.Result!).Concat(Scanned().Select(static r => r.Key)).ToList();
                    return true;
                case "CountAndNextSiblingAsync":
                    await context.Invoke();
                    context.Result = (LeafCountPage)context.Result! with { Count = ((LeafCountPage)context.Result!).Count + Scanned().Count() };
                    return true;
                case "DeleteRangeAndNextSiblingAsync" or "DeleteRangeAndNextSiblingStampedAsync":
                    await context.Invoke();
                    foreach (var (gone, _) in Scanned())
                        _rows.TryRemove((leaf, gone), out _);
                    return true;
                case "CountAsync":
                    await context.Invoke();
                    context.Result = (int)context.Result! + Scanned().Count();
                    return true;
            }

            return false;

            IEnumerable<(string Key, LwwValue<byte[]> Value)> Scanned()
            {
                string? Bound(int i) => request.GetArgumentCount() > i ? request.GetArgument(i) as string : null;
                return _rows.Where(r => r.Key.Item1 == leaf
                        && (Bound(0) is not { } from || string.CompareOrdinal(r.Key.Item2, from) >= 0)
                        && (Bound(1) is not { } to || string.CompareOrdinal(r.Key.Item2, to) < 0)
                        && (Bound(2) is not { } after || string.CompareOrdinal(r.Key.Item2, after) > 0)
                        && (Bound(3) is not { } before || string.CompareOrdinal(r.Key.Item2, before) < 0))
                    .OrderBy(static r => r.Key.Item2, StringComparer.Ordinal).Select(static r => (r.Key.Item2, r.Value)).ToList();
            }
        }

        private static IGrainFactory Factory(IIncomingGrainCallContext context) => context.TargetContext.ActivationServices.GetRequiredService<IGrainFactory>();

        private HybridLogicalClock Take(GrainId leaf, string key, LatticeMergeMode mode, byte[] delta)
        {
            lock (_rows)
            {
                _clock = HybridLogicalClock.Tick(_clock);
                var shape = mode switch
                {
                    LatticeMergeMode.GCounter => CrdtShape.ForGCounter(),
                    LatticeMergeMode.PnCounter => CrdtShape.ForPnCounter(),
                    LatticeMergeMode.GSet => CrdtShape.ForGSet(),
                    LatticeMergeMode.OrSet => CrdtShape.ForOrSet(),
                    _ => throw new NotSupportedException(mode.ToString()),
                };
                var held = _rows.TryGetValue((leaf, key), out var row) ? shape.DeserializeState(row.Value!) : shape.CreateEmpty();
                shape.MergeDelta(held, shape.DeserializeDelta(delta));
                _rows[(leaf, key)] = LwwValue<byte[]>.Create(shape.SerializeState(held), _clock);
                return _clock;
            }
        }
    }
}
