using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.BPlusTree.PublicApiContract;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// One leaf that two writers divide at once. In v10.6.0 a counter increase divided an overfull leaf without taking
/// the leaf's gate, beside a batch that held it. The second division finished after the first had shortened the leaf,
/// so its new leaf got an empty range, and the parent sent every read of the moved keys there. The first test forces
/// that order. The others open a tree v10.6.0 left like that and use it: every acknowledged row is still on the
/// leaf the first division made.
/// </summary>
[TestFixture, Category("Integration"), NonParallelizable]
public sealed class LeafDividedTwiceIntegrationTests
{
    private const int MaxLeafKeys = 16;
    private static readonly InMemoryWalStorageProvider SharedWal = new();
    private static readonly ConcurrentDictionary<GrainId, Action<LeafNodeState>> s_rowEdits = new();
    private static readonly ConcurrentDictionary<GrainId, int> s_openings = new();
    private static readonly ConcurrentDictionary<Guid, LeafSnapshotBlob> s_lastSnapshots = new();
    private static readonly ConcurrentDictionary<Guid, LeafSnapshotBlob> s_snapshotRows = new();
    private TestCluster _cluster = null!;

    /// <summary>What the second division was given.</summary>
    public enum Second
    {
        /// <summary>The key of the first: the new leaf owns [K, K).</summary>
        SameKey,

        /// <summary>A higher key P: the new leaf owns [P, K), and the old leaf ends at P again.</summary>
        HigherKey,
    }

    /// <summary>What became of a counter increase that v10.6.0 stored on the empty leaf.</summary>
    public enum Stray
    {
        None,
        InTheLog,
        InTheSnapshots,

        /// <summary>As in the log, and the full leaf divided again since, so the parent sends the key to a third leaf.</summary>
        BehindALaterDivision,
    }

    /// <summary>What the user does with the tree.</summary>
    public enum Use
    {
        Read,
        Write,
        Divide,
        Compact,
        Copy,
        Resize,
        DeleteAndResize,
        DeleteRange,
        DeleteRangeWhere,
        DeleteRangeWithKey,
    }

    [OneTimeSetUp]
    public async Task Up()
    {
        ProcessScopeMemoryGrainStorage.Reset();
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<Configurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
        await _cluster.WaitForAppendFenceGateAsync();
    }

    [OneTimeTearDown]
    public async Task Down()
    {
        Hold.Disarm();
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
        ProcessScopeMemoryGrainStorage.Reset();
    }

    [Test]
    public async Task Counter_increase_and_batch_that_divide_one_leaf_at_once_lose_no_key()
    {
        var (id, tree, shard) = await NewTreeAsync(partitions: 8);
        for (var i = 0; i < MaxLeafKeys; i++)
            await tree.SetAsync(Key(i), Value(i));
        var leaf = (await shard.GetLeftmostLeafIdAsync())!.Value;

        // A slow third write holds the first division back until the second writer has picked its key as well.
        Hold.Arm(leaf, Key(0));
        var slow = tree.SetManyAsync([new(Key(0), Value(0))]);
        await Hold.SlowWriteReached.WaitAsync(TimeSpan.FromSeconds(20));
        var batch = tree.SetManyAsync([new(Key(90), Value(90))]);
        await Hold.FirstReadsLog.WaitAsync(TimeSpan.FromSeconds(20));
        await Task.Delay(500);
        Hold.HoldNextLogRead();
        var increase = tree.GCounter("k91c").IncrementAsync("a", 3);
        var both = await Task.WhenAny(Hold.SecondReadsLog, Task.Delay(2000)) == Hold.SecondReadsLog;
        Hold.ReleaseSlowWrite();
        await slow.WaitAsync(TimeSpan.FromSeconds(30));
        await Task.Delay(1500);
        Hold.Disarm();
        await Task.WhenAll(batch, increase).WaitAsync(TimeSpan.FromSeconds(60));

        await TestPoll.UntilAsync(async () => (await ChainAsync(shard)).Count >= 2, "the division to finish", timeout: TimeSpan.FromSeconds(30));
        await Task.Delay(500);
        var state = $"second division began beside the first: {both}; {await DescribeAsync(shard)}";
        TestContext.Out.WriteLine(state);
        var missing = new List<string>();
        foreach (var i in Enumerable.Range(0, MaxLeafKeys).Append(90))
            if (await tree.GetAsync(Key(i)) is null)
                missing.Add(Key(i));
        if (await tree.GCounter("k91c").ValueAsync() != 3)
            missing.Add("k91c");
        Assert.That(missing, Is.Empty, state);
        Assert.That(await LeafChainTiling.FindBreaksAsync(_cluster.Client, shard), Is.Empty, state);
    }

    [Test]
    public Task Tree_with_an_empty_twin_leaf_keeps_every_key([Values] Stray stray, [Values] Use use) =>
        AssertKeepsEveryKeyAsync(Second.SameKey, stray, use);

    /// <summary>The other shape: the leaf that divided claims keys of the last one, and has old rows of them once it has opened again (issue #7087).</summary>
    [TestCase(Stray.InTheSnapshots, Use.Read)]
    [TestCase(Stray.InTheSnapshots, Use.Copy)]
    [TestCase(Stray.InTheSnapshots, Use.Resize)]
    [TestCase(Stray.None, Use.Write)]
    [TestCase(Stray.None, Use.Compact)]
    [TestCase(Stray.None, Use.Divide)]
    [TestCase(Stray.None, Use.Copy)]
    [TestCase(Stray.None, Use.Resize)]
    [TestCase(Stray.None, Use.DeleteAndResize)]
    [TestCase(Stray.None, Use.DeleteRange)]
    [TestCase(Stray.None, Use.DeleteRangeWhere)]
    [TestCase(Stray.None, Use.DeleteRangeWithKey)]
    [TestCase(Stray.InTheSnapshots, Use.Compact)]
    [TestCase(Stray.InTheSnapshots, Use.Write)]
    [TestCase(Stray.BehindALaterDivision, Use.Read)]
    public Task Tree_whose_twin_leaf_begins_at_a_higher_key_keeps_every_key(Stray stray, Use use) =>
        AssertKeepsEveryKeyAsync(Second.HigherKey, stray, use);

    /// <summary>
    /// Before a leaf answers a count it asks its next leaf where that begins (issue #7087). Each of these waits for its
    /// answer while the one it has asked waits for its own, so an answer that had to wait for that would never come.
    /// </summary>
    [Test]
    public async Task Leaves_that_are_counted_together_answer_each_other_at_once()
    {
        var (_, tree, shard) = await NewTreeAsync(partitions: 1);
        for (var i = 0; i < 60; i++)
            await tree.SetAsync(Key(i), Value(i));
        await TestPoll.UntilAsync(async () => (await LeafChainTiling.FindBreaksAsync(_cluster.Client, shard)).Count == 0, "the divisions to link", timeout: TimeSpan.FromSeconds(30));
        var chain = await ChainAsync(shard);
        Assert.That(chain, Has.Count.GreaterThanOrEqualTo(4), "precondition: three leaves in a row ask, and one more answers");
        foreach (var leaf in chain)
            s_rowEdits[leaf] = static row => row.NextLeafBegan = null;

        HoldFilter.HoldQuestions(chain.Take(3));
        await ReopenAsync([.. chain]);
        var reads = Task.WhenAll(chain.Select(leaf => Leaf(leaf).CountAsync()));
        await HoldFilter.ThreeAnswers.WaitAsync(TimeSpan.FromSeconds(30));

        Assert.That((await reads.WaitAsync(TimeSpan.FromSeconds(30))).Sum(), Is.EqualTo(60));
    }

    private async Task AssertKeepsEveryKeyAsync(Second second, Stray stray, Use use)
    {
        var (id, tree, shard) = await NewTreeAsync(partitions: 1);
        var plain = new SortedDictionary<string, string>(StringComparer.Ordinal);
        var counters = new SortedDictionary<string, long>(StringComparer.Ordinal);
        for (var i = 0; i < 40; i++)
        {
            plain[Key(i)] = $"v{i}";
            await tree.SetAsync(Key(i), Value(i));
        }

        foreach (var i in new[] { 5, 31, 35, 38 })
        {
            counters[$"k{i:D2}c"] = 5;
            await tree.GCounter($"k{i:D2}c").IncrementAsync("a", 5);
        }

        await TestPoll.UntilAsync(async () => (await LeafChainTiling.FindBreaksAsync(_cluster.Client, shard)).Count == 0, "the divisions to link", timeout: TimeSpan.FromSeconds(30));

        // The last leaf is the one the first division made, and the one before it is the leaf that divided.
        var chain = await ChainAsync(shard);
        var (oldId, fullId, emptyId) = (chain[^2], chain[^1], _cluster.Client.GetGrain<IBPlusLeafGrain>(Guid.NewGuid()).GetGrainId());
        var full = await Leaf(fullId).GetReclaimProbeAsync();
        var first = full.LowKeyInclusive!;
        var fullKeys = (await Leaf(fullId).GetKeysAsync()).ToList();
        var picked = second == Second.SameKey ? first : fullKeys[2];
        using (LatticeNewLeafIntentContext.BeginScope(emptyId))
            await Leaf(emptyId).InitializeSiblingAsync(new SiblingInitialization
            {
                TreeId = id, ShardIndex = 0, LowKeyInclusive = picked, HighKeyExclusive = full.HighKeyExclusive, NextSibling = fullId, PrevSibling = oldId,
            });
        var parent = (await shard.GetRootNodeRefAsync())!.Value;
        Assert.That(parent.IsLeaf, Is.False, "precondition: the root is a parent of leaves");
        await shard.LinkLeafSplitFromCaptureAsync(new SplitResult { PromotedKey = picked, NewSiblingId = emptyId, ChildIsLeaf = true, Donor = oldId });
        await Leaf(oldId).DriveStarvedCheckpointAsync();
        await Leaf(oldId).CaptureSnapshotAsync();
        await Leaf(fullId).DriveStarvedCheckpointAsync();
        await Leaf(fullId).CaptureSnapshotAsync();
        Assert.That(s_lastSnapshots.TryGetValue(fullId.GetGuidKey(), out var beforeTheStray), Is.True, "precondition: the full leaf stored a snapshot");
        if (stray != Stray.None)
        {
            counters["k38c"]++;
            await tree.GCounter("k38c").IncrementAsync("b", 1);
            Assert.That(await Leaf(emptyId).GetKeysAsync(), Is.EqualTo(new[] { "k38c" }), "precondition: the increase is on the empty leaf");
        }

        if (stray is Stray.InTheSnapshots or Stray.BehindALaterDivision)
        {
            // The full leaf's checkpoint is past the increase, which it never saw: in v10.6.0 it went on writing meanwhile.
            foreach (var leaf in new[] { emptyId, fullId })
            {
                await Leaf(leaf).DriveStarvedCheckpointAsync();
                await Leaf(leaf).CaptureSnapshotAsync();
            }

            Assert.That(s_lastSnapshots.ContainsKey(emptyId.GetGuidKey()), Is.True, "precondition: the empty leaf stored a snapshot");
            s_snapshotRows[fullId.GetGuidKey()] = beforeTheStray!;
        }

        s_rowEdits[emptyId] = row => row.HighKeyExclusive = first;
        s_rowEdits[fullId] = row => row.PrevSibling = emptyId;
        s_rowEdits[oldId] = row =>
        {
            row.NextSibling = emptyId;
            row.HighKeyExclusive = row.SplitKey = picked;
            row.SplitSiblingId = emptyId;
        };
        await ReopenAsync(oldId, fullId, emptyId);
        if (!s_snapshotRows.IsEmpty)
        {
            // Also the grains that keep the snapshots, which hold them in memory.
            var management = _cluster.Client.GetGrain<IManagementGrain>(0);
            for (var i = 0; i < 20 && !s_snapshotRows.IsEmpty; i++)
            {
                await management.ForceActivationCollection(TimeSpan.Zero);
                await Task.Delay(200);
                await Leaf(fullId).GetReclaimProbeAsync();
            }
        }

        if (stray is Stray.InTheSnapshots or Stray.BehindALaterDivision)
            Assert.That(await AmountOnAsync(fullId, "k38c"), Is.EqualTo(5), "precondition: only the empty leaf has the increase");
        if (stray == Stray.BehindALaterDivision)
        {
            var more = new Dictionary<string, LwwValue<byte[]>>();
            for (var i = 0; i < 12; i++)
            {
                plain[$"k37x{i:D2}"] = "more";
                more[$"k37x{i:D2}"] = LwwValue<byte[]>.Create(Encoding.UTF8.GetBytes("more"), new HybridLogicalClock { WallClockTicks = DateTime.UtcNow.Ticks });
            }

            // The full leaf asks the one before it first (issue #7084). That would open the empty leaf, which then hands its row on too early for this case.
            HoldFilter.AnswersForTheEmptyLeaf = true;
            var split = await Leaf(fullId).MergeManyAsync(more);
            HoldFilter.AnswersForTheEmptyLeaf = false;
            Assert.That(split?.PromotedKey, Is.Not.Null, "precondition: the full leaf divided again");
            await shard.LinkLeafSplitFromCaptureAsync(split!);
            Assert.That(string.CompareOrdinal(split!.PromotedKey, "k38c"), Is.LessThanOrEqualTo(0), "precondition: the counter moved on");
            Assert.That(await AmountOnAsync(split.NewSiblingId, "k38c"), Is.EqualTo(5), "precondition: only the empty leaf has the increase");
        }

        Assert.That(await Leaf(emptyId).GetReclaimProbeAsync(), Has.Property("HighKeyExclusive").EqualTo(first), "precondition: the empty range");
        Assert.That(await Leaf(oldId).GetNextSiblingAsync(), Is.EqualTo(emptyId), "precondition: the chain");

        // The first scan or count corrects a leaf that claims keys of the last one. What is tested has to meet it before that.
        var walksFirst = second == Second.SameKey || use == Use.Read;
        var state = walksFirst ? await DescribeAsync(shard) : "";

        var wrong = new List<string>();
        Assert.That((await _cluster.Client.GetGrain<IBPlusInternalGrain>(parent.NodeId).RouteWithMetadataAsync("k38c")).ChildId, stray == Stray.BehindALaterDivision ? Is.Not.EqualTo(emptyId) : Is.EqualTo(emptyId), "precondition: where the parent sends the counter");
        // The empty leaf hands on what it holds soon after it has opened.
        for (var i = 0; i < 30 && (await Leaf(emptyId).GetReclaimProbeAsync()).LiveRowCount > 0; i++)
            await Task.Delay(100);
        if (stray is Stray.InTheSnapshots or Stray.BehindALaterDivision)
        {
            await TestPoll.UntilAsync(() => Task.FromResult(RowsStored(emptyId) == 0), "the empty leaf to store that it holds nothing", timeout: TimeSpan.FromSeconds(10));
            await ReopenAsync(emptyId);
            Assert.That((await Leaf(emptyId).GetReclaimProbeAsync()).LiveRowCount, Is.Zero, "opened once more");
        }

        if (walksFirst)
            await CheckAsync(tree, "opened", plain, counters, wrong);
        else if (use is Use.Copy or Use.Resize or Use.DeleteAndResize or Use.DeleteRange or Use.DeleteRangeWhere or Use.DeleteRangeWithKey)
            await WriteAsync();

        // Both keys go to the last leaf. The one that divided reads them from the log as well when it opens.
        var (late, afterLate) = ($"{first}x", plain.Keys.First(key => string.CompareOrdinal(key, first) > 0));
        if (use is not (Use.Read or Use.Compact or Use.Divide))
        {
            await tree.SetAsync(late, Encoding.UTF8.GetBytes(plain[late] = "{\"n\":1}"));
            await tree.SetAsync(afterLate, Encoding.UTF8.GetBytes(plain[afterLate] = "end"));
            await ReopenAsync([.. await ChainAsync(shard)]);
            if (!walksFirst)
                Assert.That((await Leaf(oldId).GetAsync(afterLate) is not null, (await Leaf(oldId).GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive), Is.EqualTo((true, picked)), "precondition: the leaf that divided has the key and claims it");

            // Opened only after a delete, the last leaf would read that from the log.
            Assert.That(await tree.GetAsync(late), Is.Not.Null, "precondition: the last leaf is open and has the key");
        }

        switch (use)
        {
            case Use.Write:
                await WriteAsync();
                if (walksFirst)
                    await CheckAsync(tree, "written", plain, counters, wrong);
                await ReopenAsync([.. await ChainAsync(shard)]);
                await CheckAsync(tree, "written and opened again", plain, counters, wrong);
                break;
            case Use.Divide:
                for (var i = 40; i < 75; i++)
                {
                    plain[Key(i)] = $"v{i}";
                    await tree.SetAsync(Key(i), Value(i));
                }

                await WriteAsync();
                await CheckAsync(tree, "divided", plain, counters, wrong);
                break;
            case Use.Compact:
                for (var i = 0; i < 3; i++)
                    await _cluster.Client.GetGrain<ITombstoneCompactionGrain>(id).RunCompactionPassAsync();
                TestContext.Out.WriteLine($"reclaimed {await shard.ReclaimEmptyLeavesAsync(64)}");
                await CheckAsync(tree, "compacted", plain, counters, wrong);
                if ((await ChainAsync(shard)).Contains(emptyId))
                    wrong.Add($"compacted: the empty leaf is still there, {(await Leaf(emptyId).GetKeysAsync()).Count} rows");
                else
                    wrong.AddRange((await LeafChainTiling.FindBreaksAsync(_cluster.Client, shard)).Select(b => $"compacted: {b}"));
                await WriteAsync();
                await ReopenAsync([.. await ChainAsync(shard)]);
                await CheckAsync(tree, "compacted, written and opened again", plain, counters, wrong);
                break;
            case Use.Copy:
                await tree.SnapshotAsync($"{id}-copy", SnapshotMode.Offline);
                await TestPoll.UntilAsync(async () => await tree.IsSnapshotCompleteAsync(), "the copy", timeout: TimeSpan.FromSeconds(60));
                await CheckAsync(_cluster.Client.GetGrain<ILattice>($"{id}-copy"), "copy", plain, counters, wrong);
                await ReopenAsync([.. await ChainAsync(shard)]);
                await CheckAsync(tree, "copied and opened again", plain, counters, wrong);
                break;
            case Use.DeleteRange:
            case Use.DeleteRangeWhere:
            case Use.DeleteRangeWithKey:
                var (from, to) = (Key(29), afterLate);
                int deleted;
                if (use == Use.DeleteRangeWhere)
                {
                    deleted = await tree.DeleteRangeWherePredicateAsync(LatticePredicateTranslator.Translate<Row>(row => row.n == 1), from, to);
                }
                else
                {
                    using var once = use == Use.DeleteRangeWithKey ? LatticeIdempotencyContext.With(LatticeIdempotencyKey.Fresh()) : null;
                    deleted = await tree.DeleteRangeAsync(from, to);
                }

                bool Deletes(string key) => use == Use.DeleteRangeWhere ? key == late : string.CompareOrdinal(key, from) >= 0 && string.CompareOrdinal(key, to) < 0;
                var expected = plain.Keys.Concat(counters.Keys).Where(Deletes).ToList();
                foreach (var key in expected)
                    _ = plain.Remove(key) || counters.Remove(key);
                if (deleted != expected.Count)
                    wrong.Add($"deleted {deleted}, {expected.Count} is right");
                await CheckAsync(tree, "deleted a range", plain, counters, wrong);
                break;
            case Use.DeleteAndResize:
                await tree.DeleteAsync(late);
                plain.Remove(late);
                goto case Use.Resize;
            case Use.Resize:
                await tree.ResizeAsync(32, 32);
                await TestPoll.UntilAsync(async () => await tree.IsResizeCompleteAsync(), "the resize", timeout: TimeSpan.FromSeconds(60));
                await CheckAsync(tree, "resized", plain, counters, wrong);
                break;
        }

        TestContext.Out.WriteLine($"TWIN {second} {stray} {use}: {(wrong.Count == 0 ? "right" : string.Join(" | ", wrong))}");
        Assert.That(wrong, Is.Empty, state);

        async Task WriteAsync()
        {
            var keys = fullKeys.Where(plain.ContainsKey).TakeLast(6).ToList();
            await tree.SetAsync(keys[0], Encoding.UTF8.GetBytes("set"));
            plain[keys[0]] = "set";
            var before = await tree.GetWithVersionAsync(keys[1]);
            if (await tree.SetIfVersionAsync(keys[1], Encoding.UTF8.GetBytes("if"), before.Version))
                plain[keys[1]] = "if";
            else
                wrong.Add($"conditional write of {keys[1]} refused");
            if (await tree.GetOrSetAsync(keys[2], Encoding.UTF8.GetBytes("other")) is { } held)
                wrong.Add(Encoding.UTF8.GetString(held) == plain[keys[2]] ? "" : $"GetOrSet {keys[2]} answered {Encoding.UTF8.GetString(held)}");
            else
                wrong.Add($"GetOrSet of {keys[2]} wrote over a stored value");
            wrong.Remove("");
            if (!await tree.DeleteAsync(keys[3]))
                wrong.Add($"delete of {keys[3]} found nothing");
            plain.Remove(keys[3]);
            await tree.SetManyAsync([new(keys[4], Encoding.UTF8.GetBytes("many")), new(Key(1), Encoding.UTF8.GetBytes("many"))]);
            plain[keys[4]] = plain[Key(1)] = "many";
            await tree.DeleteRangeAsync(keys[5], keys[5] + "~");
            plain.Remove(keys[5]);
            foreach (var gone in counters.Keys.Where(c => string.CompareOrdinal(c, keys[5]) >= 0 && string.CompareOrdinal(c, keys[5] + "~") < 0).ToList())
                counters.Remove(gone);
            foreach (var counter in counters.Keys.ToList())
            {
                await tree.GCounter(counter).IncrementAsync("a", 10);
                counters[counter] += 10;
            }
        }
    }

    private static async Task CheckAsync(
        ILattice tree, string when, SortedDictionary<string, string> plain, SortedDictionary<string, long> counters, List<string> wrong)
    {
        var many = await tree.GetManyAsync([.. plain.Keys]);
        foreach (var (key, value) in plain)
        {
            var one = await tree.GetAsync(key) is { } bytes ? Encoding.UTF8.GetString(bytes) : "nothing";
            var ofMany = many.TryGetValue(key, out var m) ? Encoding.UTF8.GetString(m) : "nothing";
            if (one != value || ofMany != value)
                wrong.Add($"{when}: {key} reads {one}, {ofMany} in a batch, {value} is right");
        }

        foreach (var (key, value) in counters)
            if (await tree.GCounter(key).ValueAsync() is var read && read != value)
                wrong.Add($"{when}: counter {key} reads {read}, {value} is right");
        var expected = plain.Keys.Concat(counters.Keys).Order(StringComparer.Ordinal).ToList();
        foreach (var reverse in new[] { false, true })
        {
            var scanned = new List<string>();
            // raw-enumeration-ok: the scan itself is judged, and one that recovers could hide a missing key
            await foreach (var key in tree.KeysAsync(reverse: reverse))
                scanned.Add(key);
            if (reverse)
                scanned.Reverse();
            if (!scanned.SequenceEqual(expected))
                wrong.Add($"{when}: scan{(reverse ? " backwards" : "")} misses [{string.Join(' ', expected.Except(scanned))}], has twice or wrongly [{string.Join(' ', scanned.GroupBy(k => k).Where(g => g.Count() > 1 || !expected.Contains(g.Key)).Select(g => g.Key))}]");
        }

        // raw-enumeration-ok: the scan itself is judged, and one that recovers could hide a wrong value
        await foreach (var (key, value) in tree.EntriesAsync())
            if (plain.TryGetValue(key, out var right) && Encoding.UTF8.GetString(value) != right)
                wrong.Add($"{when}: scan has {Encoding.UTF8.GetString(value)} for {key}, {right} is right");
        if (await tree.CountAsync() is var count && count != expected.Count)
            wrong.Add($"{when}: count {count}, {expected.Count} is right");
    }

    private static string Key(int i) => $"k{i:D2}";

    private static byte[] Value(int i) => Encoding.UTF8.GetBytes($"v{i}");

    private IBPlusLeafGrain Leaf(GrainId id) => _cluster.Client.GetGrain<IBPlusLeafGrain>(id);

    private async Task<(string Id, ILattice Tree, IShardRootGrain Shard)> NewTreeAsync(int partitions)
    {
        var id = $"twice-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = MaxLeafKeys, MaxInternalChildren = 32, WalPartitions = partitions });
        return (id, _cluster.Client.GetGrain<ILattice>(id), _cluster.Client.GetGrain<IShardRootGrain>($"{id}/0"));
    }

    private async Task<List<GrainId>> ChainAsync(IShardRootGrain shard)
    {
        var chain = new List<GrainId>();
        for (var cursor = await shard.GetLeftmostLeafIdAsync(); cursor is { } id; cursor = await Leaf(id).GetNextSiblingAsync())
            chain.Add(id);
        return chain;
    }

    private async Task<string> DescribeAsync(IShardRootGrain shard)
    {
        var leaves = new List<string>();
        foreach (var id in await ChainAsync(shard))
        {
            var probe = await Leaf(id).GetReclaimProbeAsync();
            leaves.Add($"[{probe.LowKeyInclusive}, {probe.HighKeyExclusive}) {probe.LiveRowCount} rows");
        }

        return string.Join(" -> ", leaves);
    }

    private static int RowsStored(GrainId leaf)
    {
        var rows = 0;
        foreach (var _ in s_lastSnapshots[leaf.GetGuidKey()].EnumerateRows())
            rows++;
        return rows;
    }

    private async Task<long> AmountOnAsync(GrainId leaf, string counter) =>
        ((GCounter)CrdtShape.ForGCounter().DeserializeState((await Leaf(leaf).GetAsync(counter))!)).Value;

    /// <summary>Returns once each leaf has closed. Something may have opened it again already.</summary>
    private async Task ReopenAsync(params GrainId[] leaves)
    {
        var management = _cluster.Client.GetGrain<IManagementGrain>(0);
        var opened = leaves.Select(static leaf => s_openings.GetValueOrDefault(leaf)).ToArray();
        foreach (var leaf in leaves)
            await Leaf(leaf).ForceDeactivateAsync();
        for (var i = 0; i < leaves.Length; i++)
        {
            var (leaf, before) = (leaves[i], opened[i]);
            await TestPoll.UntilAsync(
                async () => s_openings.GetValueOrDefault(leaf) > before || await management.GetActivationAddress(Leaf(leaf)) is null,
                $"leaf {leaf} to close",
                timeout: TimeSpan.FromSeconds(30));
        }
    }

    private sealed class Configurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => new Storage()));
            siloBuilder.AddWalStorage(_ => SharedWal);
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<HoldFilter>();
        }
    }

    private sealed record Row(int n);

    /// <summary>Changes a leaf's stored row when the leaf next opens, as an older build left it.</summary>
    private sealed class Storage : IGrainStorage
    {
        private readonly ProcessScopeMemoryGrainStorage _inner = new();

        public async Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            await _inner.ReadStateAsync(stateName, grainId, grainState);
            if (grainState.State is LeafNodeState)
                s_openings.AddOrUpdate(grainId, 1, static (_, count) => count + 1);
            if (grainState.State is LeafNodeState row && s_rowEdits.TryRemove(grainId, out var edit))
            {
                edit(row);
                await _inner.WriteStateAsync(stateName, grainId, grainState);
            }

            if (grainState.State is LeafSnapshotBlob now && grainId.TryGetGuidKey(out var leaf, out _) && s_snapshotRows.TryRemove(leaf, out var then))
            {
                (now.Rows, now.EncodedRows, now.SnapshotBytes) = (then.Rows, then.EncodedRows, then.SnapshotBytes);
                await _inner.WriteStateAsync(stateName, grainId, grainState);
            }
        }

        public async Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            await _inner.WriteStateAsync(stateName, grainId, grainState);
            if (grainState.State is LeafSnapshotBlob && grainId.TryGetGuidKey(out var leaf, out _))
            {
                var copy = new GrainState<T>();
                await _inner.ReadStateAsync(stateName, grainId, copy);
                s_lastSnapshots[leaf] = (LeafSnapshotBlob)(object)copy.State!;
            }
        }

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => _inner.ClearStateAsync(stateName, grainId, grainState);
    }

    private static class Hold
    {
        private static GrainId s_leaf;
        private static string? s_slowKey;
        private static int s_holdRead;
        private static TaskCompletionSource s_slowReached = New(), s_slow = New(), s_first = New(), s_second = New(), s_read = New();

        internal static Task SlowWriteReached => s_slowReached.Task;

        internal static Task FirstReadsLog => s_first.Task;

        internal static Task SecondReadsLog => s_second.Task;

        internal static void Arm(GrainId leaf, string slowKey)
        {
            (s_slowReached, s_slow, s_first, s_second, s_read) = (New(), New(), New(), New(), New());
            s_leaf = leaf;
            s_slowKey = slowKey;
        }

        internal static void HoldNextLogRead() => Volatile.Write(ref s_holdRead, 1);

        internal static void ReleaseSlowWrite() => s_slow.TrySetResult();

        internal static void Disarm()
        {
            s_slowKey = null;
            Volatile.Write(ref s_holdRead, 0);
            s_slow.TrySetResult();
            s_read.TrySetResult();
        }

        internal static async Task PassAsync(IOutgoingGrainCallContext context)
        {
            var name = context.InterfaceMethod?.Name;
            if (s_slowKey is { } key && name is not null && name.StartsWith("Append", StringComparison.Ordinal) && Writes(context, key))
            {
                s_slowReached.TrySetResult();
                await s_slow.Task;
            }
            else if (context.SourceId == s_leaf && name is ("GetSplitCutAsync" or "GetHeadOffsetAsync"))
            {
                if (Volatile.Read(ref s_holdRead) == 1)
                {
                    s_second.TrySetResult();
                    await s_read.Task;
                }
                else
                {
                    s_first.TrySetResult();
                }
            }
        }

        private static bool Writes(IOutgoingGrainCallContext context, string key) => context.Request.GetArgument(0) switch
        {
            WalRecord record => record.Key == key,
            IEnumerable<WalRecord> batch => batch.Any(r => r.Key == key),
            WalMergedAppendPart[] parts => parts.Any(p => p.Entries.Any(r => r.Key == key)),
            _ => false,
        };

        private static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class HoldFilter : IOutgoingGrainCallFilter
    {
        internal static volatile bool AnswersForTheEmptyLeaf;
        private static HashSet<GrainId> s_asking = [];
        private static int s_asked, s_answered;
        private static TaskCompletionSource s_allAsk = new(), s_allAnswered = new();

        internal static Task ThreeAnswers => s_allAnswered.Task;

        /// <summary>The first question of each of these leaves goes out only once all of them ask.</summary>
        internal static void HoldQuestions(IEnumerable<GrainId> leaves)
        {
            (s_asked, s_answered) = (0, 0);
            (s_allAsk, s_allAnswered) = (new(TaskCreationOptions.RunContinuationsAsynchronously), new(TaskCreationOptions.RunContinuationsAsynchronously));
            Volatile.Write(ref s_asking, [.. leaves]);
        }

        private static bool TakeQuestion(IOutgoingGrainCallContext context)
        {
            if (context.MethodName != nameof(IBPlusLeafGrain.GetKeyRangeAndNextSiblingAsync) || context.SourceId is not { } source)
                return false;
            var asking = Volatile.Read(ref s_asking);
            lock (asking)
                return asking.Remove(source);
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            await Hold.PassAsync(context);
            if (AnswersForTheEmptyLeaf && context.MethodName == nameof(IBPlusLeafGrain.GetKeyRangeAndPrevSiblingAsync))
            {
                context.Result = new LeafPrevChainLink { DividedInto = context.SourceId };
                return;
            }

            if (!TakeQuestion(context))
            {
                await context.Invoke();
                return;
            }

            if (Interlocked.Increment(ref s_asked) == 3)
                s_allAsk.TrySetResult();
            await s_allAsk.Task;
            await context.Invoke();
            if (Interlocked.Increment(ref s_answered) == 3)
                s_allAnswered.TrySetResult();
        }
    }
}