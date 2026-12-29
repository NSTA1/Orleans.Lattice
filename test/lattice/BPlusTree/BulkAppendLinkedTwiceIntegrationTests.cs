using System.Text;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A bulk append links its new leaves one after the other, and a parent can divide on the way. When the
/// linking begins again after that, each leaf must stay under the one parent that covers its keys (issue #7125).
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class BulkAppendLinkedTwiceIntegrationTests
{
    private const int Leaves = 14;
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        LastLink.Disarm();
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void TearDown() => LastLink.Disarm();

    [Test]
    public async Task Every_key_stays_readable_when_an_emptied_leaf_of_a_bulk_append_is_folded(
        [Values("once", "write beside", "broken off", "broken off at a divided parent")] string linked)
    {
        var (tree, shard, keys, entries) = await CreateAsync();
        var lastLeaf = keys[3 + 4 * (Leaves - 1)];
        if (linked == "once")
        {
            await shard.BulkAppendAsync("append", entries).WaitAsync(Limit);
        }
        else
        {
            var reached = linked == "broken off at a divided parent" ? LastLink.FailLinkOfAParent() : LastLink.Arm(lastLeaf, fail: linked == "broken off");
            var append = shard.BulkAppendAsync("append", entries);
            await (await Task.WhenAny(reached, append)).WaitAsync(Limit);
            Assert.That(reached.IsCompletedSuccessfully, Is.True, "precondition: the append has reached the link");
            if (linked == "write beside")
            {
                // A batch write is let in beside the append, as a single write is not, and completes the append too.
                // Existing keys, so that it divides no leaf.
                var write = tree.SetManyAsync([KeyValuePair.Create("a", "a"u8.ToArray()), KeyValuePair.Create(keys[0], Encoding.UTF8.GetBytes(keys[0]))]);
                await LastLink.AttachedBeside.WaitAsync(Limit);

                // The write waits for the append to link. If it did not, the second link would come now.
                await TestPoll.TryUntilAsync(() => LastLink.LinkedBeside.IsCompleted, TimeSpan.FromSeconds(1));
                LastLink.Disarm();
                await Task.WhenAll(append, write).WaitAsync(Limit);
            }
            else
            {
                Assert.That(async () => await append.WaitAsync(Limit), Throws.Exception, "precondition: the append broke off");
                await shard.BulkAppendAsync("append", entries).WaitAsync(Limit);
            }
        }

        Assert.That(await LeafChainTiling.FindBreaksAsync(_cluster.GrainFactory, shard), Is.Empty, "chain and routing after the append");
        Assert.That(await LeavesEnteredTwiceAsync(shard), Is.Empty);
        await AssertReadableWhileLeavesAreFoldedAsync(tree, shard, keys);
    }

    /// <summary>
    /// The same without a bulk append: a leaf divides, its new half becomes the first leaf of the parent's new half, and
    /// the shard root stops before it has stored that the parent divided. It then links the leaf's new half again.
    /// </summary>
    [Test]
    public async Task A_leaf_division_whose_link_is_made_again_after_the_parent_divided_is_entered_once()
    {
        var (tree, shard, keys, entries) = await CreateAsync();
        var present = entries.Take(3 + 4 * 7).ToList();
        await shard.BulkAppendAsync("append", present).WaitAsync(Limit);
        await shard.ReopenLeavesAsync(_cluster.GrainFactory);

        // Eight leaves, the most the parent holds. The fourth divides, so its new half is the fifth of nine.
        var parentDivided = LastLink.FailWritesAfterAParentDivides();
        Assert.That(async () => await tree.SetAsync(keys[13] + "x", "x"u8.ToArray()).WaitAsync(Limit), Throws.Exception, "precondition: the write broke off");
        Assert.That(parentDivided.IsCompletedSuccessfully, Is.True, "precondition: the parent has divided");
        await shard.ForceDeactivateAsync();
        var management = _cluster.GrainFactory.GetGrain<IManagementGrain>(0);
        await TestPoll.UntilAsync(async () => await management.GetActivationAddress(shard) is null, "the shard root to have stopped", timeout: Limit);
        LastLink.Disarm();

        await tree.SetAsync(keys[13] + "x", Encoding.UTF8.GetBytes(keys[13] + "x")).WaitAsync(Limit);

        var written = present.Select(static entry => entry.Key).Append(keys[13] + "x").ToList();
        Assert.That(await UnreadableAsync(tree, written), Is.Empty);
        Assert.That(await LeafChainTiling.FindBreaksAsync(_cluster.GrainFactory, shard), Is.Empty);
        Assert.That(await LeavesEnteredTwiceAsync(shard), Is.Empty);
    }

    /// <summary>
    /// Parents with the default 128 children. A streaming bulk load makes 79 new leaves for each append to a shard by
    /// default. Only the leaves hold fewer keys here.
    /// </summary>
    [TestCase(5, 79)]
    [TestCase(1, 137)]
    [TestCase(2, 160)]
    public async Task A_run_of_appends_with_default_sizes_keeps_every_key_readable_when_one_of_them_is_linked_twice(
        int brokenOff, int newLeaves)
    {
        var perAppend = newLeaves * 4;
        var id = $"append-run-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4, MaxInternalChildren = 128 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        var shard = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0");
        foreach (var key in new[] { "a", "b", "c", "d" })
        {
            await tree.SetAsync(key, Encoding.UTF8.GetBytes(key));
        }

        var keys = Enumerable.Range(0, brokenOff * perAppend).Select(static i => $"k-{i:D5}").ToArray();
        for (var append = 0; append < brokenOff; append++)
        {
            var entries = keys.Skip(append * perAppend).Take(perAppend).Select(static key => KeyValuePair.Create(key, Encoding.UTF8.GetBytes(key))).ToList();
            if (append == brokenOff - 1)
            {
                var reached = LastLink.Arm(entries[^4].Key, fail: true);
                Assert.That(async () => await shard.BulkAppendAsync($"append-{append}", entries).WaitAsync(Limit), Throws.Exception, "precondition: the append broke off");
                Assert.That(reached.IsCompletedSuccessfully, Is.True, "precondition: it broke off at its last leaf");
            }

            await shard.BulkAppendAsync($"append-{append}", entries).WaitAsync(Limit);
        }

        var breaks = await LeafChainTiling.FindBreaksAsync(_cluster.GrainFactory, shard);
        var missingInScan = keys.Except(await ScanAsync(tree)).ToList();
        var unreadable = await UnreadableAsync(tree, keys);
        TestContext.Out.WriteLine($"{newLeaves} leaves, append {brokenOff} linked twice: misrouted leaves {breaks.Count}, not in the scan {missingInScan.Count}, unreadable {unreadable.Count} of {keys.Length}: {Describe(unreadable.Take(4))}");
        Assert.That(breaks, Is.Empty);
        Assert.That(unreadable, Is.Empty);
        Assert.That(await LeavesEnteredTwiceAsync(shard), Is.Empty);
    }

    /// <summary>
    /// A batch write that was let in before the append reaches the new leaves through the chain and divides them. The
    /// halves are then linked before the leaves they come from.
    /// </summary>
    [Test]
    public async Task Leaves_whose_halves_a_batch_write_has_linked_first_go_to_the_parent_that_covers_them()
    {
        var (tree, shard, keys, entries) = await CreateAsync();
        var written = keys.Skip(3 + 4 * (Leaves - 8)).Where(static (_, i) => i % 4 == 0).Select(static key => key + "x").ToArray();
        var writeReached = LastLink.Hold(nameof(IBPlusLeafGrain.SetManyStampedAsync));
        var write = tree.SetManyAsync([.. written.Select(static key => KeyValuePair.Create(key, Encoding.UTF8.GetBytes(key)))]);
        await writeReached.WaitAsync(Limit);
        // Held after this call: the new leaves are in the chain, and none is linked to a parent.
        var linkReached = LastLink.Hold(nameof(IBPlusLeafGrain.NarrowHighKeyAsync), afterwards: true);
        var append = shard.BulkAppendAsync("append", entries);
        await (await Task.WhenAny(linkReached, append)).WaitAsync(Limit);
        Assert.That(append.IsCompleted, Is.False, "precondition: the append has not linked a leaf");

        LastLink.Release(nameof(IBPlusLeafGrain.SetManyStampedAsync));
        await write.WaitAsync(Limit);
        LastLink.Disarm();
        await append.WaitAsync(Limit);

        Assert.That(await LeafChainTiling.FindBreaksAsync(_cluster.GrainFactory, shard), Is.Empty);
        Assert.That(await LeavesEnteredTwiceAsync(shard), Is.Empty);
        Assert.That(await UnreadableAsync(tree, keys.Concat(written)), Is.Empty);
    }

    /// <summary>
    /// v10.6.0 has linked the leaves of a stored append a second time at the tree's right edge, and has stopped again.
    /// The parents above can then be in the wrong order, which no later link puts right. Completing the append must not
    /// make it worse, and every key stays readable.
    /// </summary>
    [Test]
    public async Task An_append_that_an_older_build_has_linked_twice_is_completed_without_further_damage()
    {
        var (tree, shard, keys, entries) = await CreateAsync();
        _ = LastLink.Arm(keys[3 + 4 * (Leaves - 1)], fail: true);
        Assert.That(async () => await shard.BulkAppendAsync("append", entries).WaitAsync(Limit), Throws.Exception, "precondition: the append broke off");
        await LinkAsAnOlderBuildAsync(shard, Leaves - 1);
        Assert.That(await LeavesEnteredTwiceAsync(shard), Is.Not.Empty, "precondition: the older build has entered leaves twice");
        var before = await LeafChainTiling.FindBreaksAsync(_cluster.GrainFactory, shard);

        await shard.BulkAppendAsync("append", entries).WaitAsync(Limit);

        var after = await LeafChainTiling.FindBreaksAsync(_cluster.GrainFactory, shard);
        TestContext.Out.WriteLine($"misrouted leaves before {before.Count}, after {after.Count}");
        Assert.That(after, Has.Count.LessThanOrEqualTo(before.Count));
        Assert.That(await UnreadableAsync(tree, keys), Is.Empty);
        Assert.That(keys.Except(await ScanAsync(tree)), Is.Empty);
    }

    [Test]
    public async Task The_orphan_repair_deletes_no_key_of_a_tree_that_an_older_build_has_linked_twice()
    {
        var (tree, shard, keys, entries) = await CreateAsync();
        await shard.BulkAppendAsync("append", entries).WaitAsync(Limit);
        await LinkAsAnOlderBuildAsync(shard, Leaves);
        var breaks = await LeafChainTiling.FindBreaksAsync(_cluster.GrainFactory, shard);
        Assert.That(breaks, Is.Not.Empty, "precondition: the parents send keys to other leaves");

        var repair = await shard.RepairOrphanedLeavesAsync(null, dryRun: false);

        TestContext.Out.WriteLine($"misrouted {breaks.Count}; orphan repair: " + Describe(repair.Findings.Select(static f => $"{f.Disposition} {f.LeafId}")));
        Assert.That(await UnreadableAsync(tree, keys), Is.Empty);
        Assert.That(keys.Except(await ScanAsync(tree)), Is.Empty);
    }
    private async Task<(ILattice Tree, IShardRootGrain Shard, string[] Keys, List<KeyValuePair<string, byte[]>> Entries)> CreateAsync()
    {
        var id = $"append-linked-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4, MaxInternalChildren = 8 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        await tree.SetAsync("a", "a"u8.ToArray());

        // Three keys fill the first leaf; the rest makes the new leaves.
        var keys = Enumerable.Range(0, 3 + 4 * Leaves).Select(static i => $"k-{i:D3}").ToArray();
        return (tree, _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0"), keys,
            keys.Select(static key => KeyValuePair.Create(key, Encoding.UTF8.GetBytes(key))).ToList());
    }

    /// <summary>Empties the new leaves one by one, has them folded, and reads what is left each time.</summary>
    private static async Task AssertReadableWhileLeavesAreFoldedAsync(ILattice tree, IShardRootGrain shard, string[] keys)
    {
        Assert.That(await UnreadableAsync(tree, keys), Is.Empty, "after the append");
        for (var leaf = 0; leaf < Leaves; leaf++)
        {
            foreach (var key in keys.Skip(3 + 4 * leaf).Take(4))
            {
                await tree.DeleteAsync(key);
            }

            var folded = await shard.ReclaimEmptyLeavesAsync(int.MaxValue);
            var left = keys.Take(3).Concat(keys.Skip(3 + 4 * (leaf + 1))).ToArray();
            var unreadable = await UnreadableAsync(tree, left);
            var scanned = await ScanAsync(tree);
            TestContext.Out.WriteLine($"leaf {leaf} emptied, folded {folded}, not in the scan: {Describe(left.Except(scanned))}, unreadable: {Describe(unreadable)}");
            Assert.That(unreadable, Is.Empty, $"after new leaf {leaf} was emptied and folded");
        }
    }

    /// <summary>The leaves that are entered more than once in the parents of <paramref name="shard"/>.</summary>
    private async Task<List<GrainId>> LeavesEnteredTwiceAsync(IShardRootGrain shard)
    {
        var level = new List<GrainId> { (await shard.GetRootNodeRefAsync())!.Value.NodeId };
        while (true)
        {
            var below = new List<GrainId>();
            var leaves = false;
            foreach (var node in level)
            {
                var table = await _cluster.GrainFactory.GetGrain<IBPlusInternalGrain>(node).GetRoutingTableAsync();
                below.AddRange(table.ChildIds);
                leaves |= table.ChildrenAreLeaves;
            }

            if (leaves)
            {
                return below.GroupBy(static id => id).Where(static group => group.Count() > 1).Select(static group => group.Key).ToList();
            }

            level = below;
        }
    }

    /// <summary>
    /// Links the first <paramref name="count"/> new leaves once more as builds up to v10.6.0 do: each at the last
    /// parent of the tree, whichever keys that covers.
    /// </summary>
    private async Task LinkAsAnOlderBuildAsync(IShardRootGrain shard, int count)
    {
        var leaves = new List<(string Low, GrainId Id)>();
        for (var next = await shard.GetLeftmostLeafIdAsync(); next is { } id;)
        {
            var link = await _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(id).GetKeyRangeAndNextSiblingAsync();
            if (link.KeyRange.LowKeyInclusive is { } low)
            {
                leaves.Add((low, id));
            }

            next = link.NextSibling;
        }

        foreach (var (low, id) in leaves.Take(count))
        {
            var path = new Stack<GrainId>([(await shard.GetRootNodeRefAsync())!.Value.NodeId]);
            while (await _cluster.GrainFactory.GetGrain<IBPlusInternalGrain>(path.Peek()).GetRightmostChildWithMetadataAsync() is { ChildrenAreLeaves: false } step)
            {
                path.Push(step.ChildId);
            }

            var pending = new List<(string Key, GrainId Child)> { (low, id) };
            while (pending.Count > 0)
            {
                Assert.That(path, Is.Not.Empty, "precondition: the root has room");
                var parent = _cluster.GrainFactory.GetGrain<IBPlusInternalGrain>(path.Pop());
                var divided = new List<(string, GrainId)>();
                foreach (var (key, child) in pending)
                {
                    if (await parent.AcceptSplitAsync(key, child) is { } split)
                    {
                        divided.Add((split.PromotedKey, split.NewSiblingId));
                        divided.AddRange(split.Additional?.Select(static more => (more.PromotedKey, more.NewSiblingId)) ?? []);
                    }
                }

                pending = divided;
            }
        }
    }

    private static async Task<List<string>> ScanAsync(ILattice tree)
    {
        var scanned = new List<string>();
        await foreach (var key in tree.ScanKeysAsync())
        {
            scanned.Add(key);
        }

        return scanned;
    }

    private static string Describe(IEnumerable<string> items) => string.Join("; ", items) is { Length: > 0 } text ? text : "none";

    private static async Task<List<string>> UnreadableAsync(ILattice tree, IEnumerable<string> keys)
    {
        var unreadable = new List<string>();
        foreach (var key in keys)
        {
            try
            {
                if (await tree.GetAsync(key).WaitAsync(Limit) is not { } value || Encoding.UTF8.GetString(value) != key)
                {
                    unreadable.Add($"{key} (absent)");
                }
            }
            catch (Exception ex)
            {
                unreadable.Add($"{key} ({ex.GetType().Name}: {ex.Message[..Math.Min(160, ex.Message.Length)]})");
            }
        }

        return unreadable;
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(static options => options.TombstoneGracePeriod = TimeSpan.Zero);
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<LastLink>();
        }
    }

    /// <summary>Holds calls of the shard root, or fails the first one that links the append's last leaf to a parent.</summary>
    private sealed class LastLink : IOutgoingGrainCallFilter
    {
        private static readonly Lock Sync = new();
        private static (string Separator, bool Fail, TaskCompletionSource Reached, TaskCompletionSource Released)? _armed;
        private static TaskCompletionSource? _held;

        private static string? _heldSeparator;

        private static TaskCompletionSource _attachedBeside = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private static TaskCompletionSource _linkedBeside = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Completes once another call begins to complete the append whose link is held: it attaches the new leaves first.</summary>
        public static Task AttachedBeside => _attachedBeside.Task;

        /// <summary>Completes once another call has made the link that is held.</summary>
        public static Task LinkedBeside => _linkedBeside.Task;
        private static TaskCompletionSource? _parentLink;
        private static TaskCompletionSource? _parentDivision;
        private static readonly Dictionary<string, (TaskCompletionSource Reached, TaskCompletionSource Released, bool Afterwards, bool Used)> Holds = [];

        public static Task Arm(string separator, bool fail)
        {
            lock (Sync)
            {
                var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _attachedBeside = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _linkedBeside = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _armed = (separator, fail, reached, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
                return reached.Task;
            }
        }

        /// <summary>Fails the next call that links a new half of a divided parent one level higher.</summary>
        public static Task FailLinkOfAParent()
        {
            lock (Sync)
            {
                return (_parentLink = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
            }
        }

        /// <summary>Lets the shard root store nothing once a parent has divided on taking a leaf, as if it had stopped there.</summary>
        public static Task FailWritesAfterAParentDivides()
        {
            lock (Sync)
            {
                return (_parentDivision = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
            }
        }

        /// <summary>Holds the next call of the shard root to <paramref name="method"/>, before it or after it.</summary>
        public static Task Hold(string method, bool afterwards = false)
        {
            lock (Sync)
            {
                var hold = (new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
                    new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously), afterwards, false);
                Holds[method] = hold;
                return hold.Item1.Task;
            }
        }

        public static void Release(string method)
        {
            lock (Sync)
            {
                if (Holds.Remove(method, out var hold))
                {
                    hold.Released.TrySetResult();
                }
            }
        }

        public static void Disarm()
        {
            lock (Sync)
            {
                _armed = null;
                _parentLink = null;
                _parentDivision = null;
                _held?.TrySetResult();
                _held = null;
                foreach (var method in Holds.Keys.ToList())
                {
                    Release(method);
                }
            }
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            TaskCompletionSource? released = null;
            TaskCompletionSource? releasedAfterwards = null;
            TaskCompletionSource? reachedAfterwards = null;
            lock (Sync)
            {
                if (context.SourceContext?.GrainInstance is ShardRootGrain && Holds.TryGetValue(context.MethodName, out var hold) && !hold.Used)
                {
                    Holds[context.MethodName] = hold with { Used = true };
                    if (hold.Afterwards)
                    {
                        (reachedAfterwards, releasedAfterwards) = (hold.Reached, hold.Released);
                    }
                    else
                    {
                        hold.Reached.TrySetResult();
                        released = hold.Released;
                    }
                }

                if (_parentLink is { } parentLink
                    && context.SourceContext?.GrainInstance is ShardRootGrain
                    && context.MethodName == nameof(IBPlusInternalGrain.AcceptSplitAsync)
                    && context.Request.GetArgument(1) is GrainId child && child.Type == context.TargetId.Type)
                {
                    _parentLink = null;
                    parentLink.TrySetResult();
                    throw new TimeoutException("The test breaks the append off here.");
                }

                if (_armed is { } armed
                    && context.SourceContext?.GrainInstance is ShardRootGrain
                    && context.MethodName == nameof(IBPlusInternalGrain.AcceptSplitAsync)
                    && context.Request.GetArgument(0) as string == armed.Separator)
                {
                    _armed = null;
                    armed.Reached.TrySetResult();
                    if (armed.Fail)
                    {
                        throw new TimeoutException("The test breaks the append off here.");
                    }

                    _held = released = armed.Released;
                    _heldSeparator = armed.Separator;
                }
            }

            if (released is not null)
            {
                await released.Task;
            }

            var division = context.SourceContext?.GrainInstance is ShardRootGrain ? _parentDivision : null;
            if (division is { Task.IsCompleted: true } && context.MethodName.StartsWith("WriteState", StringComparison.Ordinal))
            {
                throw new TimeoutException("The shard root stores nothing any more.");
            }

            await context.Invoke();
            if (released is null && _held is not null && context.SourceContext?.GrainInstance is ShardRootGrain)
            {
                if (context.MethodName == nameof(IBPlusLeafGrain.SetPrevSiblingAsync))
                {
                    _attachedBeside.TrySetResult();
                }
                else if (context.MethodName == nameof(IBPlusInternalGrain.AcceptSplitAsync) && context.Request.GetArgument(0) as string == _heldSeparator)
                {
                    _linkedBeside.TrySetResult();
                }
            }

            if (division is not null && context.MethodName == nameof(IBPlusInternalGrain.AcceptSplitAsync) && context.Result is SplitResult)
            {
                division.TrySetResult();
            }

            if (releasedAfterwards is not null)
            {
                reachedAfterwards!.TrySetResult();
                await releasedAfterwards.Task;
            }
        }
    }
}
