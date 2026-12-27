using System.Collections.Concurrent;
using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A committed batch's end brings its values to every shard that may own their keys. Each value has to come with
/// the stamp of its prepare: two shards that store it with stamps of their own do not agree on whether a range
/// delete came after it, and the key can come back when its slot moves (issue #7066).
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class BatchEndCarriesStampsIntegrationTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private static readonly string[] Keys = [.. Enumerable.Range(0, 32).Select(static i => $"k-{i:D3}")];
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown()
    {
        RangeDeleteWalkHook.Disarm();
        Hook.Disarm();
    }

    /// <summary>
    /// A batch is open while the tree is resized, the resized copy is split, and a range delete runs during that
    /// split after the batch's end. What it deleted stays deleted once the slots have moved.
    /// </summary>
    [Test]
    public async Task Keys_of_a_batch_that_a_range_delete_removed_during_a_split_stay_deleted(
        [Values("resized before the decision", "resized after the decision", "stamps read back at the second try", "across two trees", "a plain batch")] string how)
    {
        var logical = $"batch-end-{Guid.NewGuid():N}";
        var registry = _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(logical, new TreeRegistryEntry { ShardCount = 1 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(logical);
        foreach (var key in Keys)
            await tree.SetAsync(key, Encoding.UTF8.GetBytes("old"));

        Hook.Arm(how == "resized before the decision" ? nameof(ITxRegistryGrain.MarkCommittedAsync) : nameof(IShardRootGrain.AppendTxTerminalAsync));
        Hook.RefusesReport = Hook.FailsReadBackOnce = how == "stamps read back at the second try";
        var batch = Keys.Where(static (_, i) => i % 2 == 0).Select(static k => new KeyValuePair<string, byte[]>(k, Encoding.UTF8.GetBytes("batch"))).ToList();
        Task write = how == "across two trees"
            ? _cluster.GrainFactory.SetManyAtomicAsync([new LatticeTreeBatch(logical, batch), new LatticeTreeBatch($"{logical}-other", batch)], $"op-{logical}")
            : tree.SetManyAtomicAsync(batch);
        Assert.That(await Task.WhenAny(Hook.Reached, write).WaitAsync(Limit), Is.SameAs(Hook.Reached), "precondition: the batch is held");

        if (how.StartsWith("resized", StringComparison.Ordinal))
        {
            await tree.ResizeAsync(64, 64);
            await TestPoll.UntilAsync(() => tree.IsResizeCompleteAsync(), "the resize to complete", Limit);
            Assert.That(await registry.ResolveAsync(logical), Is.Not.EqualTo(logical), "precondition: the tree has a new copy");
        }

        var physical = await registry.ResolveAsync(logical);
        var delete = Task.FromResult(0);
        var ended = false;
        Hook.BeforeFlip = async () =>
        {
            Hook.Release();
            await write.WaitAsync(Limit);
            ended = true;
            var walked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            RangeDeleteWalkHook.ArmAfter(physical, () =>
            {
                walked.TrySetResult();
                return Task.CompletedTask;
            });
            delete = tree.DeleteRangeAsync("k-", "k-999");
            await walked.Task.WaitAsync(Limit);
        };

        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{logical}/0");
        await split.SplitAsync(0);
        await split.RunSplitPassAsync();
        await TestPoll.UntilAsync(() => split.IsIdleAsync(), "the split to complete", Limit);
        Assert.That(ended, Is.True, "precondition: the batch ended and the delete ran inside the split");
        await delete.WaitAsync(Limit);

        var alive = new List<string>();
        foreach (var key in Keys)
        {
            if (await tree.GetAsync(key) is { } value)
                alive.Add($"{key}={Encoding.UTF8.GetString(value)}");
        }

        TestContext.Out.WriteLine($"{how}: {Hook.WithStamp} values sent with a stamp, {Hook.WithoutStamp.Count} without; read-backs refused: {Hook.Refused}");
        Assert.Multiple(() =>
        {
            Assert.That(alive, Is.Empty);
            Assert.That(Hook.WithoutStamp, Is.Empty, "a value was sent without the stamp of its prepare");
            Assert.That(Hook.Refused, Is.EqualTo(how == "stamps read back at the second try" ? 1 : 0));
        });
    }

    /// <summary>
    /// A batch is decided, and its end has not reached the shard (issue #7168). Every read shows its values from the decision
    /// on, whichever copy of the tree has the leaves: the decision is on record under the tree's own name.
    /// </summary>
    [Test]
    public async Task A_decided_batch_is_shown_before_its_end_arrives(
        [Values("never resized", "resized", "resized twice", "resize undone")] string tree, [Values("key", "keys", "exists", "scan")] string read)
    {
        var logical = $"batch-shown-{Guid.NewGuid():N}";
        var registry = _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(logical, new TreeRegistryEntry { ShardCount = 1 });
        var lattice = _cluster.GrainFactory.GetGrain<ILattice>(logical);
        foreach (var key in Keys)
            await lattice.SetAsync(key, Encoding.UTF8.GetBytes("old"));
        for (var resizes = tree switch { "never resized" => 0, "resized twice" => 2, _ => 1 }; resizes > 0; resizes--)
        {
            await lattice.ResizeAsync(32 * resizes, 64);
            await TestPoll.UntilAsync(() => lattice.IsResizeCompleteAsync(), "the resize to complete", Limit);
            Assert.That(await registry.ResolveAsync(logical), Is.Not.EqualTo(logical), "precondition: the tree has a new copy");
        }

        if (tree == "resize undone")
        {
            await lattice.UndoResizeAsync();
            Assert.That(await registry.ResolveAsync(logical), Is.EqualTo(logical), "precondition: the first copy is back");
        }

        Hook.Arm(nameof(IShardRootGrain.AppendTxTerminalAsync));
        string[] added = [.. Keys.Select(static key => key + "-new")];
        var write = lattice.SetManyAtomicAsync([.. added.Select(static key => new KeyValuePair<string, byte[]>(key, Encoding.UTF8.GetBytes("batch")))]);
        Assert.That(await Task.WhenAny(Hook.Reached, write).WaitAsync(Limit), Is.SameAs(Hook.Reached), "precondition: the batch is held");

        var seen = 0;
        if (read == "keys")
        {
            seen = (await lattice.GetManyAsync([.. added])).Count(static pair => pair.Value is not null);
        }
        else if (read == "scan")
        {
            await foreach (var key in lattice.ScanKeysAsync())
                seen += key.EndsWith("-new", StringComparison.Ordinal) ? 1 : 0;
        }
        else
        {
            foreach (var key in added)
                seen += (read == "key" ? await lattice.GetAsync(key) is not null : await lattice.ExistsAsync(key)) ? 1 : 0;
        }

        Hook.Release();
        await write.WaitAsync(Limit);
        Assert.That(seen, Is.EqualTo(added.Length));
    }

    /// <summary>
    /// A batch of another cluster is committed here, and its end has not reached the shard yet when a split begins. The
    /// split then takes the values over itself. A later change of the old shard still wins on the new one.
    /// </summary>
    [Test]
    public async Task What_the_old_shard_does_after_a_replicated_batch_wins_over_the_value_a_split_carried_over(
        [Values("deleted by range", "deleted by key", "written")] string change)
    {
        var id = $"batch-end-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        foreach (var key in Keys)
            await tree.SetAsync(key, Encoding.UTF8.GetBytes("old"));

        var apply = _cluster.GrainFactory.GetGrain<IReplicationApplyGrain>(id);
        var batch = Guid.NewGuid();
        var stamp = new HybridLogicalClock { WallClockTicks = DateTimeOffset.UtcNow.UtcTicks, Counter = 0 };
        for (var i = 0; i < Keys.Length; i++)
            await apply.ApplyPreparedSetAsync(Keys[i], Encoding.UTF8.GetBytes("batch"), stamp, "elsewhere", null, 0, batch, Keys.Length, i);

        Hook.Arm(nameof(IShardRootGrain.AppendTxTerminalAsync), ofLocalBatch: false);
        Task EndAsync() => apply.ApplyTxTerminalAsync(batch, committed: true, shardIndex: 0, HybridLogicalClock.Tick(stamp), "elsewhere", atomicShardCount: 1);
        var end = EndAsync();
        await Hook.Reached.WaitAsync(Limit);

        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{id}/0");
        TreeShardSplitGrain.HoldBackgroundDrainForTest(id);
        try
        {
            await split.SplitAsync(0);
            Assert.That(Hook.WithStamp + Hook.WithoutStamp.Count, Is.Positive, "precondition: the split has carried the batch's values over");
            foreach (var key in Keys)
            {
                if (change == "deleted by range")
                    await tree.DeleteRangeAsync(key, key + "\0");
                else if (change == "deleted by key")
                    await tree.DeleteAsync(key);
                else
                    await tree.SetAsync(key, Encoding.UTF8.GetBytes("later"));
            }

            Hook.Release();
            await end.WaitAsync(Limit);

            // The peer may send it again at any time.
            await EndAsync().WaitAsync(Limit);
            await split.RunSplitPassAsync();
            await TestPoll.UntilAsync(() => split.IsIdleAsync(), "the split to complete", Limit);
        }
        finally
        {
            TreeShardSplitGrain.ReleaseBackgroundDrainForTest(id);
        }

        await EndAsync().WaitAsync(Limit);
        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var wrong = new List<string>();
        foreach (var key in Keys)
        {
            var value = await tree.GetAsync(key) is { } bytes ? Encoding.UTF8.GetString(bytes) : "absent";
            if (value != (change == "written" ? "later" : "absent"))
                wrong.Add($"{key} on shard {map.Resolve(key)}: {value}");
        }

        TestContext.Out.WriteLine($"{Hook.WithStamp} values sent with a stamp, {Hook.WithoutStamp.Count} without");
        Assert.That(wrong, Is.Empty);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<RangeDeleteWalkHook>();
            siloBuilder.AddOutgoingGrainCallFilter<Hook>();
        }
    }

    /// <summary>
    /// Holds a batch at one of its calls, acts before a split changes the map, and looks at every value that a batch's
    /// end takes to a shard.
    /// </summary>
    private sealed class Hook : IOutgoingGrainCallFilter
    {
        private static TaskCompletionSource s_reached = New(), s_released = New();
        private static string? s_heldCall;
        private static int s_withStamp, s_refused;

        private static bool s_ofLocalBatch;

        internal static Func<Task>? BeforeFlip;

        internal static bool RefusesReport { get; set; }

        internal static bool FailsReadBackOnce { get; set; }

        internal static ConcurrentQueue<string> WithoutStamp { get; } = [];

        internal static int WithStamp => s_withStamp;

        internal static int Refused => s_refused;

        internal static Task Reached => s_reached.Task;

        private static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static void Arm(string call, bool ofLocalBatch = true)
        {
            s_ofLocalBatch = ofLocalBatch;
            (s_reached, s_released, s_withStamp, s_refused) = (New(), New(), 0, 0);
            WithoutStamp.Clear();
            s_heldCall = call;
        }

        internal static void Release() => s_released.TrySetResult();

        internal static void Disarm()
        {
            s_heldCall = null;
            BeforeFlip = null;
            RefusesReport = FailsReadBackOnce = false;
            Release();
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            var caller = context.SourceContext?.GrainInstance;
            var call = context.InterfaceMethod?.Name;
            if ((s_ofLocalBatch ? caller is AtomicWriteGrain : caller is LatticeGrain) && call == s_heldCall)
            {
                s_reached.TrySetResult();
                await s_released.Task;
            }

            if (caller is AtomicWriteGrain && RefusesReport && call == nameof(ILatticePreparedDispatchGrain.SetManyPreparedAsync))
                throw new TypeLoadException(WalAppendFenceMethodProbe.UnresolvedAliasPrefix + " (test: a router that predates the report)");

            if (caller is AtomicWriteGrain && FailsReadBackOnce && call == nameof(IShardRootGrain.GetOriginalPrepareStampsAsync))
            {
                FailsReadBackOnce = false;
                Interlocked.Increment(ref s_refused);
                throw new TimeoutException("test: the first read-back fails");
            }

            if (s_heldCall is not null && call is nameof(IShardRootGrain.AppendTxTerminalAsync) or nameof(IBPlusLeafGrain.ApplyTxTerminalAsync))
                NoteValues(context);

            if (caller is TreeShardSplitGrain && call == nameof(ILatticeRegistry.ReassignSlotsAsync)
                && context.Request.GetArgument(1) is int[] { Length: > 0 }
                && Interlocked.Exchange(ref BeforeFlip, null) is { } before)
            {
                Task run;
                using (ExecutionContext.SuppressFlow())
                {
                    run = Task.Run(before);
                }

                await run;
            }

            await context.Invoke();
        }

        private static void NoteValues(IOutgoingGrainCallContext context)
        {
            for (var i = 0; i < context.Request.GetArgumentCount(); i++)
            {
                if (context.Request.GetArgument(i) is not IReadOnlyDictionary<string, byte[]> values)
                    continue;
                foreach (var key in values.Keys)
                {
                    if (LatticeOriginalPrepareStampContext.TryGetStamp(key, out _))
                        Interlocked.Increment(ref s_withStamp);
                    else
                        WithoutStamp.Enqueue($"{context.SourceId} -> {context.TargetId}: {key}");
                }
            }
        }
    }
}
