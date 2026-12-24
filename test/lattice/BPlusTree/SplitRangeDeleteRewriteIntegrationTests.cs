using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.BPlusTree.PublicApiContract;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A key is written again after a range delete that ran inside a shard split, and the new shard's
/// leaf opens in between. The two shards share the log, so the opening leaf applies the old shard's
/// range delete to the row that was already copied to it. The later write must still arrive
/// (issue #7032), and a later delete must still win.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class SplitRangeDeleteRewriteIntegrationTests
{
    /// <summary>When the new shard's leaf opens again.</summary>
    public enum Opening { Never, BeforeTheDeleteReturns, AfterTheDelete, AfterTheRewrite }

    /// <summary>What follows the range delete.</summary>
    public enum Rewrite { Batch, SingleWrites, AtomicBatch, BatchThenRangeDelete, BatchThenSingleDeletes }

    private static readonly InMemoryWalStorageProvider SharedWal = new();

    [OneTimeSetUp]
    public void OneTimeSetUp() => ProcessScopeMemoryGrainStorage.Reset();

    [OneTimeTearDown]
    public void OneTimeTearDown() => ProcessScopeMemoryGrainStorage.Reset();

    [TearDown]
    public void TearDown()
    {
        SplitHold.Disarm();
        ForwardHold.Release();
    }

    [Test]
    public async Task A_key_written_again_after_a_range_delete_inside_a_split_survives_an_opening_of_the_new_leaf(
        [Values] Opening opening, [Values] Rewrite rewrite)
    {
        var last = rewrite is Rewrite.BatchThenRangeDelete or Rewrite.BatchThenSingleDeletes ? "absent" : "v2";
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        await using var cluster = builder.Build();
        await cluster.DeployAsync();
        var id = $"split-rewrite-{Guid.NewGuid():N}";
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1 });
        var tree = cluster.Client.GetGrain<ILattice>(id);
        var keys = Enumerable.Range(0, 24).Select(i => $"k-{i:D3}").ToArray();
        await tree.SetManyAsync([.. keys.Select(key => KeyValuePair.Create(key, "v1"u8.ToArray()))]);
        var copied = new List<string>();
        SplitHold.Arm(async () =>
        {
            var target = cluster.Client.GetGrain<IShardRootGrain>($"{id}/1");
            var leaf = cluster.Client.GetGrain<IBPlusLeafGrain>((await target.GetLeftmostLeafIdAsync())!.Value);
            foreach (var key in keys)
            {
                if (await leaf.GetRawEntryAsync(key) is { IsTombstone: false }) copied.Add(key);
            }

            var source = cluster.Client.GetGrain<IBPlusLeafGrain>((await cluster.Client.GetGrain<IShardRootGrain>($"{id}/0").GetLeftmostLeafIdAsync())!.Value);
            await DeleteAsync(reopen: opening == Opening.BeforeTheDeleteReturns);
            if (opening == Opening.AfterTheDelete) await ReopenAsync();
            KeyValuePair<string, byte[]>[] second = [.. keys.Select(key => KeyValuePair.Create(key, "v2"u8.ToArray()))];
            if (rewrite == Rewrite.SingleWrites)
            {
                foreach (var (key, value) in second) await tree.SetAsync(key, value);
            }
            else if (rewrite == Rewrite.AtomicBatch)
            {
                await tree.SetManyAtomicAsync([.. second]);
            }
            else
            {
                await tree.SetManyAsync([.. second]);
            }

            if (opening == Opening.AfterTheRewrite) await ReopenAsync();
            if (rewrite == Rewrite.BatchThenRangeDelete) await tree.DeleteRangeAsync("k-000", "k-999");
            if (rewrite == Rewrite.BatchThenSingleDeletes)
            {
                foreach (var key in keys) await tree.DeleteAsync(key);
            }

            async Task DeleteAsync(bool reopen)
            {
                if (reopen) ForwardHold.Arm($"{id}/1");
                var delete = tree.DeleteRangeAsync("k-000", "k-999");
                if (reopen)
                {
                    // Not every build forwards the delete; without that it returns at once.
                    await Task.WhenAny(ForwardHold.Reached, delete).WaitAsync(TimeSpan.FromSeconds(20));
                    Assert.That((await source.GetRawEntryAsync(copied[0]))?.IsTombstone, Is.True, "precondition: the old shard has deleted the key");
                    await ReopenAsync();
                    ForwardHold.Release();
                }

                await delete;
            }

            async Task ReopenAsync()
            {
                await leaf.ForceDeactivateAsync();
                await Task.Delay(500);
                _ = await leaf.GetRawEntryAsync(copied[0]);
            }
        });

        var split = cluster.Client.GetGrain<ITreeShardSplitGrain>($"{id}/0");
        await split.SplitAsync(0);
        for (var pass = 0; pass < 50 && !await split.IsIdleAsync(); pass++) await split.RunSplitPassAsync();

        Assert.That(copied, Is.Not.Empty, "precondition: the split had copied some of the keys");
        Assert.That((await tree.GetRoutingAsync(forceRefresh: true)).Map.Resolve(copied[0]), Is.EqualTo(1), "precondition: the key moved");
        var read = new List<string>();
        foreach (var key in keys) read.Add(await tree.GetAsync(key) is { } value ? Encoding.UTF8.GetString(value) : "absent");
        Assert.That(read, Is.All.EqualTo(last), "what was acknowledged last");
        await cluster.StopAllSilosAsync();
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) =>
                silo.Services.AddKeyedSingleton<Orleans.Storage.IGrainStorage>(name, (_, _) => new ProcessScopeMemoryGrainStorage()));
            siloBuilder.AddWalStorage(_ => SharedWal);
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<SplitHold>();
            siloBuilder.AddOutgoingGrainCallFilter<ForwardHold>();
        }
    }

    /// <summary>
    /// Runs an action once inside a split, after its copy and before the old shard stops taking
    /// writes. Static because the silos run in this process.
    /// </summary>
    private sealed class SplitHold : IOutgoingGrainCallFilter
    {
        private static Func<Task>? _action;

        public static void Arm(Func<Task> action) => Volatile.Write(ref _action, action);

        public static void Disarm() => Volatile.Write(ref _action, null);

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (context.SourceContext?.GrainInstance is TreeShardSplitGrain
                && context.MethodName == nameof(IShardRootGrain.SealMovedSlotsAndEnterRejectAsync)
                && Interlocked.Exchange(ref _action, null) is { } action)
            {
                Task run;
                using (ExecutionContext.SuppressFlow())
                {
                    run = Task.Run(action);
                }

                await run;
            }

            await context.Invoke();
        }
    }

    /// <summary>Holds what the old shard forwards to the new one while the split runs.</summary>
    private sealed class ForwardHold : IOutgoingGrainCallFilter
    {
        private static TaskCompletionSource _reached = new();
        private static TaskCompletionSource _released = new();
        private static string? _target;

        public static Task Reached => _reached.Task;

        public static void Arm(string target)
        {
            _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _released = new(TaskCreationOptions.RunContinuationsAsynchronously);
            Volatile.Write(ref _target, target);
        }

        public static void Release()
        {
            Volatile.Write(ref _target, null);
            _released.TrySetResult();
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (Volatile.Read(ref _target) is { } target
                && context.SourceContext?.GrainInstance is ShardRootGrain
                && context.InterfaceMethod.DeclaringType == typeof(IShardRootGrain)
                && context.TargetId.Key.ToString() == target)
            {
                _reached.TrySetResult();
                await _released.Task;
            }

            await context.Invoke();
        }
    }
}