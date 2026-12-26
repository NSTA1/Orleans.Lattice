using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Regression coverage for #7093 on a cluster: a batch over two shards, one of which refuses the first attempt as wrongly
/// routed while the first attempt's call to the other is slow. The batch must not be acknowledged before the slow call has
/// ended: arriving later, it would undo a delete or a write acknowledged since.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class BatchRepeatIntegrationTests
{
    private static volatile string? s_tree;
    private static int s_first, s_second;
    private static TaskCompletionSource s_release = new();
    private static TaskCompletionSource s_arrived = new();

    [Test]
    public async Task A_refused_batch_is_acknowledged_only_after_its_first_attempt_has_ended([Values("deleted", "range deleted", "written anew")] string then, [Values] bool oneShardRefuses)
    {
        (s_tree, s_first, s_second, s_release, s_arrived) = (null, 0, 0, new(), new());
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        await using var cluster = builder.Build();
        await cluster.DeployAsync();
        var id = $"late-{Guid.NewGuid():N}";
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2 });
        var tree = cluster.Client.GetGrain<ILattice>(id);
        var map = (await tree.GetRoutingAsync()).Map;
        var keys = Enumerable.Range(0, 100).Select(static i => $"k-{i:D3}").ToArray();
        string first = keys.First(k => map.Resolve(k) == 0), second = keys.First(k => map.Resolve(k) == 1);
        await tree.SetAsync(first, "warm"u8.ToArray());
        await tree.SetAsync(second, "warm"u8.ToArray());

        if (oneShardRefuses) s_tree = id;
        var batch = tree.SetManyAsync([new(first, "batch"u8.ToArray()), new(second, "batch"u8.ToArray())]);
        if (oneShardRefuses)
        {
            await Task.WhenAny(batch, Task.Delay(TimeSpan.FromSeconds(2)));
            if (!batch.IsCompleted) s_release.SetResult();
        }

        await batch.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.That(await tree.GetAsync(second), Is.EqualTo("batch"u8.ToArray()), "the batch is acknowledged and there");
        switch (then)
        {
            case "deleted": await tree.DeleteAsync(second); break;
            case "range deleted": await tree.DeleteRangeAsync(second, second + "\0"); break;
            default: await tree.SetAsync(second, "newer"u8.ToArray()); break;
        }

        s_release.TrySetResult();
        if (oneShardRefuses) await s_arrived.Task.WaitAsync(TimeSpan.FromSeconds(20));
        var read = await tree.GetAsync(second) is { } value ? Encoding.UTF8.GetString(value) : "absent";
        TestContext.Out.WriteLine($"{then}: calls to shard 0 {s_first}, to shard 1 {s_second}, read {read}");
        Assert.That(read, Is.EqualTo(then == "written anew" ? "newer" : "absent"));
    }

    /// <summary>The network between the tree's grain and its shards: the first call to shard 0 is refused, the first to shard 1 is slow.</summary>
    private sealed class Network : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (s_tree is { } tree && context.MethodName == "SetManyAsync" && context.InterfaceMethod.DeclaringType == typeof(IShardRootGrain))
            {
                var target = context.TargetId.Key.ToString();
                if (target == $"{tree}/0" && Interlocked.Increment(ref s_first) == 1)
                {
                    await Task.Delay(200);
                    throw new StaleShardRoutingException(0, 0, 0);
                }

                if (target == $"{tree}/1" && Interlocked.Increment(ref s_second) == 1)
                {
                    await s_release.Task;
                    await context.Invoke();
                    s_arrived.TrySetResult();
                    return;
                }
            }

            await context.Invoke();
        }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.AddOutgoingGrainCallFilter<Network>();
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
