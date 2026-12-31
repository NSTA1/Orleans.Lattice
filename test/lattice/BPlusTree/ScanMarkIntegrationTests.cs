using System.Collections.Concurrent;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A scan or count tells the shards that it asks again when a committed value is still on its way. It marks the first pages of all shards at once. The mark may reach
/// these pages and what they ask of their leaves, and no other call: a caller that does not ask again would hand a refusal to its user.
/// </summary>
[TestFixture, Category("Integration"), NonParallelizable]
public sealed class ScanMarkIntegrationTests
{
    private static readonly ConcurrentQueue<(string Grain, string Method, bool IsMarked)> s_calls = new();

    [Test]
    public async Task Only_the_pages_of_a_scan_or_count_carry_its_mark()
    {
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<Configurator>();
        await using var cluster = builder.Build();
        await cluster.DeployAsync();
        var id = $"marks-{Guid.NewGuid():N}";
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(id, new TreeRegistryEntry { ShardCount = 4 });
        var tree = cluster.Client.GetGrain<ILattice>(id);
        for (var i = 0; i < 40; i++)
            await tree.SetAsync($"k{i:D2}", [1]);
        s_calls.Clear();

        var read = 0;
        // raw-enumeration-ok: the marks of the scan itself are counted
        await foreach (var _ in tree.KeysAsync())
        {
            // The scan is open, and has its first pages.
            if (read++ == 5)
                await tree.SetAsync("k05", [2]);
        }

        // raw-enumeration-ok: the marks of the scan itself are counted
        await foreach (var _ in tree.EntriesAsync())
            read++;
        read += await tree.CountAsync();
        await tree.SetAsync("k06", [2]);
        await tree.DeleteAsync("k07");

        Assert.That(read, Is.EqualTo(120));
        var (marked, others) = (s_calls.Where(static call => call.IsMarked).ToArray(), s_calls.Where(static call => !call.IsMarked).ToArray());
        string[] pages = [nameof(IShardRootGrain.GetSortedKeysBatchAsync), nameof(IShardRootGrain.GetSortedEntriesBatchAsync), nameof(IShardRootGrain.CountBoundedAsync)];
        Assert.Multiple(() =>
        {
            foreach (var page in pages)
                Assert.That(marked.Count(call => call.Method == page), Is.GreaterThanOrEqualTo(4), $"{page} is marked on every shard");
            Assert.That(others.Select(static call => call.Method).Intersect(pages), Is.Empty, "no page goes without");
            Assert.That(marked.Select(static call => call.Grain).Distinct(), Is.SubsetOf(new[] { nameof(IShardRootGrain), nameof(IBPlusLeafGrain) }), "nobody else is asked under it");
            Assert.That(marked.Select(static call => call.Method).Where(static method => method.StartsWith("Set", StringComparison.Ordinal) || method.StartsWith("Delete", StringComparison.Ordinal)), Is.Empty, "no write");
            Assert.That(others.Count(static call => call.Grain == nameof(IShardRootGrain) && call.Method.StartsWith("Set", StringComparison.Ordinal)), Is.GreaterThanOrEqualTo(2), "precondition: the writes were seen");
        });
    }

    private sealed class Filter : IIncomingGrainCallFilter
    {
        public Task Invoke(IIncomingGrainCallContext context)
        {
            s_calls.Enqueue((context.InterfaceMethod.DeclaringType!.Name, context.InterfaceMethod.Name, LatticeMissingValueContext.IsActive));
            return context.Invoke();
        }
    }

    private sealed class Configurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddMemoryGrainStorageAsDefault();
            siloBuilder.AddLattice((builder, name) => builder.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddIncomingGrainCallFilter<Filter>();
        }
    }
}
