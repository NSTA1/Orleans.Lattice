using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A batch write divides its leaf, and its own log append then fails, so the report that the
/// parent needs to list the new leaf is lost (issue #7072). A failed append also makes the
/// storage shed background load, which defers the timer drive that ends in the snapshot capture
/// that makes the link. The parent must list the new leaf soon all the same.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class LostDivisionReportIntegrationTests
{
    private const int Appends = 5;

    private static EnumerableMemoryGrainStorage s_storage = new();
    private static InMemoryWalStorageProvider s_wal = new();
    private static string? s_tree;
    private static int s_pattern;
    private static int s_next;

    [SetUp]
    public void SetUp() => (s_storage, s_wal, s_tree) = (new(), new(), null);

    [Test]
    public async Task A_leaf_whose_division_report_was_lost_is_linked_while_the_storage_sheds_load()
    {
        await using var cluster = await DeployAsync();
        var (unlinkedAfterItsWrite, lastFailure) = (0, DateTime.UtcNow);

        // Every way for the first appends of the write and its retries to fail.
        for (var pattern = 1; pattern < 1 << Appends; pattern++)
        {
            var id = $"lost-report-{pattern}";
            await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
                .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1, MaxLeafKeys = 8 });
            var tree = cluster.Client.GetGrain<ILattice>(id);
            for (var i = 0; i < 8; i++)
            {
                await tree.SetAsync($"k{i}", "x"u8.ToArray());
            }

            (s_pattern, s_next, s_tree) = (pattern, 0, id);
            for (var (tries, done) = (0, false); !done;)
            {
                try
                {
                    await tree.SetManyAsync([new("k00", "x"u8.ToArray()), new("k01", "x"u8.ToArray())]);
                    done = true;
                }
                catch (Exception) when (++tries < 40)
                {
                    lastFailure = DateTime.UtcNow;
                }
            }

            s_tree = null;
            if (await CountUnlinkedAsync(id) > 0)
            {
                unlinkedAfterItsWrite++;
            }
        }

        Assert.That(unlinkedAfterItsWrite, Is.GreaterThan(0), "precondition: some reports were lost");
        var deadline = lastFailure + (LatticeOptions.DefaultEstateLoadSheddingRecoveryWindow / 2);
        int unlinked;
        while ((unlinked = await CountUnlinkedAsync()) > 0 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(250);
        }

        Assert.That(unlinked, Is.Zero, "divided leaves whose new half the parent does not list");
        await cluster.StopAllSilosAsync();
    }

    /// <summary>The leaves, of <paramref name="tree"/> or of all, whose stored row still owes the parent a link.</summary>
    private static async Task<int> CountUnlinkedAsync(string? tree = null)
    {
        var unlinked = 0;
        foreach (var id in s_storage.GrainIds(TopologySeedPersist.LeafStateName))
        {
            var row = new GrainState<LeafNodeState>();
            await s_storage.ReadStateAsync(TopologySeedPersist.LeafStateName, id, row);
            if (row.State?.UnlinkedSplitSiblingId is not null && (tree is null || row.State.TreeId == tree))
            {
                unlinked++;
            }
        }

        return unlinked;
    }

    private static async Task<TestCluster> DeployAsync()
    {
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        var cluster = builder.Build();
        await cluster.DeployAsync();
        return cluster;
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, (_, _) => s_storage));
            siloBuilder.AddWalStorage(_ => DispatchProxy.Create<IWalStorageProvider, FailingLog>());
            siloBuilder.UseInMemoryReminderService();
        }
    }

    /// <summary>The shared log. Bit n of the pattern fails the armed tree's append n.</summary>
    internal class FailingLog : DispatchProxy
    {
        protected override object? Invoke(MethodInfo? method, object?[]? args)
        {
            if (!method!.Name.StartsWith("Append", StringComparison.Ordinal) || (string)args![0]! != s_tree)
            {
                return method.Invoke(s_wal, args);
            }

            var n = Interlocked.Increment(ref s_next) - 1;
            return n < Appends && (s_pattern & (1 << n)) != 0
                ? Task.FromException(new TimeoutException("append failed"))
                : method.Invoke(s_wal, args);
        }
    }
}
