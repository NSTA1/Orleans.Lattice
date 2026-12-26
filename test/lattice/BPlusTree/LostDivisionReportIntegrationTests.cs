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
            lastFailure = await DivideAsync(cluster, id, pattern) ?? lastFailure;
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

    /// <summary>What has happened to the lost report when the append arrives.</summary>
    public enum Report
    {
        /// <summary>Nobody knows: the old half still owes it.</summary>
        Owed,

        /// <summary>A snapshot of the old half reported it, and the shard root only recorded the link.</summary>
        Recorded,

        /// <summary>A single write made up for it.</summary>
        CarriedOut,
    }

    /// <summary>Issue #7076: an append behind the old half drops the new one from the leaf chain.</summary>
    [Test]
    public async Task A_bulk_append_after_a_lost_division_report_loses_no_key([Values] Report report)
    {
        await using var cluster = await DeployAsync();
        var (met, wrong) = (0, new List<string>());
        for (var pattern = 1; pattern < 1 << Appends; pattern++)
        {
            var id = $"append-{pattern}";
            await DivideAsync(cluster, id, pattern);
            var tree = cluster.Client.GetGrain<ILattice>(id);
            var shard = cluster.Client.GetGrain<IShardRootGrain>($"{id}/0");
            var lost = await CountUnlinkedAsync(id) > 0;
            if (report == Report.CarriedOut)
            {
                await tree.SetAsync("k00", "x"u8.ToArray());
            }
            else if (report == Report.Recorded && lost)
            {
                var old = cluster.Client.GetGrain<IBPlusLeafGrain>((await shard.GetLeftmostLeafIdAsync())!.Value);
                await old.DriveStarvedCheckpointAsync();
                await old.CaptureSnapshotAsync();
            }

            var root = new GrainState<ShardRootState>();
            await s_storage.ReadStateAsync(TopologySeedPersist.ShardRootStateName, shard.GetGrainId(), root);
            met += lost && report switch
            {
                Report.Owed => await CountUnlinkedAsync(id) > 0,
                Report.Recorded => root.State!.PendingChildLinks.Count > 0,
                _ => true,
            } ? 1 : 0;

            var appended = Enumerable.Range(0, 24).Select(i => $"z{i:D2}").ToList();
            await shard.BulkAppendAsync("append", appended.ConvertAll(k => new KeyValuePair<string, byte[]>(k, "x"u8.ToArray())));

            var scanned = new List<string>();
            await foreach (var key in tree.ScanKeysAsync())
            {
                scanned.Add(key);
            }

            string[] expected = ["k0", "k00", "k01", .. Enumerable.Range(1, 7).Select(i => $"k{i}"), .. appended];
            var absent = new List<string>();
            foreach (var key in expected)
            {
                if (await tree.GetAsync(key) is null)
                {
                    absent.Add(key);
                }
            }

            if (absent.Count > 0 || !scanned.SequenceEqual(expected) || await tree.CountAsync() != expected.Length)
            {
                wrong.Add($"pattern {pattern}: single reads miss [{string.Join(",", absent)}], the scan misses [{string.Join(",", expected.Except(scanned))}]");
            }
        }

        Assert.That(met, Is.GreaterThan(0), $"precondition: some appends found the report {report}");
        Assert.That(wrong, Is.Empty);
        await cluster.StopAllSilosAsync();
    }

    /// <summary>
    /// Fills a leaf and divides it with a batch write whose appends fail by <paramref name="pattern"/>
    /// until it succeeds. Returns when it last failed.
    /// </summary>
    private static async Task<DateTime?> DivideAsync(TestCluster cluster, string id, int pattern)
    {
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1, MaxLeafKeys = 8 });
        var tree = cluster.Client.GetGrain<ILattice>(id);
        for (var i = 0; i < 8; i++)
        {
            await tree.SetAsync($"k{i}", "x"u8.ToArray());
        }

        DateTime? lastFailure = null;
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
        return lastFailure;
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
        await cluster.WaitForAppendFenceGateAsync();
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
