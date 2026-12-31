using System.Text;
using Azure;
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Storage.AzureTable.Tests.Fakes;
using Orleans.Lattice.Tests.BPlusTree;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// An atomic batch whose prepare failed is given up, and the resync commits that prepare
/// although a lower append is missing (issue #7017). The batch stays invisible.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class AbandonedPrepareAboveGapIntegrationTests
{
    private static InMemoryWalTable s_table = new();
    private static EnumerableMemoryGrainStorage s_grains = new();

    [Test]
    public async Task A_prepare_the_resync_commits_above_a_gap_stays_invisible_when_its_batch_is_given_up()
    {
        s_table = new InMemoryWalTable();
        s_grains = new EnumerableMemoryGrainStorage();
        var name = $"prepare-{Guid.NewGuid():N}";
        var second = name + "-second";
        await using (var cluster = await DeployAsync(name))
        {
            var registry = cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
            await registry.RegisterAsync(name, new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1 });
            await registry.RegisterAsync(second, new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1 });
            var tree = cluster.Client.GetGrain<ILattice>(name);
            foreach (var key in new[] { "atomic", "plain" })
            {
                await tree.SetAsync(key, Bytes("v1"));
            }

            await cluster.Client.GetGrain<ILattice>(second).SetAsync("atomic", Bytes("v1"));
            await Task.Delay(300);

            var faults = new Faults(name + "|0");
            s_table.HoldTransaction = faults.OnTransaction;
            s_table.BeforeQuery = faults.OnQuery;
            var plain = SettledAsync(tree.SetAsync("plain", Bytes("v2")));
            await faults.LowerHeld.WaitAsync(TimeSpan.FromSeconds(20));
            var batch = SettledAsync(cluster.GrainFactory.BeginAtomicWrite("op-" + name)
                .ForTree(name).Set("atomic", Bytes("v2"))
                .ForTree(second).Set("atomic", Bytes("v2"))
                .CommitAsync());
            var outcome = await batch.WaitAsync(TimeSpan.FromSeconds(60));
            await plain.WaitAsync(TimeSpan.FromSeconds(60));

            Assert.That(outcome, Does.Contain("aborted"), "precondition: the batch is given up");
            Assert.That(faults.PrepareAt, Is.EqualTo(faults.LowerAt + 1), "precondition: the prepare lies right above the missing append");
            var rows = s_table.Snapshot().Where(r => r.PartitionKey.Contains(name + "|0", StringComparison.Ordinal)).ToArray();
            Assert.That(rows.Where(r => r.Offset == faults.LowerAt), Is.Empty, "precondition: nothing is stored at the lower append's offset");
            Assert.That(rows.Where(r => r.Offset == faults.PrepareAt).Select(r => r.RowKey[..1]), Is.SupersetOf(new[] { "M", "E" }), "precondition: the prepare is committed");
            Assert.That(await ReadAsync(cluster, name), Is.EqualTo("v1"));
            await cluster.KillSiloAsync(cluster.Primary!);
        }

        await using (var cluster = await DeployAsync(name))
        {
            var read = $"{await ReadAsync(cluster, name)}/{await ReadAsync(cluster, second)}";
            await cluster.Client.GetGrain<ILattice>(name).SetAsync("atomic", Bytes("v3"));
            read += $" {await ReadAsync(cluster, name)}";
            await cluster.StopAllSilosAsync();
            Assert.That(read, Is.EqualTo("v1/v1 v3"), "both trees keep the old value, and the key takes the next write");
        }
    }

    private static bool Holds(AzureTableWalEntity row, string key) =>
        row.Payload is { } p && p.AsSpan().IndexOf(Bytes(key)) >= 0;

    private static RequestFailedException Unavailable() => new(500, "OperationTimedOut", "OperationTimedOut", innerException: null);

    private static byte[] Bytes(string value) => Encoding.UTF8.GetBytes(value);

    private static async Task<string> ReadAsync(TestCluster cluster, string tree) =>
        await cluster.Client.GetGrain<ILattice>(tree).GetAsync("atomic") is { } value ? Encoding.UTF8.GetString(value) : "absent";

    private static async Task<string> SettledAsync(Task work)
    {
        try
        {
            await work;
            return work is Task<CrossTreeAtomicWriteOutcome> outcome ? outcome.Result.ToString() : "done";
        }
        catch (Exception ex)
        {
            return $"{ex.GetType().Name}: {ex.Message}";
        }
    }

    private static async Task<TestCluster> DeployAsync(string name)
    {
        var builder = new TestClusterBuilder(1);
        builder.Options.ServiceId = "svc-" + name;
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        var cluster = builder.Build();
        await cluster.DeployAsync();
        return cluster;
    }

    /// <summary>
    /// The rows of the append that writes "plain" are never stored, and the commit of the append
    /// above it fails until the shard resyncs.
    /// </summary>
    private sealed class Faults(string partition)
    {
        private readonly TaskCompletionSource _lowerHeld = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _lower = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly Lock _gate = new();
        private bool _resyncing;

        public Task LowerHeld => _lowerHeld.Task;

        public long LowerAt { get; private set; } = -1;

        public long PrepareAt { get; private set; } = -1;

        public Task? OnTransaction(IReadOnlyList<TableTransactionAction> actions)
        {
            lock (_gate)
            {
                foreach (var row in actions.Select(a => (AzureTableWalEntity)a.Entity).Where(r => r.PartitionKey.Contains(partition, StringComparison.Ordinal)))
                {
                    if (row.RowKey.StartsWith('E') && (row.Offset == LowerAt || (LowerAt < 0 && Holds(row, "plain"))))
                    {
                        LowerAt = row.Offset;
                        _lowerHeld.TrySetResult();
                        return _lower.Task;
                    }

                    if (row.RowKey.StartsWith('M') && LowerAt >= 0 && !_resyncing && (PrepareAt < 0 || row.Offset == PrepareAt))
                    {
                        PrepareAt = row.Offset;
                        _lower.TrySetException(Unavailable());
                        return Task.FromException(Unavailable());
                    }
                }

                return null;
            }
        }

        /// <summary>A resync begins by reading the entry partitions above the tail.</summary>
        public void OnQuery(string filter)
        {
            lock (_gate)
            {
                _resyncing |= PrepareAt >= 0 && filter.Contains("_b_|" + partition, StringComparison.Ordinal);
            }
        }
    }
    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, storageName) =>
                silo.Services.AddKeyedSingleton<IGrainStorage>(storageName, (_, _) => s_grains));

            // Two flushes of one log partition run at once.
            siloBuilder.ConfigureLattice(o => o.WalAppendCoalescingInFlightThreshold = 0);
            siloBuilder.AddAzureTableWalStorage(o =>
            {
                o.ServiceClient = s_table.BuildServiceClient();
                o.TableName = "Tprepare";
                o.Compression = LatticeCompression.None;
            });
            // Only a batch that stores its rows first can be there without its commit.
            siloBuilder.AddStartupTask((services, _) =>
            {
                ((AzureTableWalStorageProvider)services.GetRequiredService<IWalStorageProvider>()).PackedBatchesForTesting = false;
                return Task.CompletedTask;
            });
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
