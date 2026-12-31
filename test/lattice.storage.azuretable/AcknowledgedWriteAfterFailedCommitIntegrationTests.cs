using System.Text;
using Azure;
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
/// An acknowledged write is still there when its silo is lost after one log commit failed
/// and one later write reached the same log partition (issue #7016).
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class AcknowledgedWriteAfterFailedCommitIntegrationTests
{
    private static InMemoryWalTable s_table = new();
    private static EnumerableMemoryGrainStorage s_grains = new();
    private static bool s_packs;

    /// <summary>How the write is made.</summary>
    public enum Write
    {
        /// <summary>An atomic batch over two keys on different log partitions.</summary>
        AtomicBatch,

        /// <summary>One key.</summary>
        Set,

        /// <summary>A range delete.</summary>
        DeleteRange,
    }

    [Test]
    public async Task An_acknowledged_write_is_there_when_the_leaf_opens_again([Values] Write write, [Values] bool packs)
    {
        s_packs = packs;
        s_table = new InMemoryWalTable();
        s_grains = new EnumerableMemoryGrainStorage();
        var name = $"acknowledged-{Guid.NewGuid():N}";
        string victim;
        string other;
        await using (var cluster = await DeployAsync(name))
        {
            await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
                .RegisterAsync(name, new TreeRegistryEntry { ShardCount = 1, WalPartitions = 4 });
            var tree = cluster.Client.GetGrain<ILattice>(name);
            var keys = Enumerable.Range(0, 24).Select(i => $"key-{i:D3}").ToArray();
            foreach (var key in keys)
            {
                await tree.SetAsync(key, Bytes("v1"));
            }

            var partitionOf = keys.ToDictionary(k => k, PartitionHolding);
            victim = keys[0];
            other = keys.First(k => partitionOf[k] != partitionOf[victim]);
            var next = keys.Last(k => partitionOf[k] == partitionOf[victim]);
            Assert.That(next, Is.Not.EqualTo(victim), "precondition: a second key on the same log partition");
            await Task.Delay(300);
            Assert.That(
                s_table.Snapshot().Any(r => r.RowKey.EndsWith(AzureTableWalStorageProvider.PackedManifestRowKeySuffix, StringComparison.Ordinal)),
                Is.EqualTo(packs),
                "precondition: the log has the form under test");

            var failed = FailNextCommit($"|{partitionOf[victim]}");
            await AcknowledgedAsync(() => write switch
            {
                Write.AtomicBatch => tree.SetManyAtomicAsync([new(victim, Bytes("v2")), new(other, Bytes("v2"))]),
                Write.Set => tree.SetAsync(victim, Bytes("v2")),
                _ => tree.DeleteRangeAsync(victim, victim + "x"),
            });
            await failed.WaitAsync(TimeSpan.FromSeconds(20));
            await Task.Delay(300);
            await AcknowledgedAsync(() => tree.SetAsync(next, Bytes("next")));
            await cluster.KillSiloAsync(cluster.Primary!);
        }

        await using (var cluster = await DeployAsync(name))
        {
            var tree = cluster.Client.GetGrain<ILattice>(name);
            var read = $"{await ReadAsync(tree, victim)}/{await ReadAsync(tree, other)}";
            await cluster.StopAllSilosAsync();
            Assert.That(read, Is.EqualTo(write switch
            {
                Write.AtomicBatch => "v2/v2",
                Write.Set => "v2/v1",
                _ => "absent/v1",
            }));
        }
    }

    private static byte[] Bytes(string value) => Encoding.UTF8.GetBytes(value);

    private static async Task<string> ReadAsync(ILattice tree, string key) =>
        await tree.GetAsync(key) is { } value ? Encoding.UTF8.GetString(value) : "absent";

    /// <summary>A caller that repeats its write until it is acknowledged.</summary>
    private static async Task AcknowledgedAsync(Func<Task> write)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await write();
                return;
            }
            catch (LatticeSaturatedException) when (attempt < 10)
            {
                await Task.Delay(100);
            }
        }
    }

    /// <summary>The next commit on the log partition fails as a storage timeout, with nothing written.</summary>
    private static Task FailNextCommit(string partitionSuffix)
    {
        var fired = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        s_table.BeforeTransaction = actions =>
        {
            if (actions.Any(a => a.Entity.RowKey.StartsWith('M') && a.Entity.PartitionKey.EndsWith(partitionSuffix, StringComparison.Ordinal))
                && fired.TrySetResult())
            {
                throw new RequestFailedException(500, "OperationTimedOut", "OperationTimedOut", innerException: null);
            }
        };
        return fired.Task;
    }

    private static string PartitionHolding(string key)
    {
        var bytes = Bytes(key);
        return s_table.Snapshot()
            .First(r => r.Payload is { } p && p.AsSpan().IndexOf(bytes) >= 0)
            .PartitionKey.Split('|')[2];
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

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, storageName) =>
                silo.Services.AddKeyedSingleton<IGrainStorage>(storageName, (_, _) => s_grains));
            siloBuilder.AddAzureTableWalStorage(o =>
            {
                o.ServiceClient = s_table.BuildServiceClient();
                o.TableName = "Tacknowledged";
                o.Compression = LatticeCompression.None;
            });
            siloBuilder.AddStartupTask((services, _) =>
            {
                ((AzureTableWalStorageProvider)services.GetRequiredService<IWalStorageProvider>()).PackedBatchesForTesting = s_packs;
                return Task.CompletedTask;
            });
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
