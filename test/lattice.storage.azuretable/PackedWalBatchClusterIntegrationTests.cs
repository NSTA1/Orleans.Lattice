using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Storage.AzureTable.Tests.Fakes;
using Orleans.Lattice.Tests.BPlusTree;
using Orleans.Serialization;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// In a cluster whose silos all read packed batches the log packs small writes without being told
/// to (epic #7131), also through a provider that the host has built itself.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class PackedWalBatchClusterIntegrationTests
{
    private static InMemoryWalTable s_table = new();
    private static EnumerableMemoryGrainStorage s_grains = new();
    private static bool s_builtByHost;

    [Test]
    public async Task A_cluster_that_starts_from_nothing_packs_its_writes([Values(1, 2)] short silos, [Values] bool builtByHost)
    {
        s_table = new InMemoryWalTable();
        s_grains = new EnumerableMemoryGrainStorage();
        s_builtByHost = builtByHost;
        var builder = new TestClusterBuilder(silos);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        await using var cluster = builder.Build();
        var started = Stopwatch.StartNew();
        await cluster.DeployAsync();
        var deployed = started.Elapsed;
        var tree = cluster.Client.GetGrain<ILattice>("packs");
        var written = 0;
        while (!PackedKeys().Any())
        {
            Assert.That(started.Elapsed - deployed, Is.LessThan(TimeSpan.FromSeconds(30)), "the gate did not open");
            await tree.SetAsync($"key-{written++:D4}", Encoding.UTF8.GetBytes("v"));
        }

        TestContext.Out.WriteLine($"{silos} silo(s): deployed after {deployed.TotalMilliseconds:F0} ms, packed from write {written}, {(started.Elapsed - deployed).TotalMilliseconds:F0} ms later");
        for (var i = 0; i < written; i++)
        {
            Assert.That(await tree.GetAsync($"key-{i:D4}"), Is.Not.Null);
        }
    }

    private static IEnumerable<string> PackedKeys() => s_table.Snapshot()
        .Where(r => r.PartitionKey.StartsWith("_m_|packs|", StringComparison.Ordinal)
            && r.RowKey.EndsWith(AzureTableWalStorageProvider.PackedManifestRowKeySuffix, StringComparison.Ordinal))
        .Select(r => r.RowKey);

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, storageName) =>
                silo.Services.AddKeyedSingleton<IGrainStorage>(storageName, (_, _) => s_grains));
            siloBuilder.AddAzureTableWalStorage(Configure);
            if (s_builtByHost)
            {
                siloBuilder.AddWalStorage(services =>
                {
                    var options = new AzureTableWalStorageOptions();
                    Configure(options);
                    return new AzureTableWalStorageProvider(Options.Create(options), services.GetRequiredService<Serializer<WalRecord>>());
                });
            }

            siloBuilder.UseInMemoryReminderService();
        }

        private static void Configure(AzureTableWalStorageOptions options)
        {
            options.ServiceClient = s_table.BuildServiceClient();
            options.TableName = "Tpacks";
            options.Compression = LatticeCompression.None;
        }
    }
}
