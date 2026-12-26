using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A bulk append breaks off after it has filled some of its new leaves, and is repeated. The old
/// last leaf has read those rows from the log meanwhile, and reads them again when it opens
/// (issue #7040). A count must not count them twice, and a scan must not let them hide newer keys.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class RepeatedBulkAppendRowsAboveRangeIntegrationTests
{
    private static int s_births;
    private static int s_failAtBirth;

    [Test]
    public async Task Count_and_scan_are_right_after_the_old_last_leaf_opens_again([Values(2, 3)] int failAtBirth, [Values] bool snapshotBetween)
    {
        (s_births, s_failAtBirth) = (0, failAtBirth);
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<Silo>();
        await using var cluster = builder.Build();
        await cluster.DeployAsync();
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync("t", new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1, MaxLeafKeys = 24 });
        var tree = cluster.Client.GetGrain<ILattice>("t");
        var shard = cluster.Client.GetGrain<IShardRootGrain>("t/0");
        for (var i = 0; i < 10; i++) await tree.SetAsync($"a{i:D2}", [1]);
        var entries = Enumerable.Range(0, 100).Select(static i => new KeyValuePair<string, byte[]>($"m{i:D4}", [1])).ToList();
        Assert.That(async () => await shard.BulkAppendAsync("op", entries), Throws.InstanceOf<IOException>(), "precondition: the append breaks off");
        s_failAtBirth = 0;
        var old = cluster.Client.GetGrain<IBPlusLeafGrain>((await shard.GetLeftmostLeafIdAsync())!.Value);
        if (snapshotBetween)
        {
            await old.DriveStarvedCheckpointAsync();
            await old.CaptureSnapshotAsync();
        }

        await shard.BulkAppendAsync("op", entries);
        await old.ForceDeactivateAsync();

        // A key each new leaf gets later: the old leaf's copy ends at "m0061" and does not have it.
        var later = Enumerable.Range(1, 6).Select(static i => $"m{i * 8 + 6:D4}-later").ToList();
        foreach (var key in later) await tree.SetAsync(key, [2]);
        await old.ForceDeactivateAsync();
        var scanned = new List<string>();
        await foreach (var key in tree.ScanKeysAsync()) scanned.Add(key);
        var values = 0;
        await foreach (var _ in tree.ScanEntriesAsync()) values++;

        Assert.Multiple(async () =>
        {
            Assert.That(await tree.CountAsync(), Is.EqualTo(116));
            Assert.That(later.Except(scanned), Is.Empty, "keys hidden from the scan");
            Assert.That(scanned, Has.Count.EqualTo(116).And.Unique);
            Assert.That(values, Is.EqualTo(116));
        });
    }

    private sealed class Births : IOutgoingGrainCallFilter
    {
        public Task Invoke(IOutgoingGrainCallContext context) =>
            s_failAtBirth > 0 && context.MethodName == nameof(IBPlusLeafGrain.InitializeSiblingAsync) && Interlocked.Increment(ref s_births) == s_failAtBirth
                ? throw new IOException("the new leaf was not created")
                : context.Invoke();
    }

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.AddOutgoingGrainCallFilter<Births>();
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
