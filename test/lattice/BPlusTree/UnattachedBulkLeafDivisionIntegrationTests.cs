using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7095: a bulk append breaks off after it has filled its first new leaf, which is over its byte limit. If that
/// leaf divided before it is attached, the parent would lead to its new half although the leaf chain does not.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class UnattachedBulkLeafDivisionIntegrationTests
{
    private static int s_births;
    private static int s_failAtBirth;
    private static GrainId? s_first;

    [Test]
    public async Task Writes_beside_a_broken_off_append_are_found_by_reads_and_scans([Values] bool repeated)
    {
        (s_births, s_failAtBirth, s_first) = (0, 2, null);
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<Silo>();
        await using var cluster = builder.Build();
        await cluster.DeployAsync();
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync("t", new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1, MaxLeafKeys = 24 });
        var tree = cluster.Client.GetGrain<ILattice>("t");
        var shard = cluster.Client.GetGrain<IShardRootGrain>("t/0");
        var before = Enumerable.Range(0, 24).Select(static i => $"a{i:D2}").ToList();
        foreach (var key in before) await tree.SetAsync(key, [1]);
        var entries = Enumerable.Range(0, 60).Select(static i => new KeyValuePair<string, byte[]>($"m{i:D4}", new byte[1024])).ToList();
        Assert.That(async () => await shard.BulkAppendAsync("op", entries), Throws.InstanceOf<IOException>(), "precondition: the append breaks off");
        s_failAtBirth = 0;

        var unattached = cluster.Client.GetGrain<IBPlusLeafGrain>(s_first!.Value);
        await unattached.DriveStarvedCheckpointAsync();
        await unattached.CaptureSnapshotAsync();
        var later = Enumerable.Range(0, 24).Select(static i => $"m{i:D4}-later").ToList();
        foreach (var key in later) await tree.SetAsync(key, [2]);
        if (repeated) await shard.BulkAppendAsync("op", entries);

        foreach (var restarted in new[] { false, true })
        {
            if (restarted)
            {
                for (var leaf = await shard.GetLeftmostLeafIdAsync(); leaf is { } id;)
                {
                    var grain = cluster.Client.GetGrain<IBPlusLeafGrain>(id);
                    leaf = await grain.GetNextSiblingAsync();
                    await grain.ForceDeactivateAsync();
                }
            }

            // A leaf ends some time after it is told to. Until then a scan can meet the old activation of one leaf beside the new
            // one of another. Only the new one has read the rows of the broken off append from the log, so a scan and a count can
            // differ by those. A confirmed key is there each time.
            List<string> scanned = [];
            await TestPoll.UntilAsync(
                async () =>
                {
                    scanned = [];
                    await foreach (var key in tree.ScanKeysAsync()) scanned.Add(key);
                    var absent = new List<string>();
                    foreach (var key in later)
                    {
                        if (await tree.GetAsync(key) is null) absent.Add(key);
                    }

                    Assert.Multiple(() =>
                    {
                        Assert.That(later.Except(scanned), Is.Empty, $"the scan, leaves restarted: {restarted}");
                        Assert.That(absent, Is.Empty, $"single reads, leaves restarted: {restarted}");
                        Assert.That(before.Except(scanned), Is.Empty);
                        Assert.That(scanned, Is.Unique);
                    });
                    return await tree.CountAsync() == scanned.Count;
                },
                "a scan and a count to agree",
                TimeSpan.FromSeconds(30));
            if (repeated) Assert.That(scanned, Has.Count.EqualTo(before.Count + entries.Count + later.Count));
        }
    }

    private sealed class Births : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (s_failAtBirth > 0 && context.MethodName == nameof(IBPlusLeafGrain.InitializeSiblingAsync))
            {
                if (Interlocked.Increment(ref s_births) == s_failAtBirth)
                    throw new IOException("the new leaf was not created");
                s_first ??= context.TargetId;
            }

            await context.Invoke();
        }
    }

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(static o => o.MaxLeafBytes = 8 * 1024);
            siloBuilder.AddOutgoingGrainCallFilter<Births>();
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
