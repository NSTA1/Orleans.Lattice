using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>Bulk appends with rising keys while the shard they go to splits, or is merged back into another.</summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class BulkAppendDuringShardMoveIntegrationTests
{
    public enum Move { None, Split, Merge }

    public enum Write { BulkAppend, SetMany }

    [Test]
    public async Task Appends_beside_a_shard_move_lose_no_key([Values] Move move, [Values] Write write, [Range(1, 3)] int round)
    {
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<ByteLimit>();
        await using var cluster = builder.Build();
        await cluster.DeployAsync();
        var id = $"move-{round}";
        var shards = move == Move.Merge ? 2 : 1;
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = shards, MaxLeafKeys = 64 });
        var tree = cluster.Client.GetGrain<ILattice>(id);
        var value = new byte[1024];
        List<string> expected = [];
        var chunk = 0;
        async Task WriteAsync()
        {
            var entries = Enumerable.Range(chunk * 50, 50).Select(i => new KeyValuePair<string, byte[]>($"k{i:D5}", value)).ToList();
            if (write == Write.BulkAppend)
                await AppendAsync(tree, $"chunk-{chunk}", entries);
            else
                await tree.SetManyAsync(entries);
            chunk++;
            expected.AddRange(entries.Select(static e => e.Key));
        }

        for (var i = 0; i < 6; i++) await WriteAsync();
        var firstBeside = chunk;
        Func<Task<bool>> idle = () => Task.FromResult(true);
        var driven = Task.CompletedTask;
        if (move == Move.Split)
        {
            var split = cluster.Client.GetGrain<ITreeShardSplitGrain>($"{id}/0");
            await split.SplitAsync(0);
            idle = split.IsIdleAsync;
            driven = Task.Run(async () => { while (!await split.IsIdleAsync()) await split.RunSplitPassAsync(); });
        }
        else if (move == Move.Merge)
        {
            var fold = cluster.Client.GetGrain<ITreeShardConsolidationGrain>($"{id}/1");
            await fold.StartAsync(0);
            idle = fold.IsIdleAsync;
            driven = Task.Run(async () => { while (!await fold.IsIdleAsync()) await fold.RunConsolidationPassAsync(); });
        }

        do
        {
            await WriteAsync();
        }
        while (chunk < 100 && !driven.IsCompleted);
        var lastBeside = chunk - 1;
        await driven.WaitAsync(TimeSpan.FromSeconds(60));
        Assert.That(await idle(), Is.True);
        for (var i = 0; i < 3; i++) await WriteAsync();

        var absent = new List<string>();
        foreach (var key in expected)
        {
            if (await tree.GetAsync(key) is null)
                absent.Add(key);
        }

        var scanned = new List<string>();
        await foreach (var key in tree.ScanKeysAsync())
            scanned.Add(key);
        var count = await tree.CountAsync();
        var chunksHit = string.Join(",", absent.Select(static k => int.Parse(k.AsSpan(1)) / 50).Distinct());
        TestContext.Out.WriteLine($"RESULT {move} {write} round {round}: {expected.Count} keys, chunks {firstBeside}..{lastBeside} beside the move, single reads miss {absent.Count} (chunks {chunksHit}), the scan misses {expected.Except(scanned).Count()}, count {count}, shards now {(await tree.GetRoutingAsync(forceRefresh: true)).Map.GetPhysicalShardIndices().Count}");
        Assert.Multiple(() =>
        {
            Assert.That(absent, Is.Empty, "single reads");
            Assert.That(scanned, Is.EqualTo(expected), "the scan");
            Assert.That(count, Is.EqualTo(expected.Count), "the count");
        });
    }

    /// <summary>Repeats an append that is refused because a divided leaf is not linked yet, as its message asks.</summary>
    private static Task AppendAsync(ILattice tree, string operationId, List<KeyValuePair<string, byte[]>> entries) => TestPoll.UntilAsync(
        async () =>
        {
            try
            {
                await tree.BulkAppendChunkAsync(operationId, entries);
                return true;
            }
            catch (InvalidOperationException refused)
            {
                TestContext.Out.WriteLine($"{operationId}: {refused.Message}");
                return false;
            }
        },
        $"the append {operationId} to be accepted",
        timeout: TimeSpan.FromSeconds(30),
        cadence: TimeSpan.FromMilliseconds(200));

    private sealed class ByteLimit : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(static o => o.MaxLeafBytes = 8 * 1024);
            siloBuilder.UseInMemoryReminderService();
        }
    }
}