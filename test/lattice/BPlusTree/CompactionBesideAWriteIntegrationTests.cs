using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7112: compaction picks a row, waits for the log, and removes it. A leaf takes writes in meanwhile, and a
/// confirmed one must not go with the row it replaced.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class CompactionBesideAWriteIntegrationTests
{
    private static volatile bool s_holdReplies;
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, (TaskCompletionSource Reached, TaskCompletionSource Release)> s_held = new();

    [Test]
    public async Task Key_written_again_while_compaction_removes_its_delete_keeps_the_new_value(
        [Values] bool removalIsLoggedFirst)
    {
        s_held.Clear();
        s_holdReplies = removalIsLoggedFirst;
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<Silo>();
        await using var cluster = builder.Build();
        await cluster.DeployAsync();
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync("t", new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1 });
        var tree = cluster.Client.GetGrain<ILattice>("t");
        await tree.SetAsync("k", [1]);
        await tree.DeleteAsync("k");
        var leaf = cluster.Client.GetGrain<IBPlusLeafGrain>((await cluster.Client.GetGrain<IShardRootGrain>("t/0").GetLeftmostLeafIdAsync())!.Value);

        s_held["k"] = (new(TaskCreationOptions.RunContinuationsAsynchronously), new(TaskCreationOptions.RunContinuationsAsynchronously));
        var removal = s_held["k"];
        var compaction = leaf.CompactTombstonesAsync(TimeSpan.Zero);
        await removal.Reached.Task.WaitAsync(TimeSpan.FromSeconds(20));
        await tree.SetAsync("k", [7]).WaitAsync(TimeSpan.FromSeconds(20));
        removal.Release.SetResult();
        await compaction;

        var before = await tree.GetAsync("k");

        // The leaf's timer moves its place in the log past the write without reading it again, and stores a snapshot up
        // to there. From then on nothing would bring a lost row back.
        await tree.SetAsync("other", [3]);
        var end = await cluster.Client.GetGrain<ILeafReplayCoordinatorGrain>("t/0").GetHeadOffsetAsync(CancellationToken.None);
        var store = cluster.Client.GetGrain<ILeafSnapshotStorageGrain>(leaf.GetPrimaryKey());
        LeafSnapshotBlob? stored = null;
        for (var tries = 0; tries < 300 && !(stored?.SnapshotOffsetsByPartition is [var upTo, ..] && upTo >= end - 1); tries++)
        {
            await Task.Delay(100);
            stored = await store.LoadAsync(CancellationToken.None);
        }

        Assert.That(stored?.SnapshotOffsetsByPartition, Is.EqualTo(new[] { end - 1 }), "precondition: the timer has stored a snapshot up to the end of the log");
        await leaf.ForceDeactivateAsync();
        var after = await tree.GetAsync("k");
        Assert.Multiple(() =>
        {
            Assert.That(before, Is.EqualTo(new byte[] { 7 }), "after the compaction");
            Assert.That(after, Is.EqualTo(new byte[] { 7 }), "after the leaf opened again");
        });
    }

    /// <summary>Holds the next log write of a key, or the reply to it.</summary>
    private sealed class Calls : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            var held = Records(context)
                .Select(record => s_held.TryRemove(record.Key ?? "", out var hold) ? hold : default)
                .FirstOrDefault(hold => hold.Reached is not null);
            if (held.Reached is null || s_holdReplies)
                await context.Invoke();
            if (held.Reached is null)
                return;
            held.Reached.TrySetResult();
            await held.Release.Task;
            if (!s_holdReplies)
                await context.Invoke();
        }

        private static List<WalRecord> Records(IOutgoingGrainCallContext context)
        {
            var records = new List<WalRecord>();
            if (!context.MethodName.StartsWith("Append", StringComparison.Ordinal))
                return records;
            for (var i = 0; i < context.Request.GetArgumentCount(); i++)
            {
                switch (context.Request.GetArgument(i))
                {
                    case WalRecord one:
                        records.Add(one);
                        break;
                    case IEnumerable<WalRecord> many:
                        records.AddRange(many);
                        break;
                    case System.Collections.IEnumerable parts:
                        // Several callers' records in one message.
                        foreach (var part in parts)
                            records.AddRange(part.GetType().GetProperty("Entries")?.GetValue(part) as IEnumerable<WalRecord> ?? []);
                        break;
                }
            }

            return records;
        }
    }

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.AddOutgoingGrainCallFilter<Calls>();
            siloBuilder.AddWalCursorRegistry();
            siloBuilder.ConfigureLattice("t", options =>
            {
                options.LeafSnapshotMaxCoverageLagSeconds = 1;
                options.LeafSnapshotReClassifyEveryNCheckpoints = 0;
                options.MaterialiserCheckpointInterval = TimeSpan.FromHours(1);
                options.MaterialiserCheckpointEntries = 1_000_000;
            });
            siloBuilder.UseInMemoryReminderService();
        }
    }
}