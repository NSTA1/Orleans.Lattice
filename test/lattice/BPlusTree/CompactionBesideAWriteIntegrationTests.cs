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
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, (TaskCompletionSource Reached, TaskCompletionSource Release)> s_held = new();

    [Test]
    public async Task Key_written_again_while_compaction_removes_its_delete_keeps_the_new_value()
    {
        s_held.Clear();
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
        await leaf.CaptureSnapshotAsync();
        await leaf.ForceDeactivateAsync();
        var after = await tree.GetAsync("k");
        Assert.Multiple(() =>
        {
            Assert.That(before, Is.EqualTo(new byte[] { 7 }), "after the compaction");
            Assert.That(after, Is.EqualTo(new byte[] { 7 }), "after the leaf opened again");
        });
    }

    /// <summary>Holds the next log write of a key.</summary>
    private sealed class Calls : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            foreach (var record in Records(context))
            {
                if (s_held.TryRemove(record.Key ?? "", out var held))
                {
                    held.Reached.TrySetResult();
                    await held.Release.Task;
                }
            }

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
            siloBuilder.UseInMemoryReminderService();
        }
    }
}