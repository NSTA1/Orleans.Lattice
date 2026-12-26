using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7109: a delete lands on a leaf whose division has already sent the live row to the new leaf. The division is
/// interrupted, and compaction visits the leaf before it goes on. The delete must still reach the new leaf.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class CompactionDuringInterruptedDivisionIntegrationTests
{
    private static volatile bool s_interrupt;
    private static GrainId? s_newLeaf;
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, (TaskCompletionSource Reached, TaskCompletionSource Release)> s_held = new();

    public enum Late { Delete, WriteThatExpires }

    [Test]
    public async Task What_compaction_would_remove_is_handed_over_first([Values] Late late)
    {
        (s_interrupt, s_newLeaf) = (false, null);
        s_held.Clear();
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<Silo>();
        await using var cluster = builder.Build();
        await cluster.DeployAsync();
        await cluster.WaitForAppendFenceGateAsync();
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync("t", new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1, MaxLeafKeys = 8 });
        var tree = cluster.Client.GetGrain<ILattice>("t");
        for (var i = 0; i < 32; i++) await tree.SetAsync($"k{i:D2}0", [1]);
        var old = cluster.Client.GetGrain<IBPlusLeafGrain>((await cluster.Client.GetGrain<IShardRootGrain>("t/0").GetLeftmostLeafIdAsync())!.Value);
        var moves = (await old.GetKeysAsync())[^1];

        // The division waits for a write admitted before it, and meanwhile takes in the late one. The delete goes straight to
        // the leaf: a shard root lets no delete through beside other writes, only a second one that has replaced it would.
        var earlier = Hold("k000");
        var last = Hold(moves);
        var writes = new List<Task> { tree.SetAsync("k000", [2]) };
        await earlier.Reached.Task.WaitAsync(TimeSpan.FromSeconds(20));
        s_interrupt = true;
        for (var i = 1; i < 9; i++)
        {
            writes.Add(tree.SetAsync($"k00{i}", [1]));
            await Task.Delay(100);
        }

        writes.Add(late == Late.Delete ? old.DeleteTrackedAsync(moves) : tree.SetAsync(moves, [9], TimeSpan.FromMilliseconds(1)));
        await last.Reached.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.That(s_newLeaf, Is.Null, "precondition: the late write was taken in before the division began");
        earlier.Release.SetResult();
        for (var tries = 0; tries < 100 && s_newLeaf is null; tries++) await Task.Delay(100);
        Assert.That(s_newLeaf, Is.Not.Null, "precondition: the leaf divides");
        await Task.Delay(500);
        var newLeaf = cluster.Client.GetGrain<IBPlusLeafGrain>(s_newLeaf!.Value);
        var from = (await newLeaf.GetKeyRangeAndNextSiblingAsync()).KeyRange.LowKeyInclusive!;
        Assert.That(await newLeaf.GetAsync(moves), Is.EqualTo(new byte[] { 1 }), "precondition: the new leaf has the row as it was");
        last.Release.SetResult();
        await Task.WhenAll(writes.Select(async write => { try { await write.WaitAsync(TimeSpan.FromSeconds(20)); } catch (Exception) { } }));

        Assert.That(await old.GetAsync(moves), Is.Null, "precondition: the late write is on the old leaf");
        Assert.That(await newLeaf.GetAsync(moves), Is.EqualTo(new byte[] { 1 }), "precondition: and not on the new one");
        await old.CompactTombstonesAsync(TimeSpan.Zero);
        s_interrupt = false;
        for (var tries = 0; tries < 200 && (await old.GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive != from; tries++)
        {
            await tree.SetAsync("k000", [2]);
            await Task.Delay(100);
        }

        Assert.That((await old.GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive, Is.EqualTo(from), "precondition: the division has ended");
        var before = await tree.GetAsync(moves);
        await newLeaf.ForceDeactivateAsync();
        await old.ForceDeactivateAsync();
        var after = await tree.GetAsync(moves);
        Assert.Multiple(() =>
        {
            Assert.That(before, Is.Null, "after the division");
            Assert.That(after, Is.Null, "after the leaves opened again");
        });
    }

    private static (TaskCompletionSource Reached, TaskCompletionSource Release) Hold(string key) =>
        s_held[key] = (new(TaskCreationOptions.RunContinuationsAsynchronously), new(TaskCreationOptions.RunContinuationsAsynchronously));

    /// <summary>Holds the next log write of a key, and fails the hand-over to the new leaf after it has taken the rows.</summary>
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
            if (!s_interrupt)
                return;
            if (context.MethodName == nameof(IBPlusLeafGrain.InitializeSiblingAsync))
                s_newLeaf ??= context.TargetId;
            if (context.MethodName == nameof(IBPlusLeafGrain.MergeEntriesAsync) && context.TargetId == s_newLeaf)
                throw new IOException("the new leaf did not answer");
        }

        private static IEnumerable<WalRecord> Records(IOutgoingGrainCallContext context)
        {
            if (!context.MethodName.StartsWith("Append", StringComparison.Ordinal))
                yield break;
            for (var i = 0; i < context.Request.GetArgumentCount(); i++)
            {
                var records = context.Request.GetArgument(i) switch
                {
                    WalRecord one => [one],
                    IEnumerable<WalRecord> many => many,
                    // Several callers' records in one message.
                    System.Collections.IEnumerable parts => parts.Cast<object>().SelectMany(part => part.GetType().GetProperty("Entries")?.GetValue(part) as IEnumerable<WalRecord> ?? []),
                    _ => [],
                };
                foreach (var record in records)
                    yield return record;
            }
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