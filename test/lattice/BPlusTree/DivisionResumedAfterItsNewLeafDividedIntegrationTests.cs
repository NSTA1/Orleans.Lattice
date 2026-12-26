using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7084: a division is interrupted, its new leaf divides meanwhile, and then the division
/// is resumed. The resumed one seeds the new leaf again and sends it the rows it still holds.
/// The leaf the new one made must stay in the chain, in both directions, and get its rows.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class DivisionResumedAfterItsNewLeafDividedIntegrationTests
{
    private static volatile bool s_interrupt;
    private static volatile bool s_rowsArrive;
    private static GrainId? s_newLeaf;

    /// <summary>A new leaf is told that its old one has ended, as if it had waited in vain for too long. An earlier version did not ask.</summary>
    private static volatile bool s_saysEnded;

    [Test]
    public async Task Every_key_is_read_counted_and_scanned_in_both_directions([Values] bool rowsArrivedBefore)
    {
        (s_interrupt, s_rowsArrive, s_newLeaf, s_saysEnded) = (false, rowsArrivedBefore, null, true);
        var builder = new TestClusterBuilder(1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<Silo>();
        await using var cluster = builder.Build();
        await cluster.DeployAsync();
        await cluster.WaitForAppendFenceGateAsync();
        await cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync("t", new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1, MaxLeafKeys = 8 });
        var tree = cluster.Client.GetGrain<ILattice>("t");
        var shard = cluster.Client.GetGrain<IShardRootGrain>("t/0");
        var expected = new SortedSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < 32; i++) await WriteAsync($"k{i:D2}0");
        var old = cluster.Client.GetGrain<IBPlusLeafGrain>((await shard.GetLeftmostLeafIdAsync())!.Value);
        var end = (await old.GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive!;
        Assert.That(end, Is.Not.Null, "precondition: the leaf has a next leaf");

        s_interrupt = true;
        var inside = expected.Where(k => string.CompareOrdinal(k, end) < 0).SelectMany(k => Enumerable.Range(1, 9).Select(i => k[..^1] + i)).ToList();
        foreach (var key in inside.TakeWhile(_ => s_newLeaf is null))
        {
            // Its log record is written before the division, so the key counts even if the write reports the division's failure.
            try { await tree.SetAsync(key, [1]); }
            catch (Exception) when (s_newLeaf is not null) { }
            expected.Add(key);
        }

        Assert.That(s_newLeaf, Is.Not.Null, "precondition: the leaf divides");
        var newLeaf = cluster.Client.GetGrain<IBPlusLeafGrain>(s_newLeaf!.Value);
        var from = (await newLeaf.GetKeyRangeAndNextSiblingAsync()).KeyRange.LowKeyInclusive!;
        var direct = Enumerable.Range(0, 9).Select(i => $"{from}-{i}").ToList();
        await newLeaf.SetManyAsync(direct.ConvertAll(k => new KeyValuePair<string, byte[]>(k, [1])));
        expected.UnionWith(direct);
        var half = (await newLeaf.GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive;
        Assert.That(half, Is.LessThan(end).Using((IComparer<string>)StringComparer.Ordinal), "precondition: the new leaf has divided too");

        (s_interrupt, s_saysEnded) = (false, false);
        for (var tries = 0; tries < 100 && (await old.GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive != from; tries++)
        {
            await tree.SetAsync("k000", [2]);
            await Task.Delay(100);
        }

        await CheckAsync("after the division");
        for (GrainId? next = old.GetGrainId(); next is { } id;)
        {
            var leaf = cluster.Client.GetGrain<IBPlusLeafGrain>(id);
            next = (await leaf.GetKeyRangeAndNextSiblingAsync()).NextSibling;
            await leaf.ForceDeactivateAsync();
        }

        await CheckAsync("after the leaves opened again");

        async Task WriteAsync(string key)
        {
            await tree.SetAsync(key, [1]);
            expected.Add(key);
        }

        async Task CheckAsync(string when)
        {
            var (forward, backward, unread) = (new List<string>(), new List<string>(), new List<string>());
            await foreach (var key in tree.ScanKeysAsync()) forward.Add(key);
            await foreach (var key in tree.ScanKeysAsync(reverse: true)) backward.Add(key);
            foreach (var key in expected) if (await tree.GetAsync(key) is null) unread.Add(key);
            backward.Reverse();
            Assert.Multiple(async () =>
            {
                Assert.That(expected.Except(forward), Is.Empty, $"{when}: keys a scan misses");
                Assert.That(expected.Except(backward), Is.Empty, $"{when}: keys a backward scan misses");
                Assert.That(unread, Is.Empty, $"{when}: keys a read misses");
                Assert.That(await tree.CountAsync(), Is.EqualTo(expected.Count), $"{when}: the count");
            });
        }
    }

    /// <summary>
    /// The old leaf still holds a row of the new one's range. If the new leaf divided now and the parent led to its own
    /// new half, a delete of that key would find nothing there, and the row would come back when it arrives.
    /// </summary>
    [Test]
    public async Task New_leaf_divides_only_after_the_old_one_has_ended_and_a_key_deleted_meanwhile_stays_deleted([Values] bool range)
    {
        (s_interrupt, s_rowsArrive, s_newLeaf, s_saysEnded) = (false, false, null, false);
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
        var end = (await old.GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive!;

        s_interrupt = true;
        for (var i = 1; i < 30 && s_newLeaf is null; i++)
        {
            try { await tree.SetAsync($"k00{i:D2}", [1]); }
            catch (Exception) when (s_newLeaf is not null) { }
        }

        var newLeaf = cluster.Client.GetGrain<IBPlusLeafGrain>(s_newLeaf!.Value);
        var from = (await newLeaf.GetKeyRangeAndNextSiblingAsync()).KeyRange.LowKeyInclusive!;
        await newLeaf.SetManyAsync([.. Enumerable.Range(0, 9).Select(i => new KeyValuePair<string, byte[]>($"{from}-{i}", [1]))]);
        await newLeaf.CaptureSnapshotAsync();
        var early = (await newLeaf.GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive;
        var held = (await old.GetKeysAsync())[^1];
        Assert.That(held, Is.GreaterThan($"{from}-8").Using((IComparer<string>)StringComparer.Ordinal), "precondition: the old leaf still holds a row of the last part");

        Task DeleteAsync() => range ? tree.DeleteRangeAsync(held, end) : tree.DeleteAsync(held);
        try { await DeleteAsync().WaitAsync(TimeSpan.FromSeconds(20)); s_interrupt = false; }
        catch (Exception) { s_interrupt = false; await DeleteAsync(); }

        for (var tries = 0; tries < 200 && (await old.GetKeyRangeAndNextSiblingAsync()).KeyRange.HighKeyExclusive != from; tries++)
        {
            await tree.SetAsync("k000", [2]);
            await Task.Delay(100);
        }

        for (var tries = 0; tries < 100 && await newLeaf.CountAsync() > 8; tries++) await Task.Delay(100);
        var scanned = new List<string>();
        await foreach (var key in tree.ScanKeysAsync()) scanned.Add(key);
        Assert.Multiple(async () =>
        {
            Assert.That(await tree.GetAsync(held), Is.Null, "the deleted key");
            Assert.That(scanned, Has.No.Member(held).And.SupersetOf(Enumerable.Range(0, 9).Select(i => $"{from}-{i}")));
            Assert.That(early, Is.EqualTo(end), "the new leaf waits");
            Assert.That(await newLeaf.CountAsync(), Is.LessThanOrEqualTo(8), "and divides afterwards, although nobody writes to it");
        });
    }

    /// <summary>
    /// A chain that an earlier version left without one of its leaves is not repaired. A write for a key of that leaf
    /// which still reaches the leaf before it must fail: the two neighbours would send it to each other for ever.
    /// </summary>
    [Test]
    public async Task A_write_for_a_leaf_missing_from_the_chain_fails_and_does_not_block_the_shard([Values] bool batch, [Values(0, 1, 2)] int leavesBefore)
    {
        (s_interrupt, s_newLeaf, s_saysEnded) = (false, null, false);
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
        var first = cluster.Client.GetGrain<IBPlusLeafGrain>((await cluster.Client.GetGrain<IShardRootGrain>("t/0").GetLeftmostLeafIdAsync())!.Value);
        var before = first;
        for (var i = 0; i < leavesBefore; i++)
            before = cluster.Client.GetGrain<IBPlusLeafGrain>((await before.GetNextSiblingAsync())!.Value);
        var missing = cluster.Client.GetGrain<IBPlusLeafGrain>((await before.GetNextSiblingAsync())!.Value);
        var after = (await missing.GetNextSiblingAsync())!.Value;
        var key = (await missing.GetKeyRangeAndNextSiblingAsync()).KeyRange.LowKeyInclusive!;
        await before.SetNextSiblingAsync(after);
        await cluster.Client.GetGrain<IBPlusLeafGrain>(after).SetPrevSiblingAsync(before.GetGrainId());

        var write = batch ? first.SetManyAsync([new(key, [2])]) : first.SetAsync(key, [2]);

        Assert.That(async () => await write.WaitAsync(TimeSpan.FromSeconds(15)), Throws.InvalidOperationException);
        await tree.SetAsync("k000", [2]).WaitAsync(TimeSpan.FromSeconds(15));
        Assert.That(await tree.GetAsync(key), Is.EqualTo(new byte[] { 1 }), "the refused write");
    }

    /// <summary>Fails the hand-over of rows to the first new leaf, before or after it has taken them.</summary>
    private sealed class HandOver : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (s_interrupt && s_newLeaf is null && context.MethodName == nameof(IBPlusLeafGrain.InitializeSiblingAsync))
                s_newLeaf = context.TargetId;
            var fails = s_interrupt && context.MethodName == nameof(IBPlusLeafGrain.MergeEntriesAsync) && context.TargetId == s_newLeaf;
            if (!fails || s_rowsArrive)
                await context.Invoke();
            if (s_saysEnded && context.MethodName == nameof(IBPlusLeafGrain.GetKeyRangeAndPrevSiblingAsync))
                context.Result = new LeafPrevChainLink { DividedInto = context.SourceId };
            if (fails)
                throw new IOException("the new leaf did not answer");
        }
    }

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.AddOutgoingGrainCallFilter<HandOver>();
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
