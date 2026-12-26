using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issues #7042 and #7075. A leaf that divides tells its new half from where to read the log, and takes the same
/// position itself. A record below it that the leaf does not hold is then skipped by both. Two such records are left: one that
/// another author logged in a part of the log this leaf has never read, and one of the leaf's own whose answer was lost.
/// </summary>
[TestFixture, Category("Integration"), NonParallelizable]
public sealed class LeafDivisionUnreadRecordsIntegrationTests
{
    private const int MaxLeafKeys = 8;
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<Silo>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
        await _cluster.WaitForAppendFenceGateAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        LostAnswer.Key = null;
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    /// <summary>Which half the key goes to.</summary>
    public enum Half
    {
        Old,
        New,
    }

    [Test]
    public async Task Record_of_another_author_in_a_part_the_leaf_never_read_is_on_one_of_the_halves(
        [Values(1, 4)] int partitions, [Values] Half half)
    {
        var (id, tree, shard) = await NewTreeAsync(partitions);
        Assert.That(await tree.GetAsync("k000"), Is.Null, "the leaf opens while the log is empty");
        var foreign = half == Half.New ? "z" : "a";
        await AppendAsAnotherAuthorAsync(id, foreign);

        var written = await WriteUntilDividedAsync(tree, shard, leaves: 2);

        await AssertHoldsAsync(tree, shard, [.. written, foreign]);
    }

    /// <summary>The new half was told "nothing" for a part of the log that was empty at its birth, and divides again.</summary>
    [Test]
    public async Task Record_of_another_author_in_a_part_that_was_empty_at_the_birth_is_on_one_of_the_halves([Values] Half half)
    {
        const int Partitions = 4;
        var (id, tree, shard) = await NewTreeAsync(Partitions);
        var empty = WalPartitionHash.Compute(half == Half.New ? "z" : "m", Partitions);
        var usable = Enumerable.Range(0, 1000).Select(static i => $"k{i:D3}").Where(k => WalPartitionHash.Compute(k, Partitions) != empty).ToArray();
        var written = await WriteUntilDividedAsync(tree, shard, leaves: 2, usable);
        var foreign = half == Half.New ? "z" : written.Max(StringComparer.Ordinal) + "m";
        if (half == Half.Old)
            foreign = Enumerable.Range(0, 1000).Select(i => $"{foreign}{i:D3}").First(k => WalPartitionHash.Compute(k, Partitions) == empty);
        await AppendAsAnotherAuthorAsync(id, foreign);

        var all = await WriteUntilDividedAsync(tree, shard, leaves: 4, usable[written.Count..]);

        await AssertHoldsAsync(tree, shard, [.. written, .. all, foreign]);
    }

    /// <summary>The caller of a write got an error, but the record is in the log. The value must appear in the tree.</summary>
    [Test]
    public async Task Write_whose_answer_was_lost_is_on_one_of_the_halves_after_a_division(
        [Values(1, 4)] int partitions, [Values] Half half, [Values] bool batch, [Values] bool hasReadTheLog)
    {
        var (_, tree, shard) = await NewTreeAsync(partitions);
        var lost = half == Half.New ? "z" : "a";
        string[] written = [];
        if (hasReadTheLog)
        {
            written = ["b", "c", "d", "e"];
            foreach (var key in written)
                await tree.SetAsync(key, Value(key));
            await DeactivateEveryLeafAsync(shard);
        }

        LostAnswer.Key = lost;
        await Assert.ThatAsync(
            () => batch ? tree.SetManyAsync([new("bb", Value("bb")), new(lost, Value(lost))]) : tree.SetAsync(lost, Value(lost)),
            Throws.Exception);
        LostAnswer.Key = null;

        var all = await WriteUntilDividedAsync(tree, shard, leaves: 2);

        await AssertHoldsAsync(tree, shard, batch ? [.. written, .. all, "bb", lost] : [.. written, .. all, lost]);
    }

    private async Task<(string Id, ILattice Tree, IShardRootGrain Shard)> NewTreeAsync(int partitions)
    {
        var id = $"unread-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = MaxLeafKeys, WalPartitions = partitions });
        return (id, _cluster.GrainFactory.GetGrain<ILattice>(id), _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0"));
    }

    private async Task AppendAsAnotherAuthorAsync(string id, string key) =>
        await ((InProcessSiloHandle)_cluster.Primary!).SiloHost.Services.GetRequiredService<ICommitLogWriter>().AppendAsync(new WalRecord
        {
            TreeId = id,
            ShardIndex = 0,
            Op = MutationKind.Set,
            Key = key,
            Value = Value(key),
            Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
        });

    /// <summary>
    /// Writes keys in order until the shard has <paramref name="leaves"/> leaves, and returns them. A leaf that has to
    /// read its log first may still be reading when all are written; it then divides without another write.
    /// </summary>
    private async Task<List<string>> WriteUntilDividedAsync(ILattice tree, IShardRootGrain shard, int leaves, string[]? keys = null)
    {
        keys ??= [.. Enumerable.Range(0, 200).Select(static i => $"k{i:D3}")];
        var written = new List<string>();
        foreach (var key in keys.Take(leaves * MaxLeafKeys * 2))
        {
            await tree.SetAsync(key, Value(key));
            written.Add(key);
            if ((await ChainAsync(shard)).Count >= leaves)
                return written;
        }

        await TestPoll.UntilAsync(async () => (await ChainAsync(shard)).Count >= leaves,
            $"{leaves} leaves after {written.Count} writes", TimeSpan.FromMinutes(1));
        return written;
    }

    private async Task AssertHoldsAsync(ILattice tree, IShardRootGrain shard, IReadOnlyCollection<string> keys)
    {
        for (var opening = 0; opening < 2; opening++)
        {
            await DeactivateEveryLeafAsync(shard);
            var missing = new List<string>();
            foreach (var key in keys)
            {
                if (await tree.GetAsync(key) is not { } value || !value.AsSpan().SequenceEqual(Value(key)))
                    missing.Add(key);
            }

            Assert.That(missing, Is.Empty, $"opening {opening}");
        }
    }

    private async Task<List<GrainId>> ChainAsync(IShardRootGrain shard)
    {
        var chain = new List<GrainId>();
        for (var leaf = await shard.GetLeftmostLeafIdAsync(); leaf is { } id && chain.Count < 100; leaf = await _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(id).GetNextSiblingAsync())
            chain.Add(id);
        return chain;
    }

    private async Task DeactivateEveryLeafAsync(IShardRootGrain shard) =>
        await _cluster.GrainFactory.CloseLeavesAsync(await ChainAsync(shard));

    private static byte[] Value(string key) => Encoding.UTF8.GetBytes($"v-{key}");

    private sealed class Silo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<LostAnswer>();
        }
    }

    /// <summary>Appends of <see cref="Key"/> reach the log, and the caller hears that the storage failed.</summary>
    private sealed class LostAnswer : IOutgoingGrainCallFilter
    {
        internal static volatile string? Key;

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            var loses = Key is { } key && context.MethodName.StartsWith("Append", StringComparison.Ordinal) && Writes(context, key);
            await context.Invoke();
            if (loses)
                throw new IOException("the answer was lost");
        }

        private static bool Writes(IOutgoingGrainCallContext context, string key) => context.Request.GetArgument(0) switch
        {
            WalRecord record => record.Key == key,
            IEnumerable<WalRecord> batch => batch.Any(r => r.Key == key),
            WalMergedAppendPart[] parts => parts.Any(p => p.Entries.Any(r => r.Key == key)),
            _ => false,
        };
    }
}
