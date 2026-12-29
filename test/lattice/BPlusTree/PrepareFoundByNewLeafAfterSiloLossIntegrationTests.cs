using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.BPlusTree.PublicApiContract;
using Orleans.Runtime;
using Orleans.Runtime.Placement;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7114. A leaf divides while an atomic batch has one of its keys prepared, and the key goes to the new
/// leaf. The silo of the new leaf is lost before the batch ends, so the leaf opens from the log, finds the
/// prepare there and holds it. The shard root lives on, so it sends the abort only to the leaf that took the
/// prepare. The key must still be readable, and no conditional write may take it for absent.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class PrepareFoundByNewLeafAfterSiloLossIntegrationTests
{
    private const string Key = "z9";

    private static readonly TimeSpan Retention = TimeSpan.FromSeconds(1);

    private static readonly InMemoryWalStorageProvider SharedWal = new();

    [OneTimeSetUp]
    public void OneTimeSetUp() => ProcessScopeMemoryGrainStorage.Reset();

    [OneTimeTearDown]
    public void OneTimeTearDown() => ProcessScopeMemoryGrainStorage.Reset();

    [Test]
    public async Task Key_keeps_its_value_when_its_batch_aborts_after_the_new_leaf_found_the_prepare([Values] bool retentionOver)
    {
        var builder = new TestClusterBuilder(initialSilosCount: 2);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        var cluster = builder.Build();
        await cluster.DeployAsync();
        try
        {
            using var origin = LatticeAccessGateContext.EnterSystemOrigin();
            var (tree, shard, leaf, batch, decisions) = await DivideOverPrepareAsync(cluster);
            var slots = (await tree.GetRoutingAsync(forceRefresh: true)).Map.Slots.Length;

            await cluster.KillSiloAsync(cluster.SecondarySilos[0]);
            await cluster.WaitForLivenessToStabilizeAsync(didKill: true);
            await TestPoll.UntilAsync(
                async () => (await leaf.GetPendingMutationsForSlotsAsync([.. Enumerable.Range(0, slots)], slots)).Any(row => row.Key == Key),
                "PRECONDITION: the new leaf to open again and find the prepare in the log", timeout: TimeSpan.FromSeconds(30));

            await decisions.MarkAbortedAsync(batch);
            await shard.AppendTxTerminalAsync(batch, committed: false);
            if (retentionOver)
            {
                await decisions.ForgetAsync(batch);
                await TestPoll.UntilAsync(
                    async () => await decisions.GetStatusAsync(batch) == TxStatus.Indeterminate,
                    "PRECONDITION: the registry to report the decision no longer", timeout: Retention + TimeSpan.FromSeconds(20));
            }

            var found = await AskEveryWayAsync(tree, shard);
            TestContext.Out.WriteLine(string.Join("; ", found.Select(call => $"{call.Key}: {call.Value}")));
            Assert.That(found.Where(call => call.Value != "old").Select(call => $"{call.Key}: {call.Value}"), Is.Empty);
        }
        finally
        {
            await cluster.StopAllSilosAsync();
            await cluster.DisposeAsync();
        }
    }

    /// <summary>Every read, then the conditional writes, and what is stored after them.</summary>
    private static async Task<Dictionary<string, string>> AskEveryWayAsync(ILattice tree, IShardRootGrain shard)
    {
        var keys = new List<string>();
        await foreach (var scanned in tree.ScanKeysAsync())
            keys.Add(scanned);
        var entries = new Dictionary<string, byte[]>();
        await foreach (var scanned in tree.ScanEntriesAsync())
            entries[scanned.Key] = scanned.Value;

        var other = "other"u8.ToArray();
        return new Dictionary<string, string>
        {
            ["one key"] = Text(await tree.GetAsync(Key)),
            ["many keys"] = Text((await tree.GetManyAsync([Key])).GetValueOrDefault(Key)),
            ["rows"] = Text((await shard.GetVisibleRawEntriesAsync([Key]))[0]?.Value),
            ["with version"] = Text((await tree.GetWithVersionAsync(Key)).Value),
            ["exists"] = await tree.ExistsAsync(Key) ? "old" : "absent",
            ["count"] = await tree.CountAsync(Key, Key + "\0") == 1 ? "old" : "absent",
            ["key scan"] = keys.Contains(Key) ? "old" : "absent",
            ["entry scan"] = Text(entries.GetValueOrDefault(Key)),
            ["set if absent"] = await tree.SetIfVersionAsync(Key, other, HybridLogicalClock.Zero) ? "written" : "old",
            ["get or set"] = Text(await tree.GetOrSetAsync(Key, other)),
            ["stored in the end"] = Text(await tree.GetAsync(Key)),
        };
    }

    /// <summary>
    /// Lets the key's leaf divide over the prepare, with the shard root on the silo that stays and the new leaf on
    /// the other. Orleans would create a leaf beside the one that calls it, so the test names the silo.
    /// </summary>
    private static async Task<(ILattice, IShardRootGrain, IBPlusLeafGrain, Guid, ITxRegistryGrain)> DivideOverPrepareAsync(TestCluster cluster)
    {
        var factory = cluster.Client;
        var stays = cluster.Primary!.SiloAddress;
        var lost = cluster.SecondarySilos[0].SiloAddress;
        RequestContext.Set(IPlacementDirector.PlacementHintKey, stays);

        var treeId = $"found-prepare-{Guid.NewGuid():N}";
        await factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4 });
        var tree = factory.GetGrain<ILattice>(treeId);
        var shard = factory.GetGrain<IShardRootGrain>($"{treeId}/0");
        await tree.SetAsync(Key, "old"u8.ToArray());

        var batch = Guid.NewGuid();
        var decisions = TxRegistryRouting.GetRegistry(factory, treeId, batch);
        await decisions.RegisterParticipantsAsync(batch, [0]);
        LatticeTransactionContext.Set(batch);
        using (LatticePreparedContext.BeginScope())
            await shard.SetAsync(Key, "new"u8.ToArray());
        LatticeTransactionContext.Set(Guid.Empty);

        var donor = (await shard.GetLeafIdForKeyAsync(Key))!.Value;
        RequestContext.Set(IPlacementDirector.PlacementHintKey, lost);
        for (var i = 1; i <= 6; i++)
            await tree.SetAsync($"z{i}", "row"u8.ToArray());
        RequestContext.Remove(IPlacementDirector.PlacementHintKey);
        await TestPoll.UntilAsync(async () => (await shard.GetLeafIdForKeyAsync(Key))!.Value != donor,
            "the division to move the key to a new leaf", timeout: TimeSpan.FromSeconds(30));

        var leaf = factory.GetGrain<IBPlusLeafGrain>((await shard.GetLeafIdForKeyAsync(Key))!.Value);
        var management = factory.GetGrain<IManagementGrain>(0);
        Assert.That(await management.GetActivationAddress(shard), Is.EqualTo(stays), "PRECONDITION: the shard root is on the silo that stays");
        Assert.That(await management.GetActivationAddress(leaf), Is.EqualTo(lost), "PRECONDITION: the new leaf is on the silo that is lost");
        return (tree, shard, leaf, batch, decisions);
    }

    private static string Text(byte[]? value) => value is null ? "absent" : Encoding.UTF8.GetString(value);

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) =>
                silo.Services.AddKeyedSingleton<Orleans.Storage.IGrainStorage>(name, (_, _) => new ProcessScopeMemoryGrainStorage()));
            siloBuilder.AddWalStorage(_ => SharedWal);
            siloBuilder.ConfigureLattice(o => o.TxDecisionRetention = Retention);
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
