using Orleans.Lattice.Replication.Tests.Chaos;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// A cluster has lost rows that its peer has shipped and will not ship again. With all five switches of the automatic repair on, the peer finds the
/// difference and sends them once more.
/// </summary>
[TestFixture]
[NonParallelizable]
[Category("Integration")]
public sealed class AutomaticDriftRepairIntegrationTests
{
    private const string TreeName = "automatic-drift-repair";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(90);

    [Test]
    public async Task Lost_rows_come_back_and_so_does_the_amount_under_a_batchs_change()
    {
        await using var fixture = new ProductionShipperFixture(TreeName, configure: static options =>
        {
            options.DigestProbeEnabled = true;
            options.DigestProbeInterval = TimeSpan.FromSeconds(1);
            options.DigestProbeJitter = 0;
            options.MerkleWalkEnabled = true;
            options.AutoRemediateOnDigestMismatch = true;
            options.RemediationTrafficBudgetFraction = 1;
            options.LeafReReplayEnabled = true;
            options.BootstrapFallbackEnabled = true;
        }) { AnswersProbes = false };
        await fixture.InitializeAsync();
        var (source, replica) = (fixture.ClientOf(0).GetGrain<ILattice>(TreeName), fixture.ClientOf(1).GetGrain<ILattice>(TreeName));
        var hundred = new PnCounter();
        hundred.Increment("plain", 100);
        var plain = CrdtShape.ForPnCounter().SerializeState(hundred);
        var (lost, changed) = (Enumerable.Range(0, 6).Select(static i => $"lost-{i}").ToArray(), Enumerable.Range(0, 6).Select(static i => $"changed-{i}").ToArray());

        var shipped = new System.Collections.Concurrent.ConcurrentDictionary<string, bool>();
        fixture.TransportOf(0).OnBatchObserved = batch =>
        {
            foreach (var record in batch)
                shipped[record.Key ?? ""] = true;
        };
        fixture.TransportOf(0).LosesWhatArrives = true;
        foreach (var key in lost.Concat(changed))
            await source.SetAsync(key, plain);
        await TestPoll.UntilAsync(() => lost.Concat(changed).All(shipped.ContainsKey), "every row is shipped", Limit);
        fixture.TransportOf(0).OnBatchObserved = null;
        fixture.TransportOf(0).LosesWhatArrives = false;

        var batch = fixture.ClientOf(0).BeginAtomicWrite($"add-{Guid.NewGuid():N}").ForTree(TreeName);
        foreach (var key in changed)
            batch = batch.Set(await source.PnCounter(key).StageIncrementAsync("batch", 2));
        Assert.That(await batch.CommitAsync().WaitAsync(Limit), Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed));
        await TestPoll.UntilAsync(async () => await SumAsync(changed) == 6 * 2, "the changes arrive without what they were made on", Limit);
        Assert.That(await SumAsync(lost), Is.Zero, "precondition: the other rows are missing");

        fixture.AnswersProbes = true;

        await TestPoll.UntilAsync(async () => await SumAsync(lost) == 6 * 100 && await SumAsync(changed) == 6 * 102, "the repair brings everything back", Limit);
        foreach (var key in lost.Concat(changed))
            Assert.That(await ReadAsync(replica, key), Is.EqualTo(await ReadAsync(source, key)), key);

        async Task<long> SumAsync(string[] keys) => (await Task.WhenAll(keys.Select(key => ReadAsync(replica, key)))).Sum(static amount => amount ?? 0);
    }

    private static async Task<long?> ReadAsync(ILattice tree, string key) =>
        await tree.GetAsync(key) is { } bytes ? ((PnCounter)CrdtShape.ForPnCounter().DeserializeState(bytes)).Value : null;
}
