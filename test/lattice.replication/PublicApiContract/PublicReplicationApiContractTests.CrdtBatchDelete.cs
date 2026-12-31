using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Replication.Tests.PublicApiContract;

/// <summary>
/// A batch deletes a counter, set or map in a replicated tree (issue #7192). It takes away what its cluster shows, and that arrives in the other cluster as any other change. So both show the same
/// afterwards, also if the other one has changed the key meanwhile. The key itself stays.
/// </summary>
public partial class PublicReplicationApiContractTests
{
    private const string Deleted = "k";

    private static readonly LatticeMergeMode[] KindsThatCanBeDeleted =
        [LatticeMergeMode.PnCounter, LatticeMergeMode.OrSet, LatticeMergeMode.RwSet, LatticeMergeMode.OrMap, LatticeMergeMode.MvRegister, LatticeMergeMode.Sequence, LatticeMergeMode.OrFlag, LatticeMergeMode.RwFlag];

    private static Task ChangeAsync(ILattice tree, LatticeMergeMode kind, string by, int amount) => kind switch
    {
        LatticeMergeMode.PnCounter => tree.PnCounter(Deleted).IncrementAsync(by, amount),
        LatticeMergeMode.OrSet => tree.OrSet(Deleted).AddAsync(Bytes($"{amount}"), by),
        LatticeMergeMode.RwSet => tree.RwSet(Deleted).AddAsync(Bytes($"{amount}"), by),
        LatticeMergeMode.OrMap => tree.OrMap<string, GCounter>(Deleted).SetAsync($"{amount}", by, new()),
        LatticeMergeMode.MvRegister => tree.MvRegister<string>(Deleted).SetAsync(by, $"{amount}"),
        LatticeMergeMode.Sequence => tree.Sequence<string>(Deleted).InsertAtAsync(0, by, $"{amount}"),
        LatticeMergeMode.OrFlag => tree.OrFlag(Deleted).EnableAsync(by),
        LatticeMergeMode.RwFlag => tree.RwFlag(Deleted).EnableAsync(by),
        _ => throw new ArgumentOutOfRangeException(nameof(kind)),
    };

    private static async Task<string> ShownAsync(ILattice tree, LatticeMergeMode kind)
    {
        IEnumerable<string> shown = kind switch
        {
            LatticeMergeMode.PnCounter => await tree.PnCounter(Deleted).ValueAsync() is var value and not 0 ? [$"{value}"] : [],
            LatticeMergeMode.OrSet => (await tree.OrSet(Deleted).GetAsync()).Elements().Select(static one => Str(one)!),
            LatticeMergeMode.RwSet => (await tree.RwSet(Deleted).GetAsync()).Elements().Select(static one => Str(one)!),
            LatticeMergeMode.OrMap => (await tree.OrMap<string, GCounter>(Deleted).GetAsync()).Keys(),
            LatticeMergeMode.MvRegister => await tree.MvRegister<string>(Deleted).ValuesAsync(),
            LatticeMergeMode.Sequence => await tree.Sequence<string>(Deleted).ToListAsync(),
            LatticeMergeMode.OrFlag => await tree.OrFlag(Deleted).IsEnabledAsync() ? ["on"] : [],
            LatticeMergeMode.RwFlag => await tree.RwFlag(Deleted).IsEnabledAsync() ? ["on"] : [],
            _ => throw new ArgumentOutOfRangeException(nameof(kind)),
        };
        return string.Join('+', shown.Order(StringComparer.Ordinal));
    }

    [TestCaseSource(nameof(KindsThatCanBeDeleted))]
    public async Task Delete_in_a_batch_takes_away_in_both_clusters_what_its_own_one_has_seen(LatticeMergeMode kind)
    {
        // An OR-Map's tree is known by its name.
        var tree = kind == LatticeMergeMode.OrMap ? PublicReplicationApiClusterFixture.OrMapTree : NextTreeId($"crdt-{kind.ToString().ToLowerInvariant()}-delete");
        var onA = await CreateReplicatedTreeAsync(tree);
        var onB = _fixture.TreeOnB(tree);
        await ChangeAsync(onA, kind, "a", 1);
        var isOn = kind is LatticeMergeMode.OrFlag or LatticeMergeMode.RwFlag;
        await PublicReplicationApiClusterFixture.WaitForConvergenceAsync(async () => await ShownAsync(onB, kind) == (isOn ? "on" : "1"), "the first change arrives");

        using (LoopbackDeliveringTransport.HoldUp(tree))
        {
            await ChangeAsync(onB, kind, "b", 2);
            Assert.That(await ClientA.BeginAtomicWrite($"delete-{Guid.NewGuid():N}").ForTree(tree).Delete(Deleted).CommitAsync(), Is.EqualTo(CrossTreeAtomicWriteOutcome.Committed));
            Assert.That(await ShownAsync(onA, kind), Is.Empty);
        }

        // What A had not seen stays. Only a flag that goes off if in doubt goes off.
        var expected = kind switch { LatticeMergeMode.OrFlag => "on", LatticeMergeMode.RwFlag => "", _ => "2" };
        string[] shown = [];
        await WaitForEitherAsync(async () => (shown = [await ShownAsync(onA, kind), await ShownAsync(onB, kind)]).All(one => one == expected));
        Assert.That(shown, Is.EqualTo(new[] { expected, expected }), "on A, and on B");
        Assert.That((await onA.GetAsync(Deleted), await onB.GetAsync(Deleted)), Is.Not.EqualTo(((byte[]?)null, (byte[]?)null)), "the key stays");

        async Task WaitForEitherAsync(Func<Task<bool>> isThere)
        {
            try
            {
                await PublicReplicationApiClusterFixture.WaitForConvergenceAsync(isThere, "both show the same", TimeSpan.FromSeconds(20));
            }
            catch (TimeoutException)
            {
                // The assertion says what they show.
            }
        }
    }

    private static Task GrowAsync(ILattice tree, LatticeMergeMode kind, TimeSpan? ttl) => (kind, ttl) switch
    {
        (LatticeMergeMode.GCounter, null) => tree.GCounter(Deleted).IncrementAsync("a", 1),
        (LatticeMergeMode.GCounter, { } time) => tree.GCounter(Deleted).IncrementAsync("a", 1, time),
        (LatticeMergeMode.GSet, null) => tree.GSet(Deleted).AddAsync(Bytes("1")),
        (LatticeMergeMode.GSet, { } time) => tree.GSet(Deleted).AddAsync(Bytes("2"), time),
        (LatticeMergeMode.MaxRegister, null) => tree.MaxRegister<long>(Deleted, static one => [(byte)one]).SetAsync(1),
        (LatticeMergeMode.MaxRegister, { } time) => tree.MaxRegister<long>(Deleted, static one => [(byte)one]).SetAsync(2, time),
        (LatticeMergeMode.MinRegister, null) => tree.MinRegister<long>(Deleted, static one => [(byte)one]).SetAsync(2),
        (LatticeMergeMode.MinRegister, { } time) => tree.MinRegister<long>(Deleted, static one => [(byte)one]).SetAsync(1, time),
        (LatticeMergeMode.VersionVector, null) => tree.VersionVector(Deleted).TickAsync("a"),
        (LatticeMergeMode.VersionVector, { } time) => tree.VersionVector(Deleted).TickAsync("a", time),
        _ => throw new ArgumentOutOfRangeException(nameof(kind)),
    };

    [TestCase(LatticeMergeMode.GCounter)]
    [TestCase(LatticeMergeMode.GSet)]
    [TestCase(LatticeMergeMode.MaxRegister)]
    [TestCase(LatticeMergeMode.MinRegister)]
    [TestCase(LatticeMergeMode.VersionVector)]
    public async Task Delete_in_a_batch_is_refused_where_nothing_can_be_taken_away(LatticeMergeMode kind)
    {
        var tree = NextTreeId(kind == LatticeMergeMode.VersionVector ? "crdt-vv-delete" : $"crdt-{kind.ToString().ToLowerInvariant()}-delete");
        var sibling = NextTreeId("crdt-pncounter-delete-sibling");
        var onA = await CreateReplicatedTreeAsync(tree);
        var siblingOnA = await CreateReplicatedTreeAsync(sibling);
        var staged = await siblingOnA.PnCounter("n").StageIncrementAsync("a", 1);

        var refusal = Assert.ThrowsAsync<LatticeReplicationModeMismatchException>(() => ClientA.BeginAtomicWrite($"refused-{Guid.NewGuid():N}")
            .ForTree(tree).Delete(Deleted)
            .ForTree(sibling).Set(staged)
            .CommitAsync());

        Assert.That((refusal!.TreeId, refusal.DeclaredMode), Is.EqualTo((tree, kind)));
        Assert.That(refusal.Message, Does.Contain("only grows").And.Contain("time to live").And.Contain($"ILattice.{kind}"));
        Assert.That(await siblingOnA.GetAsync("n"), Is.Null, "nothing of the batch is written");

        // What the message tells the caller to do instead.
        await GrowAsync(onA, kind, null);
        await PublicReplicationApiClusterFixture.WaitForConvergenceAsync(async () => await _fixture.TreeOnB(tree).GetAsync(Deleted) is not null, "the first change arrives");
        await GrowAsync(onA, kind, TimeSpan.FromSeconds(1));
        await PublicReplicationApiClusterFixture.WaitForConvergenceAsync(
            async () => await onA.GetAsync(Deleted) is null && await _fixture.TreeOnB(tree).GetAsync(Deleted) is null, "the key is gone in both clusters");
    }
}
