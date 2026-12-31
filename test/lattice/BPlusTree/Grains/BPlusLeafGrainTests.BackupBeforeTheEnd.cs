using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Batches are decided, and their ends have reached neither the leaf nor its log. A read shows them already, and so does an online snapshot, by the decisions that its
/// gate has taken down. A backup that lacks a confirmed change lacks it for good once it is restored.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// The key holds 8. b, c and d are batches that add 2, 1 and 16, v one that writes 4 as a plain value: the small letter prepares it, the large one decides it. i is an increase of 32.
    /// </summary>
    [TestCase("cbCB", 11)]
    [TestCase("cbBC", 11)]
    [TestCase("cbdBCD", 27)]
    [TestCase("cbC", 9)]
    [TestCase("cbB", 10)]
    [TestCase("cibCB", 43)]
    [TestCase("cbvCBV", 4)]
    public async Task An_online_snapshot_has_the_changes_of_all_the_batches_that_are_decided(string story, int expected)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 0) { Undeclared = true };
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var (batches, committed) = ("bcdv".ToDictionary(static name => name, static _ => Guid.NewGuid()), new HashSet<Guid>());
        foreach (var step in story)
        {
            if (step == 'i')
                await it.WriteAsync(it.Key, 32);
            else if (step == 'v')
                await StageWholeCounterAsync(it, batches[step], 4);
            else if (char.IsLower(step))
                await StageOnAsync(it.Leaf.Grain, batches[step], step switch { 'b' => 2, 'c' => 1, _ => 16 }, it.Key);
            else if (committed.Add(batches[char.ToLowerInvariant(step)]))
                it.Decide(batches[char.ToLowerInvariant(step)]);
        }

        Dictionary<Guid, TxStatus> Decided(IReadOnlyList<Guid> asked) => asked.ToDictionary(static batch => batch, batch => committed.Contains(batch) ? TxStatus.Committed : TxStatus.InFlight);
        it.Leaf.Registry.GetStatusManyAsync(Arg.Any<IReadOnlyList<Guid>>()).Returns(call => Task.FromResult(Decided(call.ArgAt<IReadOnlyList<Guid>>(0))));
        it.Leaf.Registry.GetCaptureGateStatusManyAsync(Arg.Any<Guid>(), Arg.Any<IReadOnlyList<Guid>>()).Returns(call => Task.FromResult(Decided(call.ArgAt<IReadOnlyList<Guid>>(1))));
        it.Leaf.Map = ShardMap.CreateDefault(1, 1);
        it.Leaf.Factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<ShardMap?>(it.Leaf.Map));

        var frozen = await it.Leaf.Grain.FreezeProjectionAsync(CancellationToken.None);
        var rows = await it.Leaf.Grain.FoldTailOntoFrozenGatedAsync(
            frozen, [.. it.Leaf.Wal.Select(static wal => wal.NewestOffset + 1)], new SnapshotDecisionGate(Guid.NewGuid(), MaterialiserTreeId), CancellationToken.None);

        var held = it.Decode(rows.Single(row => row.Key == it.Key).Value.Value!);
        Assert.That(held, Is.EqualTo(expected));
        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(expected), "a read");
    }
}
