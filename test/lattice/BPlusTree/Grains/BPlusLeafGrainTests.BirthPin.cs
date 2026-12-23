using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #7008: a leaf whose birth pins cannot be stored is not put into use, because the log
/// could be trimmed past it, and a birth that is repeated stores them.
/// </summary>
public partial class BPlusLeafGrainTests
{
    [Test]
    public async Task A_division_stays_open_until_the_new_leafs_pins_are_stored()
    {
        var pair = new DividingPair();
        await pair.WriteAsync();
        var stored = StoresPins(pair.Born, false);

        await Assert.ThatAsync(pair.DivideAsync, Throws.InstanceOf<TimeoutException>());

        Assert.That(pair.Donor.Row.SplitInFlight, Is.True, "the division is still open");
        for (var i = 0; i < 7; i++)
        {
            Assert.That(await pair.Donor.Grain.GetAsync($"m{i:D2}"), Is.EqualTo(DeferredWorkValue($"v{8 + i}")), "the donor keeps its rows");
        }

        StoresPins(pair.Born, true, stored);
        await pair.Donor.Grain.SetAsync("a0", new byte[1024]);

        Assert.That(pair.Donor.Row.SplitInFlight, Is.False);
        Assert.That(stored, Is.Not.Empty, "the resumed division stored the pins");
        await pair.AssertServesMovedRowsAsync();
    }

    /// <summary>The shard root creates its first leaf again after a failure, in the same activation or in a new one.</summary>
    [Test]
    public async Task A_first_leaf_whose_pins_failed_stores_them_when_its_birth_is_repeated([Values] bool restarted)
    {
        var leaf = new DeferredWorkLeaf { Unborn = true };
        await leaf.ActivateAsync();
        var stored = StoresPins(leaf, false);

        await Assert.ThatAsync(() => BearAsync(leaf), Throws.InstanceOf<TimeoutException>());
        Assert.That(leaf.Row.TreeId, Is.Not.Null, "precondition: the failed birth left its tree id behind");
        if (restarted)
        {
            leaf.Crash();
            await leaf.ActivateAsync();
        }

        stored.Clear();
        StoresPins(leaf, true, stored);
        await BearAsync(leaf);

        Assert.That(stored.Select(p => p.ConsumerId), Is.Unique);
        Assert.That(stored, Has.Count.EqualTo(DeferredWorkPartitions));
    }

    private static async Task BearAsync(DeferredWorkLeaf leaf)
    {
        using (LatticeNewLeafIntentContext.BeginScope(leaf.Grain.GetGrainId()))
        {
            await leaf.Grain.SetBindingAsync("tree", 0);
        }
    }

    /// <summary>The pins the leaf stores at its birth, when it can.</summary>
    private static List<MaterialiserPinReport> StoresPins(DeferredWorkLeaf leaf, bool succeeds, List<MaterialiserPinReport>? stored = null)
    {
        stored ??= [];
        leaf.Reporter.SeedDurableMaterialiserBlockManyAsync(
                Arg.Any<string>(), Arg.Any<IReadOnlyList<MaterialiserPinReport>>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                if (succeeds)
                {
                    stored.AddRange(call.ArgAt<IReadOnlyList<MaterialiserPinReport>>(1));
                }

                return succeeds;
            });
        return stored;
    }
}
