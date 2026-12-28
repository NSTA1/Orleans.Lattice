using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>A leaf from "m" on, over its byte limit, and what the leaf before it says.</summary>
    private static async Task<DeferredWorkLeaf> LeafOverItsLimitAsync(Func<DeferredWorkLeaf, LeafPrevChainLink> before, Func<DescentVerdict>? tree = null)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true, Timers = [] };
        leaf.EditRow(row => (row.LowKeyInclusive, row.PrevSibling) = ("m", GrainId.Create("leaf", Guid.NewGuid().ToString("N"))));
        leaf.Sibling.GetKeyRangeAndPrevSiblingAsync().Returns(_ => before(leaf));
        leaf.ShardRoot.GetDescentVerdictAsync(leaf.Id, "m").Returns(_ => tree?.Invoke() ?? DescentVerdict.Reachable);
        await leaf.ActivateAsync();
        foreach (var n in Enumerable.Range(0, 8)) await leaf.Grain.SetAsync($"m{n}", new byte[400]);
        leaf.MaxLeafBytes = 2048;
        leaf.Crash();
        await leaf.ActivateAsync();
        await leaf.Grain.GetAsync("m0");
        return leaf;
    }

    private static int Divisions(DeferredWorkLeaf leaf) =>
        leaf.Sibling.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(IBPlusLeafGrain.InitializeSiblingAsync));

    private static LeafPrevChainLink EndsAt(string? high) => new() { KeyRange = new LeafKeyRange { HighKeyExclusive = high } };

    /// <summary>Issue #7084: no row of this leaf's range may still arrive once it has a new half of its own.</summary>
    [Test]
    public async Task New_leaf_waits_without_limit_while_the_old_one_says_it_is_dividing_and_asks_for_the_end()
    {
        var dividing = true;
        var leaf = await LeafOverItsLimitAsync(l => new() { DividedInto = l.Id, Dividing = dividing });
        leaf.Grain.DonorDivisionWait = TimeSpan.Zero;

        for (var i = 0; i < 3; i++) await leaf.Grain.CaptureSnapshotAsync();

        Assert.That(Divisions(leaf), Is.Zero);
        Assert.That(leaf.Stored, Is.Not.Null, "its snapshots are stored all the same");
        await leaf.ShardRoot.Received().RequestLeafDivisionAsync(leaf.Row.PrevSibling!.Value, requestedByWrite: false);
        Assert.That(leaf.Timers, Is.Not.Empty, "a timer tries again, so no write is needed");

        dividing = false;
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(Divisions(leaf), Is.GreaterThan(0));
        var asked = Asked();
        await leaf.Grain.CaptureSnapshotAsync();
        for (var i = 0; i < 8; i++) await leaf.Grain.SetAsync($"m1{i}", new byte[400]);
        Assert.That(Asked(), Is.EqualTo(asked), "never again once it has ended");

        int Asked() => leaf.Sibling.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(IBPlusLeafGrain.GetKeyRangeAndPrevSiblingAsync));
    }

    /// <summary>
    /// A write asked for the division, so the leaf asks again by itself, but no more often than every 30 seconds, and not once
    /// it is within its limit.
    /// </summary>
    [Test]
    public async Task New_leaf_that_a_write_made_too_large_asks_until_the_old_one_has_ended_or_it_is_within_its_limit([Values] bool shrinks)
    {
        var dividing = true;
        var leaf = new DeferredWorkLeaf { WritesLog = true, LogHasBegun = true, Timers = [], MaxLeafKeys = 3 };
        leaf.EditRow(row => (row.LowKeyInclusive, row.PrevSibling) = ("m", GrainId.Create("leaf", Guid.NewGuid().ToString("N"))));
        leaf.Sibling.GetKeyRangeAndPrevSiblingAsync().Returns(_ => new LeafPrevChainLink { DividedInto = leaf.Id, Dividing = dividing });
        leaf.ShardRoot.RequestLeafDivisionAsync(leaf.Id, false).Returns(true);
        await leaf.ActivateAsync();
        await leaf.Grain.SetManyAsync([.. Enumerable.Range(0, 5).Select(static n => new KeyValuePair<string, byte[]>($"m{n}", [1]))]);

        for (var i = 0; i < 20; i++)
        {
            await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);
            Assert.That(await leaf.Grain.CompleteRequestedDivisionAsync(), Is.Null);
        }

        Assert.That(ArmedDivisionWatchdog(leaf)?.Options.DueTime, Is.EqualTo(BPlusLeafGrain.DivisionWatchdogMaxDelay));
        if (shrinks)
        {
            for (var i = 0; i < 5; i++)
                await leaf.Grain.DeleteAsync($"m{i}");
            await leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
            await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);
            Assert.That(ArmedDivisionWatchdog(leaf), Is.Null);
            return;
        }

        dividing = false;
        await ArmedDivisionWatchdog(leaf)!.Turn(CancellationToken.None);
        Assert.That(await leaf.Grain.CompleteRequestedDivisionAsync(), Is.Not.Null);
    }

    /// <summary>10.6.0 names only its range. A range that never ended may belong to a damaged chain.</summary>
    [TestCase("m", true)]
    [TestCase("p", false)]
    [TestCase("c", false)]
    [TestCase(null, false)]
    public async Task New_leaf_divides_at_once_behind_a_leaf_that_ends_where_it_begins_and_otherwise_after_a_limit(string? high, bool atOnce)
    {
        var leaf = await LeafOverItsLimitAsync(_ => EndsAt(high));

        await leaf.Grain.CaptureSnapshotAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(Divisions(leaf), atOnce ? Is.GreaterThan(0) : Is.Zero);

        leaf.Grain.DonorDivisionWait = TimeSpan.Zero;
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(Divisions(leaf), Is.GreaterThan(0));
    }

    [Test]
    public async Task New_leaf_divides_after_a_limit_when_the_leaf_before_it_does_not_answer()
    {
        var asked = 0;
        var leaf = await LeafOverItsLimitAsync(_ => { asked++; throw new TimeoutException("no answer"); });

        await leaf.Grain.CaptureSnapshotAsync();
        for (var i = 0; i < 5; i++) await leaf.Grain.SetAsync($"n{i}", DeferredWorkValue("write"));
        Assert.That(Divisions(leaf), Is.Zero);
        Assert.That(asked, Is.EqualTo(1), "no write waits for a leaf that has just not answered");

        leaf.Grain.DonorDivisionWait = TimeSpan.Zero;
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(Divisions(leaf), Is.GreaterThan(0));
    }
}