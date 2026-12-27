using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Counters that a shard reports to a range delete because they are newer than it and can hold what was there before
/// (issue #7033). The router deletes them with calls of their own.
/// </summary>
public partial class LatticeGrainTests
{
    /// <summary>Keys of the range that hash to <paramref name="slot"/> of two.</summary>
    private static string[] CountersIn(int slot, int count) =>
        [.. Enumerable.Range(0, 1000).Select(static i => $"c{i:D3}").Where(key => ShardMap.GetVirtualSlot(key, 2) == slot).Take(count)];

    private static ShardRangeDeletePage Reporting(params string[] keys) => new() { Deleted = 1, NewerCrdtKeys = keys };

    [Test]
    public async Task DeleteRangeAsync_deletes_each_reported_counter_with_a_stamp_of_its_own()
    {
        var rig = CreatePassRig(static _ => [0, 1]);
        var counters = CountersIn(slot: 0, count: 20);
        rig.Pages[0] = Reporting(counters);
        List<string> deleted = [];
        List<HybridLogicalClock?> stamps = [];
        var (running, most) = (0, 0);
        var eightAreRunning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        rig.DeleteKey = async (shard, key) =>
        {
            Assert.That(shard, Is.Zero);
            lock (stamps)
            {
                stamps.Add(LatticeHlcOverrideContext.Current);
                most = Math.Max(most, ++running);
                if (running == 8)
                    eightAreRunning.TrySetResult();
            }

            await eightAreRunning.Task.WaitAsync(TimeSpan.FromSeconds(30));
            lock (stamps)
            {
                running--;
                deleted.Add(key);
            }

            return key != counters[3];
        };

        var count = await rig.Grain.DeleteRangeAsync("b", "d");

        Assert.That(deleted, Is.EquivalentTo(counters));
        Assert.That(stamps, Is.All.Null, "the range delete's own stamp is older than the counters");
        Assert.That(most, Is.EqualTo(8));
        Assert.That(count, Is.EqualTo(2 + 19), "each counts once, and one that is gone by now does not");
    }

    /// <summary>
    /// Two shards are merged, and the surviving one has a copy. It would accept the delete, and its clock can be ahead:
    /// an increase that the counter's own shard takes later would then be older than that delete.
    /// </summary>
    [Test]
    public async Task DeleteRangeAsync_leaves_a_reported_copy_to_the_shard_the_counter_is_on()
    {
        var rig = CreatePassRig(static _ => [0, 1]);
        rig.Pages[0] = Reporting(CountersIn(slot: 1, count: 1));

        Assert.That(await rig.Grain.DeleteRangeAsync("b", "d"), Is.EqualTo(2));
    }

    [Test]
    public async Task DeleteRangeAsync_visits_the_new_shard_of_a_reported_counter_that_has_moved()
    {
        var rig = CreatePassRig(static _ => [0, 0]);
        await WarmAsync(rig);
        var counter = CountersIn(slot: 1, count: 1);
        rig.Pages[0] = Reporting(counter);
        rig.Pages[1] = Reporting(counter);
        var refused = false;
        rig.Owners = _ => refused ? [0, 1] : [0, 0];
        rig.DeleteKey = (shard, _) =>
        {
            rig.Steps.Add("delete " + shard);
            refused = true;
            return shard == 0 ? throw new StaleShardRoutingException(0, 1, 1) : Task.FromResult(true);
        };

        var count = await rig.Grain.DeleteRangeAsync("b", "d");

        Assert.That(rig.Steps, Is.EqualTo(new[] { "open 0", "walk 0", "delete 0", "open 1", "walk 1", "delete 1" }));
        Assert.That(count, Is.EqualTo(3));
    }

    /// <summary>The caller has a timeout by now, and an increase it makes after that must stay.</summary>
    [Test]
    public void DeleteRangeAsync_deletes_no_reported_counter_for_a_caller_who_has_given_up()
    {
        var rig = CreatePassRig(static _ => [0, 1], responseTimeout: TimeSpan.FromTicks(2));
        rig.Pages[0] = Reporting(CountersIn(slot: 0, count: 1));

        var failure = Assert.ThrowsAsync<TimeoutException>(() => rig.Grain.DeleteRangeAsync("b", "d"));

        Assert.That(failure!.Message, Does.Contain("Repeat it"));
    }

    [Test]
    public void DeleteRangeAsync_fails_when_a_reported_counter_cannot_be_deleted()
    {
        var rig = CreatePassRig(static _ => [0, 1]);
        rig.Pages[0] = Reporting(CountersIn(slot: 0, count: 2));
        var calls = 0;
        rig.DeleteKey = (_, _) => ++calls == 1 ? Task.FromResult(true) : Task.FromException<bool>(new InvalidOperationException("the log is full"));

        Assert.That(() => rig.Grain.DeleteRangeAsync("b", "d"), Throws.InvalidOperationException.With.Message.EqualTo("the log is full"));
    }

    /// <summary>A stamp from outside is a delete that can have happened long ago, and a counter need not match the predicate any more.</summary>
    [Test]
    public async Task DeleteRangeAsync_deletes_no_reported_counter_under_a_stamp_from_outside_or_with_a_predicate([Values] bool stamped)
    {
        var rig = CreatePassRig(static _ => [0, 1]);
        rig.Pages[0] = Reporting(CountersIn(slot: 0, count: 1));
        using var given = stamped ? LatticeHlcOverrideContext.With(new HybridLogicalClock { WallClockTicks = 42 }) : null;

        var count = stamped
            ? await rig.Grain.DeleteRangeAsync("b", "d")
            : await rig.Grain.DeleteRangeWherePredicateAsync(new LatticePredicateNode(), "b", "d");

        Assert.That(count, Is.EqualTo(2));
    }
}
