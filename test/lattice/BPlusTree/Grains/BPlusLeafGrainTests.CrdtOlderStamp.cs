using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A CRDT change whose stamp is not above its row's. The folded state used to be computed and then
/// dropped, because the row's old bytes won by their stamp.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static HybridLogicalClock OlderStampAt(long ticks) => new() { WallClockTicks = ticks, Counter = 0 };

    private static byte[] OlderStampDelta(string replica, long total) =>
        JsonLatticeSerializer<GCounterDelta>.Default.Serialize(
            new GCounterDelta { Increments = new Dictionary<string, long> { [replica] = total } });

    private static long OlderStampValue(byte[]? bytes) =>
        bytes is null ? 0 : JsonLatticeSerializer<GCounter>.Default.Deserialize(bytes).Value;

    private static async Task ApplyAtAsync(BPlusLeafGrain grain, HybridLogicalClock stamp, string replica, long total, bool batched, long expiresAtTicks = 0)
    {
        using (LatticeHlcOverrideContext.With(stamp))
        {
            if (batched)
                await grain.ApplyCrdtDeltaManyAsync([new("k", OlderStampDelta(replica, total))], LatticeMergeMode.GCounter);
            else
                await grain.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, OlderStampDelta(replica, total), expiresAtTicks);
        }
    }

    [Test]
    public async Task CrdtApply_keeps_a_change_stamped_at_or_below_its_row([Values] bool batched, [Values(10L, 20L)] long stamp)
    {
        var writer = new FakeCommitLogWriter();
        var grain = CreateCrdtGrain(commitLog: writer);
        await ApplyAtAsync(grain, OlderStampAt(20), "b", 3, batched);

        await ApplyAtAsync(grain, OlderStampAt(stamp), "a", 5, batched);

        Assert.That(OlderStampValue(await grain.GetAsync("k")), Is.EqualTo(8));
        Assert.That(await grain.GetClockAsync(), Is.EqualTo((await grain.GetRawEntryAsync("k"))!.Value.Timestamp), "the next local write is stamped above the raised one");

        // An opening leaf folds the same records and must end up with the same state.
        var reopened = CreateCrdtGrain();
        foreach (var record in writer.Appended)
            ((ILeafProjection)reopened).Apply(WalRecordConverter.FromWalRecord(record));
        Assert.That(OlderStampValue(await reopened.GetAsync("k")), Is.EqualTo(8));
    }

    [Test]
    public async Task CrdtApply_keeps_a_local_change_on_a_row_merged_in_from_a_faster_clock()
    {
        var grain = CreateCrdtGrain();
        var counter = new GCounter();
        counter.Increment("b", 3);
        await grain.MergeManyAsync(new Dictionary<string, LwwValue<byte[]>>
        {
            ["k"] = LwwValue<byte[]>.Create(
                JsonLatticeSerializer<GCounter>.Default.Serialize(counter), OlderStampAt(DateTimeOffset.UtcNow.AddMinutes(1).Ticks)),
        });

        await grain.ApplyCrdtDeltaAsync("k", LatticeMergeMode.GCounter, OlderStampDelta("a", 5));

        Assert.That(OlderStampValue(await grain.GetAsync("k")), Is.EqualTo(8));
    }

    [Test]
    public async Task CrdtApply_on_a_deleted_row_shows_the_same_after_an_opening([Values] bool batched)
    {
        var writer = new FakeCommitLogWriter();
        var grain = CreateCrdtGrain(commitLog: writer);
        await ApplyAtAsync(grain, OlderStampAt(10), "b", 3, batched);
        using (LatticeHlcOverrideContext.With(OlderStampAt(20)))
            await grain.DeleteAsync("k");

        await ApplyAtAsync(grain, OlderStampAt(15), "a", 5, batched);

        var reopened = CreateCrdtGrain();
        foreach (var record in writer.Appended)
            ((ILeafProjection)reopened).Apply(WalRecordConverter.FromWalRecord(record));
        Assert.That(
            (OlderStampValue(await grain.GetAsync("k")), OlderStampValue(await reopened.GetAsync("k"))),
            Is.EqualTo((5L, 5L)));
    }

    [Test]
    public async Task CrdtApply_below_its_row_keeps_the_longer_lifetime()
    {
        var soon = DateTimeOffset.UtcNow.AddHours(1).Ticks;
        var late = DateTimeOffset.UtcNow.AddHours(2).Ticks;
        var grain = CreateCrdtGrain();
        await ApplyAtAsync(grain, OlderStampAt(20), "b", 3, batched: false, expiresAtTicks: late);

        await ApplyAtAsync(grain, OlderStampAt(10), "a", 5, batched: false, expiresAtTicks: soon);

        var row = await grain.GetRawEntryAsync("k");
        Assert.That((OlderStampValue(row!.Value.Value), row.Value.ExpiresAtTicks), Is.EqualTo((8L, late)));
    }
}
