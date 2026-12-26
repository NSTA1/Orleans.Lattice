using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>Issue #6979: what an opening leaf may read above an append that is still open.</summary>
public partial class WalShardGrainTests
{
    /// <summary>
    /// The open append either still runs or was given up on, and either way another append is
    /// open above the first settled record. The read returns the settled records, a page at a
    /// time, and an ordinary read none of them.
    /// </summary>
    [Test]
    public async Task ReadSettledAsync_returns_every_acknowledged_record_and_none_of_an_open_append([Values] bool givenUp)
    {
        var second = new LateLandingWalStorageProvider(new InMemoryWalStorageProvider(), gatedOffset: 2);
        var first = new LateLandingWalStorageProvider(second, gatedOffset: 0);
        var grain = await CreateGrainAsync(first, new LatticeOptions
        {
            WalMaxBatchEntries = 1,
            WalMaxPendingBatches = 8,
            WalFlushTimeout = givenUp ? TimeSpan.FromMilliseconds(300) : TimeSpan.FromMinutes(5),
        });
        var patience = TimeSpan.FromSeconds(15);

        var open0 = grain.AppendAsync(MakeEntry("k0"), CancellationToken.None);
        await first.OffsetGated.Task.WaitAsync(patience);
        await grain.AppendAsync(MakeEntry("k1"), CancellationToken.None).WaitAsync(patience);
        if (givenUp)
            Assert.That(async () => await open0, ThrowsFlushDeadlineRefusal());
        var open2 = grain.AppendAsync(MakeEntry("k2"), CancellationToken.None);
        await second.OffsetGated.Task.WaitAsync(patience);
        var last = await grain.AppendAsync(MakeEntry("k3"), CancellationToken.None).WaitAsync(patience);

        var cut = await grain.GetSplitCutAsync(default, null, null, CancellationToken.None);
        Assert.That((cut.Head, cut.HighestStored), Is.EqualTo((0L, (long?)last)));
        Assert.That((await grain.ReadAsync(0L, 256, CancellationToken.None)).Entries, Is.Empty, "a cursor reader is shown nothing");
        Assert.That(await SettledAsync(default), Is.EqualTo(new[] { 1L, last }));
        Assert.That(await SettledAsync(new WalKeyFilter("k2", null)), Is.EqualTo(new[] { last }), "the reader's ownership is applied");

        first.Open();
        second.Open();
        if (!givenUp)
            await open0.WaitAsync(patience);
        await open2.ContinueWith(_ => { }, TaskScheduler.Default).WaitAsync(patience);
        await WaitForAbandonedWindowsToSettleAsync(first);
        await WaitForOwnFlushToSettleAsync(grain, last);
        Assert.That(await SettledAsync(default), Is.EqualTo(new[] { 0L, 1L, 2L, last }), "once both have landed");

        async Task<long[]> SettledAsync(WalKeyFilter filter)
        {
            var seen = new List<long>();
            for (var next = 0L; next <= last;)
            {
                var page = await grain.ReadSettledAsync(next, last, 1, filter, CancellationToken.None);
                Assert.That(page.NextSequence, Is.GreaterThan(next), "every page moves on");
                seen.AddRange(page.Entries.Where(e => !filter.Excludes(e.Entry.Op, e.Entry.Key)).Select(e => e.Sequence));
                next = page.NextSequence;
            }

            return [.. seen];
        }
    }

    /// <summary>A record can be in the store before its append has settled, and may still be taken back.</summary>
    [Test]
    public async Task ReadSettledAsync_leaves_out_a_stored_record_whose_append_is_still_open()
    {
        var store = new InMemoryWalStorageProvider();
        var gate = new LateLandingWalStorageProvider(store, gatedOffset: 0);
        var grain = await CreateGrainAsync(gate, new LatticeOptions { WalMaxBatchEntries = 1, WalMaxPendingBatches = 8 });
        var open = grain.AppendAsync(MakeEntry("k0"), CancellationToken.None);
        await gate.OffsetGated.Task.WaitAsync(TimeSpan.FromSeconds(15));
        await grain.AppendAsync(MakeEntry("k1"), CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(15));
        await store.AppendBatchAsync(TreeId, ShardIndex, [new WalEntry { Offset = 0, Mutation = WalRecordConverter.FromWalRecord(MakeEntry("k0")) }], CancellationToken.None);

        var page = await grain.ReadSettledAsync(0, 1, 256, default, CancellationToken.None);

        Assert.That(page.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 1L }));
        gate.Fail();
        await open.ContinueWith(_ => { }, TaskScheduler.Default).WaitAsync(TimeSpan.FromSeconds(15));
    }

    /// <summary>An acknowledgement and the end of its append are one step, so a caller that was answered reads its record.</summary>
    [Test]
    public async Task Acknowledged_record_is_readable_as_soon_as_its_caller_is_answered()
    {
        // The flush ends on another thread than its caller's, so the two race.
        var gate = new LateLandingWalStorageProvider(new InMemoryWalStorageProvider(), gatedOffset: -1) { AnswersOnAnotherThread = true };
        var grain = await CreateGrainAsync(gate, new LatticeOptions { WalMaxPendingBatches = 8 });
        for (var i = 0; i < 5000; i++)
        {
            var offset = await grain.AppendAsync(MakeEntry($"k{i}"), CancellationToken.None);
            Assert.That(await grain.GetReadableHeadAsync(CancellationToken.None), Is.EqualTo(offset + 1));
        }
    }
}
