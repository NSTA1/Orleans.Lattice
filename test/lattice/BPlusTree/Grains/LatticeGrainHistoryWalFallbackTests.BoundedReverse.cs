using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public sealed partial class LatticeGrainHistoryWalFallbackTests
{
    // Issue #6681: every reverse page read the key's whole retained partition from
    // the trim point, so the Explorer's newest-first history page outgrew the grain
    // call timeout once trimming lagged under journey load.

    private const int LongHistory = 2_000;

    private static FakeCommitLogReader LongKeyHistory()
    {
        var fake = new FakeCommitLogReader();
        for (var i = 0; i < LongHistory; i++)
        {
            fake.Append(TreeId, 0, Set("k", new byte[] { (byte)i }, 1_000 + i));
        }

        return fake;
    }

    [Test]
    public async Task ScanEntryHistoryAsync_reverse_first_page_reads_only_the_newest_window()
    {
        var fake = LongKeyHistory();
        var grain = CreateGrain(ServicesWith(fake));

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 2, null, reverse: true);

        Assert.That(page.Revisions.Select(r => r.Hlc.WallClockTicks), Is.EqualTo(new long[] { 2_999, 2_998 }));
        Assert.That(page.Continuation, Is.EqualTo((LongHistory - 2).ToString(System.Globalization.CultureInfo.InvariantCulture)));
        Assert.That(
            fake.Reads.Where(r => r.Tree == TreeId).Min(r => r.From),
            Is.GreaterThanOrEqualTo(LongHistory - 1 - LatticeGrain.ReverseHistoryInitialWindow));
    }

    [Test]
    public async Task ScanEntryHistoryAsync_reverse_continuation_reads_only_below_its_bound()
    {
        var fake = LongKeyHistory();
        var grain = CreateGrain(ServicesWith(fake));

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 3, "1000", reverse: true);

        Assert.That(page.Revisions.Select(r => r.Hlc.WallClockTicks), Is.EqualTo(new long[] { 1_999, 1_998, 1_997 }));
        Assert.That(page.Continuation, Is.EqualTo("997"));
        Assert.That(
            fake.Reads.Where(r => r.Tree == TreeId).Min(r => r.From),
            Is.GreaterThanOrEqualTo(999 - LatticeGrain.ReverseHistoryInitialWindow));
    }

    [Test]
    public async Task ScanEntryHistoryAsync_reverse_pages_cover_every_revision_once()
    {
        var fake = LongKeyHistory();
        var grain = CreateGrain(ServicesWith(fake));

        var seen = new List<long>();
        string? continuation = null;
        var pages = 0;
        do
        {
            var page = await grain.ScanEntryHistoryAsync("k", null, null, 300, continuation, reverse: true);
            seen.AddRange(page.Revisions.Select(r => r.Hlc.WallClockTicks));
            continuation = page.Continuation;
            pages++;
        }
        while (continuation is not null && pages < 20);

        Assert.That(continuation, Is.Null);
        Assert.That(seen, Is.EqualTo(Enumerable.Range(0, LongHistory).Select(i => 2_999L - i)));
    }

    [Test]
    public async Task ScanEntryHistoryAsync_reverse_collapses_replays_across_windows()
    {
        var fake = new FakeCommitLogReader();
        fake.Append(TreeId, 0, Set("k", new byte[] { 1 }, 10));
        for (var i = 0; i < 300; i++)
        {
            fake.Append(TreeId, 0, Set("other", new byte[] { 2 }, 100 + i));
        }

        fake.Append(TreeId, 0, Set("k", new byte[] { 3 }, 20));

        // A resize copy re-appends the older revision under its original clock,
        // inside the newest window while its first record sits in an older one.
        fake.Append(TreeId, 0, Set("k", new byte[] { 1 }, 10));
        var grain = CreateGrain(ServicesWith(fake));

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 10, null, reverse: true);

        Assert.That(page.Revisions.Select(r => r.Hlc.WallClockTicks), Is.EqualTo(new long[] { 20, 10 }));
        Assert.That(page.Continuation, Is.Null);
    }

    [Test]
    public async Task ScanEntryHistoryAsync_reverse_honours_to_bound_beyond_the_newest_window()
    {
        var fake = LongKeyHistory();
        var grain = CreateGrain(ServicesWith(fake));

        var page = await grain.ScanEntryHistoryAsync(
            "k", null, new HybridLogicalClock { WallClockTicks = 1_100 }, 2, null, reverse: true);

        Assert.That(page.Revisions.Select(r => r.Hlc.WallClockTicks), Is.EqualTo(new long[] { 1_100, 1_099 }));
        Assert.That(page.Continuation, Is.EqualTo("99"));
    }
}
