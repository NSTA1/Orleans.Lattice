using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// <see cref="IWalShardGrain.AppendMergedAsync"/>: the partition appends each part of
/// a merged dispatch exactly as the separate call it replaces, in order, and one part's
/// failure or rejection is that part's outcome alone.
/// </summary>
public partial class WalShardGrainTests
{
    [Test]
    public async Task A_merged_call_appends_its_parts_in_order_as_separate_calls_would()
    {
        var grain = await CreateGrainAsync();
        var before = await grain.GetNextSequenceAsync(CancellationToken.None);

        var outcomes = await grain.AppendMergedAsync(
            [
                new WalMergedAppendPart([MakeEntry("a"), MakeEntry("b")], null),
                new WalMergedAppendPart([MakeEntry("c")], null),
            ],
            CancellationToken.None);
        var entries = await ReadAllAsync(grain);

        Assert.Multiple(() =>
        {
            Assert.That(outcomes, Has.Length.EqualTo(2));
            Assert.That(outcomes.Select(o => o.Error), Is.All.Null);
            Assert.That(outcomes[0].Offsets, Is.EqualTo(new[] { before, before + 1 }), "each part's offsets are dense, as one batch call's are");
            Assert.That(outcomes[1].Offsets, Is.EqualTo(new[] { before + 2 }), "the second part follows the first");
            Assert.That(entries.Select(e => e.Entry.Key), Is.EqualTo(new[] { "a", "b", "c" }));
        });
    }

    [Test]
    public async Task A_stamped_part_is_fenced_on_its_own_stamp()
    {
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateFencedGrainAsync(storage);
        await grain.ClaimAppendEpochAsync(FenceLeaf, 1, CancellationToken.None);
        await grain.ClaimAppendEpochAsync(FenceLeaf, 2, CancellationToken.None);
        await grain.ClaimAppendEpochAsync(OtherFenceLeaf, 1, CancellationToken.None);
        var before = await grain.GetNextSequenceAsync(CancellationToken.None);

        var outcomes = await grain.AppendMergedAsync(
            [
                new WalMergedAppendPart([MakeEntry("stale")], WalAppendStamp.ForLeaf(FenceLeaf, 1)),
                new WalMergedAppendPart([MakeEntry("live")], WalAppendStamp.ForLeaf(OtherFenceLeaf, 1)),
                new WalMergedAppendPart([MakeEntry("plain")], null),
            ],
            CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(outcomes[0].Stamped!.Value.Outcome, Is.EqualTo(WalAppendFenceOutcome.StaleEpoch));
            Assert.That(outcomes[0].Stamped!.Value.AdmittedCount, Is.Zero, "the rejected part allocated nothing");
            Assert.That(outcomes[1].Stamped!.Value.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted));
            Assert.That(outcomes[1].Stamped!.Value.Offsets, Is.EqualTo(new[] { before }), "a rejected part takes no offset from the next");
            Assert.That(outcomes[2].Offsets, Is.EqualTo(new[] { before + 1 }));
        });
    }

    [Test]
    public async Task A_part_that_throws_is_returned_as_its_outcome_and_the_rest_are_appended()
    {
        var grain = await CreateGrainAsync();
        var before = await grain.GetNextSequenceAsync(CancellationToken.None);

        var outcomes = await grain.AppendMergedAsync(
            [
                new WalMergedAppendPart([MakeEntry("a")], null),
                new WalMergedAppendPart(null!, null),
                new WalMergedAppendPart([MakeEntry("c")], null),
            ],
            CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(outcomes[0].Offsets, Is.EqualTo(new[] { before }));
            Assert.That(outcomes[1].Error, Is.InstanceOf<ArgumentNullException>());
            Assert.That(outcomes[2].Offsets, Is.EqualTo(new[] { before + 1 }));
        });
    }

    private static async Task<IReadOnlyList<WalShardSequencedEntry>> ReadAllAsync(WalShardGrain grain)
    {
        var page = await grain.ReadAsync(0, int.MaxValue, CancellationToken.None);
        return page.Entries;
    }
}
