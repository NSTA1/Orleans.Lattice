using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// <see cref="WalCommitLogReader.SkipUnownedAsync"/> during a rolling upgrade (issue
/// #6166): a WAL shard hosted by a silo built before the skip existed fails the call, and
/// the skip only ever saves reads, so the reader proves nothing and the coordinator reads.
/// </summary>
public sealed partial class WalCommitLogReaderTests
{
    [Test]
    public async Task A_skip_the_wal_shard_cannot_answer_proves_nothing_and_stays_off_for_a_while()
    {
        var (reader, grain) = CreateReader();
        grain.SkipUnownedAsync(Arg.Any<long>(), Arg.Any<long>(), Arg.Any<WalKeyFilter>(), Arg.Any<int?>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("method not found on an older silo"));
        var filter = new WalKeyFilter("m", "n");

        var first = await reader.SkipUnownedAsync(TreeId, 0, 10, 100, filter, 3, 256);
        var second = await reader.SkipUnownedAsync(TreeId, 0, 20, 100, filter, 3, 256);

        Assert.Multiple(() =>
        {
            Assert.That(first, Is.EqualTo(CommitLogSkip.Unknown(10)), "a failed skip proves nothing, so the caller reads");
            Assert.That(second, Is.EqualTo(CommitLogSkip.Unknown(20)));
            grain.Received(1).SkipUnownedAsync(Arg.Any<long>(), Arg.Any<long>(), Arg.Any<WalKeyFilter>(), Arg.Any<int?>(), Arg.Any<int>(), Arg.Any<CancellationToken>());
        });
    }

    [Test]
    public void A_cancelled_skip_is_not_swallowed()
    {
        var (reader, grain) = CreateReader();
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        grain.SkipUnownedAsync(Arg.Any<long>(), Arg.Any<long>(), Arg.Any<WalKeyFilter>(), Arg.Any<int?>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new OperationCanceledException(cts.Token));

        Assert.That(
            async () => await reader.SkipUnownedAsync(TreeId, 0, 10, 100, new WalKeyFilter("m", "n"), 3, 256, cts.Token),
            Throws.InstanceOf<OperationCanceledException>());
    }
}