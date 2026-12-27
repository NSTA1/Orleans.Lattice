using NSubstitute;
using Orleans.Lattice;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Wal;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class WalShardGrainTests
{
    // Issue #4621: offsets are not dense. A flush abandoned at its deadline that
    // never lands leaves a permanent hole, and a hole directly above a trim point
    // is indistinguishable from a trim by the lowest stored offset. The trim
    // watermark tells them apart for every reader of the tail: the leaf's
    // IsPrefixLost check, the WAL log subscriber, and the fall-off detector.

    [Test]
    public async Task A_hole_directly_above_the_trim_watermark_is_not_a_fall_off_for_the_leaf_or_the_subscriber()
    {
        var (grain, reader) = await HoleAboveTrimPointAsync(trustWatermark: true);

        var tail = await reader.GetTailOffsetAsync(TreeId, 0);
        var drained = await DrainFromAsync(reader, checkpoint: 1);

        Assert.Multiple(() =>
        {
            Assert.That(tail, Is.EqualTo(2L), "the tail is one past the trim watermark, not the lowest stored offset");
            Assert.That(WalFallOffCore.IsPrefixLost(1, tail), Is.False,
                "a leaf checkpointed through the trim point has lost nothing to the hole above it");
            Assert.That(drained.Result.FellOffLog, Is.False, "the subscriber reads past the hole");
            Assert.That(drained.Offsets, Is.EqualTo(new long[] { 3 }));
        });
        Assert.That(await grain.GetTrimWatermarkAsync(CancellationToken.None), Is.EqualTo(1L));
    }

    [Test]
    public async Task A_trim_past_a_readers_position_is_still_a_fall_off_with_the_trim_watermark()
    {
        var (_, reader) = await HoleAboveTrimPointAsync(trustWatermark: true);

        // Offset 1 was trimmed before a reader at checkpoint 0 read it.
        var tail = await reader.GetTailOffsetAsync(TreeId, 0);
        var drained = await DrainFromAsync(reader, checkpoint: 0);

        Assert.Multiple(() =>
        {
            Assert.That(WalFallOffCore.IsPrefixLost(0, tail), Is.True, "the leaf lost offset 1 to the trim");
            Assert.That(drained.Result.FellOffLog, Is.True, "the subscriber lost offset 1 to the trim");
        });
    }

    [Test]
    public async Task Without_a_trusted_trim_watermark_a_reader_treats_the_hole_above_a_trim_point_as_trimmed()
    {
        // A silo in the cluster predates the watermark: it may have trimmed without
        // moving it, so the reader falls back to the conservative rule.
        var (grain, reader) = await HoleAboveTrimPointAsync(trustWatermark: false);

        var tail = await reader.GetTailOffsetAsync(TreeId, 0);

        Assert.Multiple(async () =>
        {
            Assert.That(await grain.GetTrimWatermarkAsync(CancellationToken.None), Is.Null);
            Assert.That(tail, Is.EqualTo(3L), "the tail is the lowest stored offset");
            Assert.That(WalFallOffCore.IsPrefixLost(1, tail), Is.True);
        });
    }

    [Test]
    public async Task A_trim_past_every_written_offset_collapses_the_tail_to_the_next_sequence()
    {
        // A tree discard trims through the head and a test may trim through
        // long.MaxValue: the tail must collapse to the next sequence, never wrap.
        var provider = new InMemoryWalStorageProvider();
        await provider.AppendBatchAsync(TreeId, 0, [WalEntryAt(0), WalEntryAt(1), WalEntryAt(2)], CancellationToken.None);
        var grain = await CreateGrainAsync(provider);
        grain.TrimWatermarkSupportForTesting = () => true;
        await provider.TrimAsync(TreeId, 0, long.MaxValue, CancellationToken.None);
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<IWalShardGrain>($"{TreeId}/0").Returns(grain);

        var tail = await new WalCommitLogReader(factory).GetTailOffsetAsync(TreeId, 0);

        Assert.Multiple(() =>
        {
            Assert.That(tail, Is.EqualTo(3L));
            Assert.That(WalFallOffCore.IsPrefixLost(0, tail), Is.True, "a reader at offset 0 lost offsets 1 and 2");
            Assert.That(WalFallOffCore.IsPrefixLost(2, tail), Is.False, "a reader that read everything lost nothing");
        });
    }

    [Test]
    public async Task A_watermark_refresh_through_the_reader_reaches_the_provider_and_honours_the_trust_gate()
    {
        // Issue #6036: the subscriber's escalation refreshes the watermark through
        // ICommitLogReader -> IWalShardGrain -> IWalStorageProvider, and the grain
        // answers it under the same capability gate as GetTrimWatermarkAsync.
        var (trusted, trustedReader) = await HoleAboveTrimPointAsync(trustWatermark: true);
        var (untrusted, _) = await HoleAboveTrimPointAsync(trustWatermark: false);

        await trustedReader.RefreshTrimWatermarkAsync(TreeId, 0);

        Assert.Multiple(async () =>
        {
            Assert.That(await trusted.RefreshTrimWatermarkAsync(CancellationToken.None), Is.EqualTo(1L));
            Assert.That(await untrusted.RefreshTrimWatermarkAsync(CancellationToken.None), Is.Null,
                "a silo that predates the watermark withholds it from a refresh too");
        });
    }

    [Test]
    public async Task Concurrent_tail_probes_share_one_queued_trim_watermark_read()
    {
        // Issue #6761: every fall-off classification probes the tail, and each probe
        // read the watermark straight from storage, so a burst of probes on one shard
        // became one storage read set per probe into an already saturated store.
        var inner = new InMemoryWalStorageProvider();
        await inner.AppendBatchAsync(TreeId, 0, [WalEntryAt(0), WalEntryAt(1), WalEntryAt(2)], CancellationToken.None);
        var provider = new GatedWatermarkWalStorageProvider(inner);
        var grain = await CreateGrainAsync(provider);
        grain.TrimWatermarkSupportForTesting = () => true;
        await inner.TrimAsync(TreeId, 0, 0, CancellationToken.None);

        var first = grain.GetTailOffsetAsync(CancellationToken.None);
        // Trimmed while the first read is in flight: the followers must not join it.
        await inner.TrimAsync(TreeId, 0, 1, CancellationToken.None);
        var followers = Enumerable.Range(0, 20).Select(_ => grain.GetTailOffsetAsync(CancellationToken.None)).ToArray();

        provider.Release();
        var firstTail = await first;
        var followerTails = await Task.WhenAll(followers);

        Assert.Multiple(() =>
        {
            Assert.That(provider.WatermarkReads, Is.EqualTo(2), "one in-flight read plus one shared queued read");
            Assert.That(firstTail, Is.EqualTo(1L));
            Assert.That(followerTails, Is.All.EqualTo(2L), "followers observe the trim that completed before they arrived");
        });
    }

    [Test]
    public async Task The_trim_watermark_is_read_from_storage_again_only_once_a_trim_is_announced()
    {
        // Issue #7058: every leaf that reads the log asks for the watermark at every partition, and a
        // storage provider can need several requests to answer.
        var inner = new InMemoryWalStorageProvider();
        await inner.AppendBatchAsync(TreeId, 0, [WalEntryAt(0), WalEntryAt(1), WalEntryAt(2)], CancellationToken.None);
        var provider = new GatedWatermarkWalStorageProvider(inner);
        provider.Release();
        var grain = await CreateGrainAsync(provider);
        grain.TrimWatermarkSupportForTesting = () => true;

        Assert.That(await AskAsync(3), Is.EqualTo((-1L, 1)), "nothing trimmed");

        await grain.NoteTrimPendingAsync(1, CancellationToken.None);
        Assert.That(await AskAsync(2), Is.EqualTo((-1L, 3)), "announced, not trimmed yet: storage decides each time");

        await inner.TrimAsync(TreeId, 0, 1, CancellationToken.None);
        Assert.That(await AskAsync(3), Is.EqualTo((1L, 4)), "trimmed");

        await grain.NoteTrimPendingAsync(1, CancellationToken.None);
        Assert.That(await AskAsync(1), Is.EqualTo((1L, 4)), "announced again, already done");

        await grain.AdvanceIncarnationAsync(CancellationToken.None);
        Assert.That(await AskAsync(2), Is.EqualTo((1L, 5)), "the log was reset: storage is asked again");

        async Task<(long?, int)> AskAsync(int times)
        {
            long? answer = null;
            for (var i = 0; i < times; i++)
                answer = await grain.GetTrimWatermarkAsync(CancellationToken.None);
            return (answer, provider.WatermarkReads);
        }
    }

    [Test]
    public async Task A_refresh_of_the_trim_watermark_replaces_the_answer_that_is_kept()
    {
        var provider = new GatedWatermarkWalStorageProvider(new InMemoryWalStorageProvider()) { Answer = 5 };
        provider.Release();
        var grain = await CreateGrainAsync(provider);
        grain.TrimWatermarkSupportForTesting = () => true;
        Assert.That(await grain.GetTrimWatermarkAsync(CancellationToken.None), Is.EqualTo(5L));

        // Issue #6036: the provider had answered above the stored trim point.
        provider.Answer = 2;
        await grain.RefreshTrimWatermarkAsync(CancellationToken.None);

        Assert.That(await grain.GetTrimWatermarkAsync(CancellationToken.None), Is.EqualTo(2L));
    }

    [Test]
    public async Task A_cancelled_tail_probe_does_not_cancel_the_shared_trim_watermark_read()
    {
        var inner = new InMemoryWalStorageProvider();
        await inner.AppendBatchAsync(TreeId, 0, [WalEntryAt(0), WalEntryAt(1)], CancellationToken.None);
        var provider = new GatedWatermarkWalStorageProvider(inner);
        var grain = await CreateGrainAsync(provider);
        grain.TrimWatermarkSupportForTesting = () => true;
        await inner.TrimAsync(TreeId, 0, 0, CancellationToken.None);

        using var cts = new CancellationTokenSource();
        var cancelled = grain.GetTrimWatermarkAsync(cts.Token);
        var survivor = grain.GetTrimWatermarkAsync(CancellationToken.None);
        cts.Cancel();

        Assert.That(async () => await cancelled, Throws.InstanceOf<OperationCanceledException>());
        provider.Release();
        Assert.That(await survivor, Is.EqualTo(0L));
    }

    /// <summary>
    /// Counts trim-watermark reads and holds each one until <see cref="Release"/>.
    /// </summary>
    private sealed class GatedWatermarkWalStorageProvider(InMemoryWalStorageProvider inner) : IWalStorageProvider
    {
        private readonly TaskCompletionSource _gate = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int WatermarkReads { get; private set; }

        /// <summary>When set, answered in place of what <paramref name="inner"/> holds.</summary>
        public long? Answer { get; set; }

        public void Release() => _gate.TrySetResult();

        public async Task<long?> GetTrimWatermarkAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
        {
            // Observe the store at issue time, then hold the answer: a read in flight
            // across a later trim returns the value it saw when it was issued.
            WatermarkReads++;
            var observed = Answer ?? await inner.GetTrimWatermarkAsync(treeId, shardIndex, cancellationToken).ConfigureAwait(false);
            await _gate.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            return observed;
        }

        public Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken)
            => inner.AppendBatchAsync(treeId, shardIndex, entries, cancellationToken);

        public IAsyncEnumerable<WalEntry> ReadAsync(string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries, CancellationToken cancellationToken)
            => inner.ReadAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, cancellationToken);

        public Task<long> GetHighestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => inner.GetHighestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task<long> GetLowestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => inner.GetLowestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task TrimAsync(string treeId, int shardIndex, long throughOffsetInclusive, CancellationToken cancellationToken)
            => inner.TrimAsync(treeId, shardIndex, throughOffsetInclusive, cancellationToken);
    }

    /// <summary>
    /// A shard holding offsets 0, 1 and 3 - offset 2 was allocated but never
    /// written - trimmed through 1, with a real <see cref="WalCommitLogReader"/>
    /// over it.
    /// </summary>
    private static async Task<(WalShardGrain Grain, WalCommitLogReader Reader)> HoleAboveTrimPointAsync(bool trustWatermark)
    {
        var provider = new InMemoryWalStorageProvider();
        await provider.AppendBatchAsync(TreeId, 0, [WalEntryAt(0), WalEntryAt(1)], CancellationToken.None);
        await provider.AppendBatchAsync(TreeId, 0, [WalEntryAt(3)], CancellationToken.None);
        var grain = await CreateGrainAsync(provider);
        grain.TrimWatermarkSupportForTesting = () => trustWatermark;
        await provider.TrimAsync(TreeId, 0, 1, CancellationToken.None);

        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<IWalShardGrain>($"{TreeId}/0").Returns(grain);
        return (grain, new WalCommitLogReader(factory));
    }

    private static async Task<(WalDrainResult Result, List<long> Offsets)> DrainFromAsync(WalCommitLogReader reader, long checkpoint)
    {
        var handler = new OffsetCollectingHandler();
        var result = await new WalLogSubscriber(reader, new InMemoryWalCursorRegistry()).DrainAsync(
            new WalSubscriptionContext(TreeId, "trim-watermark-reader", 1, new Dictionary<int, long> { [0] = checkpoint })
            {
                PinWal = false,
            },
            handler,
            CancellationToken.None);
        return (result, handler.Offsets);
    }

    private static WalEntry WalEntryAt(long offset) => new()
    {
        Offset = offset,
        Mutation = new LatticeMutation
        {
            TreeId = TreeId,
            Kind = MutationKind.Set,
            Key = $"k{offset}",
            Value = [1],
            Timestamp = new HybridLogicalClock { WallClockTicks = 10 + offset, Counter = 0 },
            OriginClusterId = "site-a",
        },
    };

    private sealed class OffsetCollectingHandler : IWalSubscriptionHandler
    {
        public List<long> Offsets { get; } = new();

        public HybridLogicalClock? BlockedAtHlc { get; set; }

        public void OnEntry(in WalSubscriptionEntry entry) => Offsets.Add(entry.Offset);
    }
}
