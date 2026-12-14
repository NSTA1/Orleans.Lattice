using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests;

/// <summary>
/// Issue #6790: a partition whose first retained entry blocks trim is not
/// re-scanned on every pass. The scan would read the same entry, stop on it and
/// release nothing, so each pass cost a page read against the backend for no
/// effect; across every held partition of every tree that load saturated the
/// table backend. The pass re-checks the cached stop entry against its current
/// inputs instead, and scans again as soon as the entry stops blocking.
/// </summary>
[TestFixture]
public sealed class LatticeWalGcBlockedPartitionScanTests
{
    private const string Tree = "tree";
    private const string Leaf = "_lattice_materialiser_tree_leaf-1_0";

    private static HybridLogicalClock Hlc(long ticks) => new() { WallClockTicks = ticks, Counter = 0 };

    [Test]
    public async Task A_partition_whose_first_entry_still_blocks_trim_is_not_rescanned_on_the_next_pass()
    {
        var provider = await SeededAsync();
        var gc = Gc(provider, out _);

        var first = await gc.RunOnceAsync(Tree);
        var readsAfterFirst = provider.Reads;
        var second = await gc.RunOnceAsync(Tree);

        Assert.Multiple(() =>
        {
            Assert.That(readsAfterFirst, Is.GreaterThan(0), "the first pass scans the partition");
            Assert.That(first.EntriesTrimmed + second.EntriesTrimmed, Is.Zero, "the block pin holds the partition");
            Assert.That(provider.Reads, Is.EqualTo(readsAfterFirst),
                "the second pass must not re-read an entry it already knows still blocks trim");
            Assert.That(provider.Evaluated, Has.Count.EqualTo(2),
                "compaction is still offered on every pass that releases nothing");
        });
    }

    [Test]
    public async Task A_cached_stop_is_dropped_and_the_partition_trimmed_once_its_entry_no_longer_blocks()
    {
        var provider = await SeededAsync();
        var gc = Gc(provider, out var pinGrain);
        await gc.RunOnceAsync(Tree);

        // The leaf checkpoints past every entry, which releases its block pin.
        pinGrain.GetPinsAsync().Returns(Task.FromResult<IReadOnlyDictionary<string, HybridLogicalClock>>(
            new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal) { [Leaf] = Hlc(100) }));
        pinGrain.GetPinOffsetsAsync().Returns(Task.FromResult<IReadOnlyDictionary<string, long>>(
            new Dictionary<string, long>(StringComparer.Ordinal) { [Leaf] = 2 }));

        var report = await gc.RunOnceAsync(Tree);

        Assert.That(report.EntriesTrimmed, Is.EqualTo(3), "the pass scans again and releases the whole log");
    }

    [Test]
    public async Task A_partition_whose_first_entry_still_blocks_trim_does_not_have_its_head_reread_on_the_next_pass()
    {
        var provider = await SeededAsync();
        var gc = Gc(provider, out _);

        await gc.RunOnceAsync(Tree);
        var headReadsAfterFirst = provider.HeadReads;
        await gc.RunOnceAsync(Tree);

        Assert.Multiple(() =>
        {
            Assert.That(headReadsAfterFirst, Is.GreaterThan(0), "the first pass reads the partition's head");
            Assert.That(provider.HeadReads, Is.EqualTo(headReadsAfterFirst),
                "the second pass bounds its scan by the head cached with the stop instead of reading it again");
        });
    }

    [Test]
    public async Task Entries_appended_past_a_cached_head_are_trimmed_on_the_pass_after_the_stop_clears()
    {
        var provider = await SeededAsync();
        var gc = Gc(provider, out var pinGrain);
        await gc.RunOnceAsync(Tree);
        await AppendAsync(provider, 3, 4);

        pinGrain.GetPinsAsync().Returns(Task.FromResult<IReadOnlyDictionary<string, HybridLogicalClock>>(
            new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal) { [Leaf] = Hlc(100) }));
        pinGrain.GetPinOffsetsAsync().Returns(Task.FromResult<IReadOnlyDictionary<string, long>>(
            new Dictionary<string, long>(StringComparer.Ordinal) { [Leaf] = 4 }));

        var bounded = await gc.RunOnceAsync(Tree);
        var next = await gc.RunOnceAsync(Tree);

        Assert.Multiple(() =>
        {
            Assert.That(bounded.EntriesTrimmed, Is.EqualTo(3),
                "the pass bounded by the cached head never trims past it");
            Assert.That(next.EntriesTrimmed, Is.EqualTo(2),
                "the following pass reads the head again and releases the rest");
        });
    }

    [Test]
    public async Task A_drained_partition_does_not_have_its_head_reread_once_two_reads_agree()
    {
        var provider = await SeededAsync();
        var gc = Gc(provider, out var pinGrain);
        Release(pinGrain, 2);

        var first = await gc.RunOnceAsync(Tree);
        var headReadsAfterFirst = provider.HeadReads;
        await gc.RunOnceAsync(Tree);
        var headReadsAfterSecond = provider.HeadReads;
        await gc.RunOnceAsync(Tree);
        await gc.RunOnceAsync(Tree);

        Assert.Multiple(() =>
        {
            Assert.That(first.EntriesTrimmed, Is.EqualTo(3), "the first pass drains the partition");
            Assert.That(headReadsAfterFirst, Is.GreaterThan(0), "the first pass reads the partition's head");
            Assert.That(headReadsAfterSecond, Is.GreaterThan(headReadsAfterFirst),
                "the second pass reads the head again to confirm it");
            Assert.That(provider.HeadReads, Is.EqualTo(headReadsAfterSecond),
                "a partition with no blocked stop reuses a confirmed head instead of reading it on every pass");
        });
    }

    [Test]
    public async Task A_partition_being_written_has_its_trim_taken_on_the_pass_after_the_write()
    {
        var provider = await SeededAsync();
        var gc = Gc(provider, out var pinGrain);
        Release(pinGrain, 2);
        await gc.RunOnceAsync(Tree);
        await AppendAsync(provider, 3, 2);
        Release(pinGrain, 4);

        var next = await gc.RunOnceAsync(Tree);

        Assert.That(next.EntriesTrimmed, Is.EqualTo(2),
            "a head read once is never reused, so a write is never deferred by the cache");
    }

    [Test]
    public async Task Entries_appended_past_a_confirmed_head_are_trimmed_once_the_bounded_scan_meets_them()
    {
        var provider = await SeededAsync();
        var gc = Gc(provider, out var pinGrain);
        Release(pinGrain, 2);
        await gc.RunOnceAsync(Tree);
        await gc.RunOnceAsync(Tree);
        await AppendAsync(provider, 3, 2);
        Release(pinGrain, 4);

        var bounded = await gc.RunOnceAsync(Tree);
        var next = await gc.RunOnceAsync(Tree);

        Assert.Multiple(() =>
        {
            Assert.That(bounded.EntriesTrimmed, Is.Zero, "the pass bounded by the confirmed head never trims past it");
            Assert.That(next.EntriesTrimmed, Is.EqualTo(2),
                "meeting an entry past the cached head drops it, so the following pass reads the head again");
        });
    }

    [Test]
    public async Task A_confirmed_head_expires_and_is_read_again()
    {
        var provider = await SeededAsync();
        var time = new ManualClock(DateTimeOffset.UtcNow);
        var gc = Gc(provider, out var pinGrain, time);
        Release(pinGrain, 2);
        await gc.RunOnceAsync(Tree);
        await gc.RunOnceAsync(Tree);
        var headReadsAfterConfirm = provider.HeadReads;

        time.Advance(TimeSpan.FromMinutes(6));
        await gc.RunOnceAsync(Tree);

        Assert.That(provider.HeadReads, Is.GreaterThan(headReadsAfterConfirm), "an expired cached head is read afresh");
    }

    private static void Release(IWalMaterialiserPinGrain pinGrain, long offset)
    {
        pinGrain.GetPinsAsync().Returns(Task.FromResult<IReadOnlyDictionary<string, HybridLogicalClock>>(
            new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal) { [Leaf] = Hlc(100) }));
        pinGrain.GetPinOffsetsAsync().Returns(Task.FromResult<IReadOnlyDictionary<string, long>>(
            new Dictionary<string, long>(StringComparer.Ordinal) { [Leaf] = offset }));
    }

    private static Task AppendAsync(IWalStorageProvider provider, int from, int count)
        => provider.AppendBatchAsync(
            Tree,
            0,
            Enumerable.Range(from, count).Select(o => new WalEntry
            {
                Offset = o,
                Mutation = new LatticeMutation
                {
                    TreeId = Tree,
                    Kind = MutationKind.Set,
                    Key = $"k{o}",
                    Value = [1],
                    Timestamp = Hlc(10 + o),
                    OriginClusterId = "site-a",
                },
            }).ToArray(),
            CancellationToken.None);

    private static async Task<CountingWalStorageProvider> SeededAsync()
    {
        var inner = new InMemoryWalStorageProvider();
        await inner.AppendBatchAsync(
            Tree,
            0,
            Enumerable.Range(0, 3).Select(o => new WalEntry
            {
                Offset = o,
                Mutation = new LatticeMutation
                {
                    TreeId = Tree,
                    Kind = MutationKind.Set,
                    Key = $"k{o}",
                    Value = [1],
                    Timestamp = Hlc(10 + o),
                    OriginClusterId = "site-a",
                },
            }).ToArray(),
            CancellationToken.None);
        return new CountingWalStorageProvider(inner);
    }

    private static LatticeWalGc Gc(
        IWalStorageProvider provider, out IWalMaterialiserPinGrain pinGrain, TimeProvider? time = null)
    {
        // The leaf's durable pin is the block pin seeded at birth: a Zero frontier
        // and the "-1" nothing-durably-applied offset.
        pinGrain = Substitute.For<IWalMaterialiserPinGrain>();
        pinGrain.GetPinsAsync().Returns(Task.FromResult<IReadOnlyDictionary<string, HybridLogicalClock>>(
            new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal) { [Leaf] = HybridLogicalClock.Zero }));
        pinGrain.GetPinOffsetsAsync().Returns(Task.FromResult<IReadOnlyDictionary<string, long>>(
            new Dictionary<string, long>(StringComparer.Ordinal) { [Leaf] = -1 }));
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<IWalMaterialiserPinGrain>(Arg.Any<string>()).Returns(pinGrain);
        var services = new ServiceCollection().AddSingleton(provider).AddSingleton(factory).BuildServiceProvider();
        var options = new LatticeOptions
        {
            WalPartitions = 1,
            WalRetention = TimeSpan.FromMilliseconds(1),
            WalDurabilityHoldCeilingBytes = 0,
        };
        var monitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        monitor.CurrentValue.Returns(options);
        monitor.Get(Arg.Any<string>()).Returns(options);
        return new LatticeWalGc(services, new InMemoryWalCursorRegistry(), monitor, timeProvider: time);
    }

    private sealed class ManualClock(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset _now = start;

        public override DateTimeOffset GetUtcNow() => _now;

        public void Advance(TimeSpan by) => _now += by;
    }

    private sealed class CountingWalStorageProvider(IWalStorageProvider inner) : IWalStorageProvider
    {
        public int Reads { get; private set; }

        public int HeadReads { get; private set; }

        public List<(string Tree, int Shard)> Evaluated { get; } = [];

        public Task AppendBatchAsync(
            string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken)
            => inner.AppendBatchAsync(treeId, shardIndex, entries, cancellationToken);

        public IAsyncEnumerable<WalEntry> ReadAsync(
            string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries, CancellationToken cancellationToken)
        {
            Reads++;
            return inner.ReadAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, cancellationToken);
        }

        public Task<long> GetHighestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
        {
            HeadReads++;
            return inner.GetHighestOffsetAsync(treeId, shardIndex, cancellationToken);
        }

        public Task<long> GetLowestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => inner.GetLowestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task TrimAsync(
            string treeId, int shardIndex, long throughOffsetInclusive, CancellationToken cancellationToken)
            => inner.TrimAsync(treeId, shardIndex, throughOffsetInclusive, cancellationToken);

        public Task EvaluateCompactionAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
        {
            Evaluated.Add((treeId, shardIndex));
            return inner.EvaluateCompactionAsync(treeId, shardIndex, cancellationToken);
        }
    }
}
