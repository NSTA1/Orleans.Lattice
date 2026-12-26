using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests;

/// <summary>
/// A leaf created while a trim pass runs (issue #7008). The pass has read every pin before,
/// so it asks again before each delete and goes no further than the new pin.
/// </summary>
[TestFixture]
public sealed class LatticeWalGcPinsStoredDuringPassTests
{
    private const string Tree = "tree";
    private const int Partitions = 3;

    private Dictionary<string, HybridLogicalClock> _pins = null!;
    private Dictionary<string, long> _offsets = null!;
    private Dictionary<string, HybridLogicalClock> _legacyPins = null!;
    private Dictionary<string, long> _legacyOffsets = null!;
    private Log _log = null!;
    private bool _oldPinGrain;
    private bool _pinsUnreadable;
    private LatticeWalGc _gc = null!;
    private ManualTimeProvider _clock = null!;

    [SetUp]
    public async Task SetUp()
    {
        _pins = new(StringComparer.Ordinal);
        _offsets = new(StringComparer.Ordinal);
        _legacyPins = new(StringComparer.Ordinal);
        _legacyOffsets = new(StringComparer.Ordinal);
        _oldPinGrain = false;
        _pinsUnreadable = false;
        await UseLogAsync(new Log());
    }

    [Test]
    public async Task A_position_stored_during_the_pass_stops_the_trim_there()
    {
        _log.WhileScanning(1, () => Pin("new", 1, 4));

        var report = await _gc.RunOnceAsync(Tree);

        Assert.That(await RetainedAsync(1), Is.EqualTo(new long[] { 5, 6, 7, 8, 9 }));
        Assert.That(await RetainedAsync(2), Is.Empty, "the pin names another partition");
        Assert.That(report.EntriesTrimmed, Is.EqualTo(25), "only what was deleted counts as trimmed");
    }

    [Test]
    public async Task A_leaf_without_a_position_keeps_the_partition_for_this_pass_only()
    {
        _log.WhileScanning(1, () => Pin("new", 1, -1));

        var first = await _gc.RunOnceAsync(Tree);

        Assert.That(await RetainedAsync(1), Has.Count.EqualTo(10));
        Assert.That(first.EntriesTrimmed, Is.EqualTo(20));

        Pin("new", 1, 9);
        var second = await _gc.RunOnceAsync(Tree);

        Assert.That(await RetainedAsync(1), Is.Empty, "the next pass gets through once the leaf has a position");
        Assert.That(second.EntriesTrimmed, Is.EqualTo(10));
    }

    [Test]
    public async Task A_pin_stored_between_two_steps_stops_the_second_one()
    {
        await UseLogAsync(new SteppedLog(4));
        _log.AfterTrim(0, 1, () => Pin("new", 0, 5));

        var report = await _gc.RunOnceAsync(Tree);

        Assert.That(_log.Trims.Where(t => t.Partition == 0).Select(t => t.Through), Is.EqualTo(new long[] { 3, 5 }));
        Assert.That(await RetainedAsync(0), Is.EqualTo(new long[] { 6, 7, 8, 9 }));
        Assert.That(_log.Trims.Where(t => t.Partition == 1).Select(t => t.Through), Is.EqualTo(new long[] { 3, 7, 9 }));
        Assert.That(report.EntriesTrimmed, Is.EqualTo(26));
    }

    /// <summary>A trim that takes long is cut into smaller calls, and a fast one into larger ones.</summary>
    [TestCase(3000, new long[] { 99, 149, 174, 186, 192 })]
    [TestCase(750, new long[] { 99, 199, 299, 399, 499 })]
    [TestCase(10, new long[] { 99, 299, 699, 1199, 1699 })]
    public async Task The_pass_aims_at_trim_calls_of_about_a_second(int callMilliseconds, long[] firstCalls)
    {
        await UseLogAsync(new SteppedLog(500), entries: 2500);
        _log.OnTrim = () => _clock.Advance(TimeSpan.FromMilliseconds(callMilliseconds));

        await _gc.RunOnceAsync(Tree);

        Assert.That(_log.Trims.Where(t => t.Partition == 0).Select(t => t.Through).Take(5), Is.EqualTo(firstCalls));
        Assert.That(await RetainedAsync(0), Is.Empty);
    }

    [Test]
    public async Task A_provider_that_names_no_step_is_trimmed_in_one_call()
    {
        var report = await _gc.RunOnceAsync(Tree);

        Assert.That(_log.Trims, Is.EqualTo(new[] { (0, 9L), (1, 9L), (2, 9L) }));
        Assert.That(report.EntriesTrimmed, Is.EqualTo(30));
    }

    [Test]
    public async Task Entries_below_a_hole_are_counted_one_by_one()
    {
        await UseLogAsync(new Log(), offset => offset is not (2 or 3));
        _log.WhileScanning(0, () => Pin("new", 0, 5));

        var report = await _gc.RunOnceAsync(Tree);

        Assert.That(await RetainedAsync(0), Is.EqualTo(new long[] { 6, 7, 8, 9 }));
        Assert.That(report.EntriesTrimmed, Is.EqualTo(4 + 8 + 8));
    }

    /// <summary>A copy of a known pin under a key no current build writes does not stop trims for good.</summary>
    [Test]
    public async Task A_superseded_copy_of_a_known_pin_does_not_stop_the_trim()
    {
        var consumer = Consumer("known", 0);
        _legacyPins[consumer] = HybridLogicalClock.Zero;
        _legacyOffsets[consumer] = 2;

        await _gc.RunOnceAsync(Tree);

        Assert.That(await RetainedAsync(0), Is.Empty);
    }

    [Test]
    public async Task A_pin_grain_of_an_older_silo_is_read_in_full()
    {
        _oldPinGrain = true;
        _log.WhileScanning(1, () => Pin("new", 1, 4));

        await _gc.RunOnceAsync(Tree);

        Assert.That(await RetainedAsync(1), Is.EqualTo(new long[] { 5, 6, 7, 8, 9 }));
        Assert.That(await RetainedAsync(0), Is.Empty);
    }

    [Test]
    public async Task Pins_that_cannot_be_read_again_stop_the_trim()
    {
        _log.WhileScanning(1, () => _pinsUnreadable = true);

        var report = await _gc.RunOnceAsync(Tree);

        Assert.That(await RetainedAsync(1), Has.Count.EqualTo(10));
        Assert.That(await RetainedAsync(0), Is.Empty);
        Assert.That(report.EntriesTrimmed, Is.EqualTo(10));
    }

    /// <summary>In every pass a new shard appears before the last partition's turn, and has a position by the next one.</summary>
    [Test]
    public async Task A_tree_that_creates_a_shard_in_every_pass_gets_to_every_partition()
    {
        for (var pass = 0; pass < Partitions; pass++)
        {
            var shard = $"shard{pass}";
            _log.WhileScanningNth(2, () =>
            {
                for (var partition = 0; partition < Partitions; partition++)
                {
                    Pin(shard, partition, -1);
                }
            });
            await _gc.RunOnceAsync(Tree);
            for (var partition = 0; partition < Partitions; partition++)
            {
                Pin(shard, partition, 9);
            }
        }

        for (var partition = 0; partition < Partitions; partition++)
        {
            Assert.That(await RetainedAsync(partition), Is.Empty, $"partition {partition}");
        }
    }

    /// <summary>The age ceiling admits every entry, and still goes no further than a leaf that is stuck.</summary>
    [Test]
    public async Task Retention_trims_up_to_a_stuck_leaf_as_before()
    {
        await UseLogAsync(new Log(), retention: TimeSpan.FromDays(1));
        Pin("stuck", 1, 4);

        var report = await _gc.RunOnceAsync(Tree);

        Assert.That(await RetainedAsync(1), Is.EqualTo(new long[] { 5, 6, 7, 8, 9 }));
        Assert.That(report.EntriesTrimmed, Is.EqualTo(25));
    }

    /// <summary>A leaf without a position cannot tell that a record is missing, so the age ceiling does not overtake it (issue #4622).</summary>
    [Test]
    public async Task Retention_does_not_overtake_a_leaf_created_during_the_pass()
    {
        await UseLogAsync(new Log(), retention: TimeSpan.FromDays(1));
        _log.WhileScanning(1, () => Pin("new", 1, -1));

        await _gc.RunOnceAsync(Tree);

        Assert.That(await RetainedAsync(1), Has.Count.EqualTo(10));
        Assert.That(await RetainedAsync(2), Is.Empty);
    }

    /// <summary>No leaf of the tree has a position and the hold for that has used up its budget (issue #3300).</summary>
    [Test]
    public async Task A_used_up_durability_hold_trims_as_before()
    {
        await UseLogAsync(new Log(), holdCeilingBytes: 1);
        _pins.Clear();
        _offsets.Clear();

        var report = await _gc.RunOnceAsync(Tree);

        Assert.That(report.EntriesTrimmed, Is.EqualTo(30));
    }

    private static string Consumer(string leaf, int partition) => $"_lattice_materialiser_{Tree}_{leaf}_{partition}";

    private void Pin(string leaf, int partition, long offset)
    {
        _pins[Consumer(leaf, partition)] = HybridLogicalClock.Zero;
        _offsets[Consumer(leaf, partition)] = offset;
    }

    private async Task UseLogAsync(Log log, Func<long, bool>? holds = null, int entries = 10, TimeSpan? retention = null, long? holdCeilingBytes = null)
    {
        _log = log;
        _clock = new ManualTimeProvider(DateTimeOffset.UtcNow);
        for (var partition = 0; partition < Partitions; partition++)
        {
            foreach (var offset in Enumerable.Range(0, entries).Select(i => (long)i).Where(holds ?? (_ => true)))
            {
                await _log.AppendBatchAsync(Tree, partition, [Entry(offset)], CancellationToken.None);
            }

            Pin("known", partition, entries - 1);
        }

        var monitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        var options = new LatticeOptions { WalPartitions = Partitions, WalRetention = retention };
        if (holdCeilingBytes is { } ceiling)
        {
            options.WalDurabilityHoldCeilingBytes = ceiling;
        }

        monitor.CurrentValue.Returns(options);
        monitor.Get(Arg.Any<string>()).Returns(options);

        var current = PinGrain(_pins, _offsets);
        var legacy = PinGrain(_legacyPins, _legacyOffsets);
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<IWalMaterialiserPinGrain>(Arg.Any<string>())
            .Returns(call => call.ArgAt<string>(0) == Tree ? legacy : current);
        var services = new ServiceCollection().AddSingleton<IWalStorageProvider>(_log).AddSingleton(factory).BuildServiceProvider();

        var registry = new InMemoryWalCursorRegistry();
        // With a retention the consumers lag behind every entry, so only the age ceiling admits one.
        await registry.ReportCursorAsync(Tree, "shipper", new HybridLogicalClock { WallClockTicks = retention is null ? 10_000 : 1 });
        if (holdCeilingBytes is not null)
        {
            await registry.ReportCursorAsync(Tree, Consumer("known", 0), new HybridLogicalClock { WallClockTicks = 10_000 });
        }

        _gc = new LatticeWalGc(services, registry, monitor, _clock);
    }

    private IWalMaterialiserPinGrain PinGrain(Dictionary<string, HybridLogicalClock> pins, Dictionary<string, long> offsets)
    {
        var grain = Substitute.For<IWalMaterialiserPinGrain>();
        grain.GetPinsAsync().Returns(_ => Answer<IReadOnlyDictionary<string, HybridLogicalClock>>(() => new Dictionary<string, HybridLogicalClock>(pins)));
        grain.GetPinOffsetsAsync().Returns(_ => Answer<IReadOnlyDictionary<string, long>>(() => new Dictionary<string, long>(offsets)));
        grain.GetPinsBelowAsync(Arg.Any<int>(), Arg.Any<long>()).Returns(call => _oldPinGrain
            ? Task.FromException<IReadOnlyList<MaterialiserPinReport>>(new ArgumentException("unknown method"))
            : Answer(() => WalMaterialiserPinGrain.SelectPinsBelow(pins, offsets, call.ArgAt<int>(0), call.ArgAt<long>(1))));
        return grain;

        Task<T> Answer<T>(Func<T> read) =>
            _pinsUnreadable ? Task.FromException<T>(new TimeoutException("the pin store is gone")) : Task.FromResult(read());
    }

    private async Task<List<long>> RetainedAsync(int partition)
    {
        var offsets = new List<long>();
        await foreach (var entry in _log.Inner.ReadAsync(Tree, partition, -1, 100, CancellationToken.None))
        {
            offsets.Add(entry.Offset);
        }

        return offsets;
    }

    private static WalEntry Entry(long offset) => new()
    {
        Offset = offset,
        Mutation = new LatticeMutation
        {
            TreeId = Tree,
            Kind = MutationKind.Set,
            Key = $"k{offset}",
            Value = [1],
            Timestamp = new HybridLogicalClock { WallClockTicks = offset + 2 },
            OriginClusterId = "site",
        },
    };

    /// <summary>An in-memory log that runs an action at a chosen point of a pass.</summary>
    private class Log : IWalStorageProvider
    {
        private readonly IWalStorageProvider _inner = new InMemoryWalStorageProvider();
        private readonly HashSet<int> _scanned = [];
        private (int? Partition, int Nth, Action Do)? _whileScanning;
        private (int Partition, int Nth, Action Do)? _afterTrim;

        public IWalStorageProvider Inner => _inner;

        public List<(int Partition, long Through)> Trims { get; } = [];

        public Action? OnTrim { get; set; }

        public void WhileScanning(int partition, Action act) => _whileScanning = (partition, 0, act);

        /// <summary>While the <paramref name="nth"/> partition from now is scanned.</summary>
        public void WhileScanningNth(int nth, Action act)
        {
            _scanned.Clear();
            _whileScanning = (null, nth, act);
        }

        public void AfterTrim(int partition, int nth, Action act) => _afterTrim = (partition, nth, act);

        public IAsyncEnumerable<WalEntry> ReadAsync(string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries, CancellationToken cancellationToken)
        {
            _scanned.Add(shardIndex);
            if (_whileScanning is { } hook && (hook.Partition == shardIndex || hook.Partition is null && _scanned.Count == hook.Nth))
            {
                _whileScanning = null;
                hook.Do();
            }

            return _inner.ReadAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, cancellationToken);
        }

        public async Task TrimAsync(string treeId, int shardIndex, long throughOffsetInclusive, CancellationToken cancellationToken)
        {
            await _inner.TrimAsync(treeId, shardIndex, throughOffsetInclusive, cancellationToken);
            Trims.Add((shardIndex, throughOffsetInclusive));
            OnTrim?.Invoke();
            if (_afterTrim is { } hook && hook.Partition == shardIndex && Trims.Count(t => t.Partition == shardIndex) == hook.Nth)
            {
                _afterTrim = null;
                hook.Do();
            }
        }

        public Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken) =>
            _inner.AppendBatchAsync(treeId, shardIndex, entries, cancellationToken);

        public Task<long> GetHighestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken) =>
            _inner.GetHighestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task<long> GetRetainedByteSizeAsync(string treeId, int shardIndex, CancellationToken cancellationToken) =>
            _inner.GetRetainedByteSizeAsync(treeId, shardIndex, cancellationToken);

        public Task<long> GetLowestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken) =>
            _inner.GetLowestOffsetAsync(treeId, shardIndex, cancellationToken);
    }

    /// <summary>The same with a bound on what one trim call covers.</summary>
    private sealed class SteppedLog(int step) : Log, IWalStorageProvider
    {
        int IWalStorageProvider.TrimStepEntries => step;
    }
}
