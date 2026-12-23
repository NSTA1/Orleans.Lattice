using System.Collections.Concurrent;
using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Regression tests for issue #1464: the durable retention-pin flush (both
/// barriers) routes through
/// <see cref="LeafCursorReporter.FlushDurableMaterialiserFrontierAsync"/> ->
/// the per-shard <see cref="IWalMaterialiserPinGrain.ReportManyAsync"/>, and
/// the birth seed through
/// <see cref="IWalMaterialiserPinGrain.SeedManyAsync"/>. During a
/// full-silo graceful shutdown the pin-store grain is itself deactivating and
/// the stopping silo refuses to create its activation, so that grain call is
/// rejected mid-teardown and (previously) swallowed - defeating the "fall off
/// the log" floor and reintroducing <c>LeafProjectionStaleException</c> on cold
/// restart. The reporter now falls back to writing the pins straight to the
/// identical durable grain-state slot, so the floor still advances to the final
/// frontier during teardown. A genuine (non-shutdown) transient fault must keep
/// the prior swallow-and-log behaviour (no direct-store write).
/// <para>
/// Extended for issue #3382: teardown has a <b>second</b> shape the original
/// predicate did not match. Once the grain type is withdrawn from the cluster
/// catalog, placement fails before any activation is attempted and Orleans
/// reports a plain <c>OrleansException</c> ("No active nodes are compatible with
/// grain ... Known nodes with grain type: none") that shares no type name or
/// message fragment with the activation-collection rejection above. The #1471
/// fallback was therefore silently skipped, the durable floor stayed behind the
/// true frontier, and WAL GC's trim scan stopped on <c>offset_floor</c> as its
/// only non-zero reason - retaining 4.56 GiB of WAL for 7.1 MiB of live data.
/// Both shapes must reach the fallback; the transient fault must still not.
/// </para>
/// </summary>
[TestFixture]
public sealed partial class LeafCursorReporterTeardownFallbackTests
{
    /// <summary>
    /// Clears the process-wide durable-pin pressure state (issue #2014) between
    /// tests. Without it a slow write measured by one test opens a shed window
    /// that could silently drop a later test's coalescible report.
    /// </summary>
    [SetUp]
    public void ResetPinPressure() => WalMaterialiserPinPressure.ResetForTests();
    private const string Tree = "tree-1464";
    private const string ConsumerA = "_lattice_materialiser_tree-1464_leaf-A";
    private const string ConsumerB = "_lattice_materialiser_tree-1464_leaf-B";

    private static HybridLogicalClock Hlc(long ticks, int counter = 0) =>
        new() { WallClockTicks = ticks, Counter = counter };

    private static GrainId PinGrainId(string grainKey) =>
        GrainId.Create("wal-materialiser-pin", grainKey);

    private static (LeafCursorReporter reporter, FakePinGrainStorage storage) Create(
        IWalMaterialiserPinGrain pin,
        SiloStopRoutingLatch? stopLatch = null)
    {
        var registry = Substitute.For<IWalCursorRegistry>();
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<IWalMaterialiserPinGrain>(Arg.Any<string>()).Returns(pin);
        var storage = new FakePinGrainStorage();
        var reporter = new LeafCursorReporter(
            registry,
            factory,
            options: null,
            logger: null,
            pinStorage: storage,
            pinGrainIdResolver: PinGrainId,
            stopLatch: stopLatch);
        return (reporter, storage);
    }

    private static IReadOnlyList<MaterialiserPinReport> Reports(params (string Consumer, HybridLogicalClock Frontier)[] pins)
    {
        var list = new List<MaterialiserPinReport>(pins.Length);
        foreach (var (consumer, frontier) in pins)
        {
            list.Add(new MaterialiserPinReport(consumer, frontier, -1));
        }
        return list;
    }

    [Test]
    public async Task Flush_on_shutdown_rejection_falls_back_to_direct_store()
    {
        var (reporter, storage) = Create(new RejectingPinGrain());

        var acknowledged = await reporter.FlushDurableMaterialiserFrontierAsync(
            Tree, Reports((ConsumerA, Hlc(100))), CancellationToken.None);

        Assert.That(storage.TryReadPin(Tree, ConsumerA, out var pinned), Is.True,
            "A pin-grain rejection during teardown must fall back to a direct durable-store write.");
        Assert.That(pinned, Is.EqualTo(Hlc(100)));
        Assert.That(acknowledged, Is.True,
            "issue #3643: the direct-store fallback landed the pin, so the flush is acknowledged.");
    }

    [Test]
    public async Task Seed_on_shutdown_rejection_falls_back_to_direct_store()
    {
        var (reporter, storage) = Create(new RejectingPinGrain());

        await reporter.SeedDurableMaterialiserBlockManyAsync(
            Tree, Reports((ConsumerA, HybridLogicalClock.Zero)), CancellationToken.None);

        Assert.That(storage.TryReadPin(Tree, ConsumerA, out var pinned), Is.True,
            "A rejected birth seed during teardown must also fall back to the direct durable-store write.");
        Assert.That(pinned, Is.EqualTo(HybridLogicalClock.Zero));
    }

    [Test]
    public async Task Flush_on_non_shutdown_fault_does_not_direct_store()
    {
        var (reporter, storage) = Create(new TransientFaultPinGrain());

        // Must not throw (swallow-and-log preserved) and must NOT write to the
        // direct store: a genuine transient fault re-flushes on the next
        // checkpoint through the grain, and a spurious direct-store on every
        // transient hiccup would bypass the grain's coalescing/debounce.
        var acknowledged = await reporter.FlushDurableMaterialiserFrontierAsync(
            Tree, Reports((ConsumerA, Hlc(100))), CancellationToken.None);

        Assert.That(storage.WriteCount, Is.EqualTo(0),
            "A non-shutdown transient fault must be swallowed, not routed to the direct-store fallback.");
        Assert.That(acknowledged, Is.False,
            "issue #3643: a swallowed fault landed nothing, so it must not be reported as acknowledged.");
    }

    [Test]
    public async Task DirectStore_fallback_merges_monotonic_max()
    {
        var (reporter, storage) = Create(new RejectingPinGrain());

        await reporter.FlushDurableMaterialiserFrontierAsync(
            Tree, Reports((ConsumerA, Hlc(200))), CancellationToken.None);
        // A lower later frontier must be coalesced (never rolls back).
        await reporter.FlushDurableMaterialiserFrontierAsync(
            Tree, Reports((ConsumerA, Hlc(50))), CancellationToken.None);
        // A higher frontier must advance.
        await reporter.FlushDurableMaterialiserFrontierAsync(
            Tree, Reports((ConsumerA, Hlc(300))), CancellationToken.None);

        Assert.That(storage.TryReadPin(Tree, ConsumerA, out var pinned), Is.True);
        Assert.That(pinned, Is.EqualTo(Hlc(300)),
            "The direct-store fallback must monotonic-max merge exactly like the pin grain.");
    }

    [Test]
    public async Task DirectStore_fallback_routes_by_the_width_recorded_on_bucket_zero()
    {
        // Issue #3576: the pin grain widens a shard's layout automatically once
        // its map outgrows the per-slot byte budget, so the configured bucket
        // count (one, here: options are null) no longer names the layout. A
        // teardown write must land in the slot the grain owns at the recorded
        // width and must never record a narrower width than the one persisted.
        const int recordedWidth = 32;
        var (reporter, storage) = Create(new RejectingPinGrain());
        storage.Put(
            WalMaterialiserPinRouting.BucketStateName(0),
            Tree,
            new WalMaterialiserPinState { PersistedBucketCount = recordedWidth });

        await reporter.FlushDurableMaterialiserFrontierAsync(
            Tree, Reports((ConsumerA, Hlc(100))), CancellationToken.None);

        var owning = storage.Slot(WalMaterialiserPinRouting.BucketStateName(ConsumerA, recordedWidth), Tree);
        Assert.Multiple(() =>
        {
            Assert.That(owning?.Pins[ConsumerA], Is.EqualTo(Hlc(100)),
                "the teardown pin must land in the consumer's slot at the recorded width");
            Assert.That(storage.Slot(WalMaterialiserPinState.StateName, Tree), Is.Null,
                "a split store must not be written through the legacy slot, which is what outgrew the provider limit");
            Assert.That(
                storage.Slot(WalMaterialiserPinRouting.BucketStateName(0), Tree)!.PersistedBucketCount,
                Is.EqualTo(recordedWidth),
                "the recorded width must never be lowered: a narrower stamp would hide the slots above it from the next activation");
        });
    }

    [Test]
    public async Task DirectStore_fallback_uses_the_legacy_slot_when_no_bucketed_width_is_recorded()
    {
        var (reporter, storage) = Create(new RejectingPinGrain());
        storage.Put(
            WalMaterialiserPinRouting.BucketStateName(0),
            Tree,
            new WalMaterialiserPinState { PersistedBucketCount = 1 });

        await reporter.FlushDurableMaterialiserFrontierAsync(
            Tree, Reports((ConsumerA, Hlc(100))), CancellationToken.None);

        Assert.That(storage.TryReadPin(Tree, ConsumerA, out var pinned), Is.True,
            "a width of one (narrowed back to legacy) routes to the legacy slot");
        Assert.That(pinned, Is.EqualTo(Hlc(100)));
    }

    [Test]
    public async Task DirectStore_fallback_serializes_concurrent_writes_to_same_shard()
    {
        var (reporter, storage) = Create(new RejectingPinGrain());

        // Many deactivating leaves routing to the same shard take the fallback
        // concurrently; the per-shard lock must serialize the read-modify-write
        // so every pin survives and the max wins (no lost update).
        var flushes = new List<Task>();
        for (var i = 1; i <= 20; i++)
        {
            var frontier = Hlc(i * 10);
            flushes.Add(reporter.FlushDurableMaterialiserFrontierAsync(
                Tree, Reports((ConsumerA, frontier), (ConsumerB, frontier)), CancellationToken.None));
        }
        await Task.WhenAll(flushes);

        Assert.Multiple(() =>
        {
            Assert.That(storage.TryReadPin(Tree, ConsumerA, out var a), Is.True);
            Assert.That(a, Is.EqualTo(Hlc(200)));
            Assert.That(storage.TryReadPin(Tree, ConsumerB, out var b), Is.True);
            Assert.That(b, Is.EqualTo(Hlc(200)));
        });
    }

    [Test]
    public async Task Flush_on_catalog_withdrawn_teardown_falls_back_to_direct_store()
    {
        var (reporter, storage) = Create(new CatalogWithdrawnPinGrain());

        await reporter.FlushDurableMaterialiserFrontierAsync(
            Tree, Reports((ConsumerA, Hlc(100))), CancellationToken.None);

        Assert.That(storage.TryReadPin(Tree, ConsumerA, out var pinned), Is.True,
            "Teardown that withdraws the pin grain type from the cluster catalog must also reach " +
            "the direct-store fallback: it is the same lost-floor outcome as the activation-collection " +
            "rejection, reported by Orleans through a different exception type and message (#3382).");
        Assert.That(pinned, Is.EqualTo(Hlc(100)));
    }

    [Test]
    public async Task Seed_on_catalog_withdrawn_teardown_falls_back_to_direct_store()
    {
        var (reporter, storage) = Create(new CatalogWithdrawnPinGrain());

        await reporter.SeedDurableMaterialiserBlockManyAsync(
            Tree, Reports((ConsumerA, HybridLogicalClock.Zero)), CancellationToken.None);

        Assert.That(storage.TryReadPin(Tree, ConsumerA, out var pinned), Is.True,
            "The birth seed's write-through barrier must survive catalog-withdrawal teardown too; " +
            "a leaf whose first real-frontier checkpoint lands at deactivation otherwise ends with " +
            "no durable floor at all.");
        Assert.That(pinned, Is.EqualTo(HybridLogicalClock.Zero));
    }

    [Test]
    public void Flush_without_pin_storage_swallows_rejection()
    {
        var registry = Substitute.For<IWalCursorRegistry>();
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<IWalMaterialiserPinGrain>(Arg.Any<string>()).Returns(new RejectingPinGrain());
        // No pinStorage: a host without the "lattice" durable provider degrades
        // to the prior swallow-and-log behaviour (no throw).
        var reporter = new LeafCursorReporter(registry, factory);

        Assert.That(
            async () => await reporter.FlushDurableMaterialiserFrontierAsync(
                Tree, Reports((ConsumerA, Hlc(100))), CancellationToken.None),
            Throws.Nothing);
    }

    /// <summary>
    /// Pin grain that rejects both pin-store entry points with an exception
    /// carrying the canonical Orleans activation-collection rejection message,
    /// simulating a durable-pin grain call issued during full-silo shutdown. A
    /// stopping silo refuses to create the activation for <em>any</em> call, so
    /// both the coalesced <see cref="ReportManyAsync"/> the retention flush uses
    /// and the write-through <see cref="SeedManyAsync"/> the birth seed uses are
    /// rejected.
    /// </summary>
    private sealed class RejectingPinGrain : PinGrainStub
    {
        public override Task ReportManyAsync(IReadOnlyList<MaterialiserPinReport> reports) => Reject();

        public override Task SeedManyAsync(IReadOnlyList<MaterialiserPinReport> reports) => Reject();

        private static Task Reject() =>
            throw new InvalidOperationException(
                "Unable to create local activation for grain wal-materialiser-pin. Rejecting now.");
    }

    /// <summary>
    /// Pin grain that fails both pin-store entry points with the <em>second</em>
    /// teardown shape (issue #3382): the grain type has already been withdrawn
    /// from the cluster catalog, so Orleans fails placement outright with a plain
    /// <c>OrleansException</c> before any activation is attempted. The message is
    /// reproduced verbatim from a RepoContext container shutdown, which logged
    /// 85,878 of these for <c>walmaterialiserpin</c> in a single window while the
    /// reporter swallowed every one. It shares no marker with the
    /// activation-collection shape <see cref="RejectingPinGrain"/> models - which
    /// is exactly why a predicate written only against that shape stopped firing.
    /// </summary>
    private sealed class CatalogWithdrawnPinGrain : PinGrainStub
    {
        public override Task ReportManyAsync(IReadOnlyList<MaterialiserPinReport> reports) => Withdraw();

        public override Task SeedManyAsync(IReadOnlyList<MaterialiserPinReport> reports) => Withdraw();

        private static Task Withdraw() =>
            throw new InvalidOperationException(
                "No active nodes are compatible with grain walmaterialiserpin and interface " +
                "ol.wpi version 0. Known nodes with grain type: none. All known nodes compatible " +
                "with interface version: none");
    }

    /// <summary>
    /// Pin grain that fails both pin-store entry points with a generic transient
    /// fault (not a shutdown rejection), which must be swallowed rather than
    /// routed to the direct-store fallback.
    /// </summary>
    private sealed class TransientFaultPinGrain : PinGrainStub
    {
        public override Task ReportManyAsync(IReadOnlyList<MaterialiserPinReport> reports) => Fault();

        public override Task SeedManyAsync(IReadOnlyList<MaterialiserPinReport> reports) => Fault();

        private static Task Fault() => throw new TimeoutException("Durable pin store timed out.");
    }

    private abstract class PinGrainStub : IWalMaterialiserPinGrain
    {
        public Task ReportAsync(string consumerId, HybridLogicalClock frontier) => Task.CompletedTask;
        public virtual Task ReportManyAsync(IReadOnlyList<MaterialiserPinReport> reports) => Task.CompletedTask;
        public virtual Task SeedManyAsync(IReadOnlyList<MaterialiserPinReport> reports) => Task.CompletedTask;
        public Task<IReadOnlyDictionary<string, HybridLogicalClock>> GetPinsAsync() =>
            Task.FromResult<IReadOnlyDictionary<string, HybridLogicalClock>>(
                new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal));
        public Task RaiseOverrideHoldsAsync(IReadOnlyList<string> consumerIds) => Task.CompletedTask;
        public Task<IReadOnlyCollection<string>> GetOverrideHoldsAsync() =>
            Task.FromResult<IReadOnlyCollection<string>>(Array.Empty<string>());
        public Task<IReadOnlyList<MaterialiserPinReport>> GetPinsBelowAsync(int partition, long offset) =>
            Task.FromResult<IReadOnlyList<MaterialiserPinReport>>([]);

        public Task<IReadOnlyDictionary<string, long>> GetPinOffsetsAsync() =>
            Task.FromResult<IReadOnlyDictionary<string, long>>(
                new Dictionary<string, long>(StringComparer.Ordinal));
        public Task RemoveAsync(string consumerId) => Task.CompletedTask;
        public Task<WalMaterialiserPinToken> GetRetirementTokenAsync() => throw new NotSupportedException();
        public Task<bool> RemoveIfUnmergedSinceAsync(string consumerId, WalMaterialiserPinToken token) => throw new NotSupportedException();
        public Task ClearAsync() => Task.CompletedTask;
    }

    /// <summary>
    /// Minimal in-memory <see cref="IGrainStorage"/> keyed by
    /// <c>{stateName}/{grainId}</c>, standing in for the durable "lattice"
    /// provider the direct-store fallback writes through.
    /// </summary>
    private sealed class FakePinGrainStorage : IGrainStorage
    {
        private readonly ConcurrentDictionary<string, WalMaterialiserPinState> _store =
            new(StringComparer.Ordinal);

        public int WriteCount;

        public bool TryReadPin(string treeName, string consumerId, out HybridLogicalClock frontier)
        {
            var key = MakeKey(WalMaterialiserPinState.StateName, PinGrainId(treeName));
            if (_store.TryGetValue(key, out var state) &&
                state.Pins.TryGetValue(consumerId, out frontier))
            {
                return true;
            }
            frontier = HybridLogicalClock.Zero;
            return false;
        }

        public void Put(string stateName, string treeName, WalMaterialiserPinState state) =>
            _store[MakeKey(stateName, PinGrainId(treeName))] = Clone(state);

        public WalMaterialiserPinState? Slot(string stateName, string treeName) =>
            _store.TryGetValue(MakeKey(stateName, PinGrainId(treeName)), out var state) ? Clone(state) : null;
        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            var key = MakeKey(stateName, grainId);
            if (_store.TryGetValue(key, out var state))
            {
                // Return a defensive copy so the reporter's in-place merge cannot
                // mutate the stored instance except through WriteStateAsync.
                grainState.State = (T)(object)Clone(state);
                grainState.RecordExists = true;
            }
            else
            {
                grainState.RecordExists = false;
            }
            return Task.CompletedTask;
        }

        public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            Interlocked.Increment(ref WriteCount);
            _store[MakeKey(stateName, grainId)] = Clone((WalMaterialiserPinState)(object)grainState.State!);
            grainState.RecordExists = true;
            return Task.CompletedTask;
        }

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            _store.TryRemove(MakeKey(stateName, grainId), out _);
            grainState.RecordExists = false;
            return Task.CompletedTask;
        }

        private static WalMaterialiserPinState Clone(WalMaterialiserPinState source) =>
            new()
            {
                Pins = new Dictionary<string, HybridLogicalClock>(source.Pins, StringComparer.Ordinal),
                Offsets = new Dictionary<string, long>(source.Offsets, StringComparer.Ordinal),
                PersistedBucketCount = source.PersistedBucketCount,
            };

        private static string MakeKey(string stateName, GrainId grainId) => $"{stateName}/{grainId}";
    }
}
