using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Replication;
using Orleans.Lattice.Replication.Grains;
using Orleans.Runtime;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// Unit coverage of <see cref="LatticeSnapshotProvider"/>'s
/// causal-stable cut-point selection. The frontier source is the
/// <see cref="IWalCursorRegistry"/>'s causal-stable
/// meet when at least one consumer has reported a vector; otherwise
/// the producer's per-tree
/// <see cref="IReplicationHighWaterMarkGrain.GetVectorAsync"/> is
/// used as a strict-superset fallback.
/// </summary>
[TestFixture]
public class LatticeSnapshotProviderUnitTests
{
    private const string Tree = "snap-tree";

    private static (LatticeSnapshotProvider Provider, IGrainFactory Factory, IWalCursorRegistry Cursors, ILattice Lattice, IReplicationHighWaterMarkGrain Hwm) Create()
    {
        var factory = Substitute.For<IGrainFactory>();
        var cursors = Substitute.For<IWalCursorRegistry>();
        var lattice = Substitute.For<ILattice>();
        var hwm = HighWaterMarkTestGrains.Substitute();

        factory.GetGrain<ILattice>(Arg.Any<string>()).Returns(lattice);
        factory.GetGrain<IReplicationHighWaterMarkGrain>(Arg.Any<string>()).Returns(hwm);

        // An unregistered tree resolves to its own name, as the real registry
        // does; the export pins that id and re-checks it per pass (#5548).
        var registry = Substitute.For<ILatticeRegistry>();
        registry.ResolveAsync(Arg.Any<string>()).Returns(ci => Task.FromResult(ci.ArgAt<string>(0)));
        factory.GetGrain<ILatticeRegistry>(Arg.Any<string>()).Returns(registry);

        // Default: empty entry stream so frontier-only tests don't need
        // to wire EntriesAsync each time.
        lattice.EntriesAsync(
            Arg.Any<string?>(),
            Arg.Any<string?>(),
            Arg.Any<bool>(),
            Arg.Any<bool?>(),
            Arg.Any<CancellationToken>()).Returns(EmptyEntries());

        return (new LatticeSnapshotProvider(factory, cursors, TestOptions()), factory, cursors, lattice, hwm);
    }

    /// <summary>
    /// Returns an <see cref="IOptionsMonitor{TOptions}"/> wired to a
    /// fresh <see cref="LatticeReplicationOptions"/> for the snapshot
    /// provider's options read.
    /// </summary>
    internal static IOptionsMonitor<LatticeReplicationOptions> TestOptions(string clusterId = "site-test")
    {
        var options = new LatticeReplicationOptions
        {
            ClusterId = clusterId,
        };

        var monitor = Substitute.For<IOptionsMonitor<LatticeReplicationOptions>>();
        monitor.Get(Arg.Any<string>()).Returns(options);
        monitor.CurrentValue.Returns(options);
        return monitor;
    }

    private static async IAsyncEnumerable<KeyValuePair<string, byte[]>> EmptyEntries()
    {
        await Task.CompletedTask;
        yield break;
    }

    private static async IAsyncEnumerable<KeyValuePair<string, byte[]>> EntriesOf(params (string Key, byte[] Value)[] entries)
    {
        await Task.CompletedTask;
        foreach (var (key, value) in entries)
        {
            yield return new KeyValuePair<string, byte[]>(key, value);
        }
    }

    /// <summary>
    /// Yields the supplied entries and then throws
    /// <see cref="EnumerationAbortedException"/>, simulating the source
    /// grain async-enumerator being reclaimed mid-stream (idle expiry /
    /// silo failover / cold start) - the failure mode a long-running
    /// cross-cluster bootstrap export trips.
    /// </summary>
    private static async IAsyncEnumerable<KeyValuePair<string, byte[]>> AbortingEntries(params (string Key, byte[] Value)[] entries)
    {
        await Task.CompletedTask;
        foreach (var (key, value) in entries)
        {
            yield return new KeyValuePair<string, byte[]>(key, value);
        }

        throw new EnumerationAbortedException();
    }

    private static HybridLogicalClock Hlc(long ticks, int counter = 0) =>
        new() { WallClockTicks = ticks, Counter = counter };

    private static async Task<List<string>> ExportAndCaptureRegistryKeysAsync(int shardHighWater)
    {
        var (_, factory, cursors, _, _) = Create();
        var requested = new List<string>();
        factory.GetGrain<Orleans.Lattice.BPlusTree.ITxRegistryGrain>(Arg.Any<string>())
            .Returns(ci =>
            {
                requested.Add((string)ci[0]);
                return Substitute.For<Orleans.Lattice.BPlusTree.ITxRegistryGrain>();
            });
        var highWater = Substitute.For<Orleans.Lattice.BPlusTree.ITxRegistryHighWaterGrain>();
        highWater.GetShardHighWaterAsync().Returns(Task.FromResult(shardHighWater));
        factory.GetGrain<Orleans.Lattice.BPlusTree.ITxRegistryHighWaterGrain>(Tree).Returns(highWater);
        cursors.GetCausalStableAsync(Tree, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<VersionVector?>(new VersionVector()));

        var provider = new LatticeSnapshotProvider(factory, cursors, TestOptions());
        var snapshot = await provider.ExportAsync(Tree, HybridLogicalClock.Zero);
        await foreach (var _ in snapshot.Entries)
        {
        }

        return requested;
    }

    [Test]
    public async Task Entries_freeze_the_saga_decision_view_across_every_registry_shard_up_to_the_high_water()
    {
        var requested = await ExportAndCaptureRegistryKeysAsync(shardHighWater: 3);

        Assert.That(requested.Distinct().OrderBy(k => k, StringComparer.Ordinal),
            Is.EqualTo(new[] { $"_lattice_txshard_0_{Tree}", $"_lattice_txshard_1_{Tree}", $"_lattice_txshard_2_{Tree}", Tree }),
            "The export must union the decision view of every shard below the durable high-water plus the legacy registry, and nothing beyond it.");
    }

    [Test]
    public async Task Entries_read_only_the_legacy_registry_when_no_shard_has_written()
    {
        var requested = await ExportAndCaptureRegistryKeysAsync(shardHighWater: 0);

        Assert.That(requested.Distinct(), Is.EqualTo(new[] { Tree }));
    }

    [Test]
    public void Constructor_throws_when_grain_factory_is_null()
    {
        var cursors = Substitute.For<IWalCursorRegistry>();
        Assert.That(
            () => new LatticeSnapshotProvider(null!, cursors, TestOptions()),
            Throws.InstanceOf<ArgumentNullException>());
    }

    [Test]
    public void Constructor_throws_when_cursor_registry_is_null()
    {
        var factory = Substitute.For<IGrainFactory>();
        Assert.That(
            () => new LatticeSnapshotProvider(factory, null!, TestOptions()),
            Throws.InstanceOf<ArgumentNullException>());
    }

    [Test]
    public void Constructor_throws_when_options_is_null()
    {
        var factory = Substitute.For<IGrainFactory>();
        var cursors = Substitute.For<IWalCursorRegistry>();
        Assert.That(
            () => new LatticeSnapshotProvider(factory, cursors, null!),
            Throws.InstanceOf<ArgumentNullException>());
    }

    [Test]
    public async Task ExportAsync_uses_causal_stable_frontier_when_registry_returns_one()
    {
        var (provider, _, cursors, _, hwm) = Create();
        var causalStable = new VersionVector();
        causalStable.Tick("site-a");
        causalStable.Tick("site-b");
        cursors.GetCausalStableAsync(Tree, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<VersionVector?>(causalStable));

        var snapshot = await provider.ExportAsync(Tree, HybridLogicalClock.Zero);

        Assert.That(snapshot.CausalStableFrontier, Is.SameAs(causalStable));
        await hwm.DidNotReceive().GetVectorAsync(Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task ExportAsync_falls_back_to_local_vector_when_registry_returns_null()
    {
        var (provider, _, cursors, _, hwm) = Create();
        cursors.GetCausalStableAsync(Tree, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<VersionVector?>(null));
        var localVc = new VersionVector();
        localVc.Tick("site-a");
        hwm.GetVectorAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(localVc));

        var snapshot = await provider.ExportAsync(Tree, HybridLogicalClock.Zero);

        Assert.That(snapshot.CausalStableFrontier, Is.SameAs(localVc));
        await hwm.Received(1).GetVectorAsync(Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task ExportAsync_uses_supplied_tree_name_for_frontier_lookup()
    {
        var (provider, _, cursors, _, _) = Create();
        cursors.GetCausalStableAsync(Tree, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<VersionVector?>(new VersionVector()));

        var snapshot = await provider.ExportAsync(Tree, HybridLogicalClock.Zero);

        await cursors.Received(1).GetCausalStableAsync(Tree, Arg.Any<CancellationToken>());
        Assert.That(snapshot.TreeName, Is.EqualTo(Tree));
    }

    [Test]
    public async Task ExportAsync_returns_stream_with_supplied_as_of_hlc_and_tree_name()
    {
        var (provider, _, cursors, _, _) = Create();
        cursors.GetCausalStableAsync(Tree, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<VersionVector?>(new VersionVector()));
        var asOf = Hlc(123);

        var snapshot = await provider.ExportAsync(Tree, asOf);

        Assert.Multiple(() =>
        {
            Assert.That(snapshot.TreeName, Is.EqualTo(Tree));
            Assert.That(snapshot.AsOfHlc, Is.EqualTo(asOf));
        });
    }

    [Test]
    public async Task Entries_skips_keys_with_timestamp_strictly_greater_than_as_of_hlc()
    {
        var (provider, _, cursors, lattice, _) = Create();
        cursors.GetCausalStableAsync(Tree, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<VersionVector?>(new VersionVector()));
        lattice.EntriesAsync(
            Arg.Any<string?>(),
            Arg.Any<string?>(),
            Arg.Any<bool>(),
            Arg.Any<bool?>(),
            Arg.Any<CancellationToken>()).Returns(EntriesOf(
                ("a", new byte[] { 1 }),
                ("b", new byte[] { 2 })));
        lattice.GetWithVersionAsync("a", Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new VersionedValue { Value = new byte[] { 1 }, Version = Hlc(50) }));
        lattice.GetWithVersionAsync("b", Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new VersionedValue { Value = new byte[] { 2 }, Version = Hlc(150) }));

        var snapshot = await provider.ExportAsync(Tree, Hlc(100));
        var collected = new List<SnapshotEntry>();
        await foreach (var e in snapshot.Entries)
        {
            collected.Add(e);
        }

        Assert.That(collected, Has.Count.EqualTo(1));
        Assert.That(collected[0].Key, Is.EqualTo("a"));
    }

    [Test]
    public async Task Entries_yields_every_live_entry_when_as_of_hlc_is_zero()
    {
        var (provider, _, cursors, lattice, _) = Create();
        cursors.GetCausalStableAsync(Tree, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<VersionVector?>(new VersionVector()));
        lattice.EntriesAsync(
            Arg.Any<string?>(),
            Arg.Any<string?>(),
            Arg.Any<bool>(),
            Arg.Any<bool?>(),
            Arg.Any<CancellationToken>()).Returns(EntriesOf(
                ("a", new byte[] { 1 }),
                ("b", new byte[] { 2 })));
        lattice.GetWithVersionAsync("a", Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new VersionedValue { Value = new byte[] { 1 }, Version = Hlc(1) }));
        lattice.GetWithVersionAsync("b", Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new VersionedValue { Value = new byte[] { 2 }, Version = Hlc(int.MaxValue) }));

        var snapshot = await provider.ExportAsync(Tree, HybridLogicalClock.Zero);
        var collected = new List<SnapshotEntry>();
        await foreach (var e in snapshot.Entries)
        {
            collected.Add(e);
        }

        Assert.That(collected.Select(e => e.Key), Is.EqualTo(new[] { "a", "b" }));
    }

    [TestCase("deleted")]
    [TestCase("expired")]
    public async Task Entries_skips_keys_that_went_between_enumeration_and_version_read(string how)
    {
        var (row, collect) = ExportOfAKeyThatReadsAsAbsent();
        row(how == "deleted"
            ? new LwwEntry("ghost", LwwValue<byte[]>.Tombstone(Hlc(5)))
            : new LwwEntry("ghost", LwwValue<byte[]>.CreateWithExpiry([9], Hlc(5), 1)));

        Assert.That(await collect(), Is.Empty);
    }

    /// <summary>
    /// Issue #7103: the source does not say that the key is gone, so the export must not leave it out. A
    /// receiver would delete its row.
    /// </summary>
    [Test]
    public void Entries_refuses_a_key_that_reads_as_absent_while_its_leaf_holds_no_delete([Values] bool leafHasRow)
    {
        var (row, collect) = ExportOfAKeyThatReadsAsAbsent();
        row(leafHasRow ? new LwwEntry("ghost", LwwValue<byte[]>.Create([9], Hlc(5))) : null);

        Assert.That(async () => await collect(), Throws.TypeOf<LatticeSnapshotExportDeferredException>());
    }

    [Test]
    public async Task Entries_takes_a_key_that_reads_as_absent_only_once()
    {
        var (row, collect) = ExportOfAKeyThatReadsAsAbsent(isReadAgain: true);
        row(null);

        Assert.That((await collect()).Select(entry => (entry.Key, entry.Timestamp)), Is.EqualTo(new[] { ("ghost", Hlc(5)) }));
    }

    private static (Action<LwwEntry?> SetRow, Func<Task<List<SnapshotEntry>>> Collect) ExportOfAKeyThatReadsAsAbsent(bool isReadAgain = false)
    {
        var (provider, factory, cursors, lattice, _) = Create();
        cursors.GetCausalStableAsync(Tree, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<VersionVector?>(new VersionVector()));
        lattice.EntriesAsync(
            Arg.Any<string?>(),
            Arg.Any<string?>(),
            Arg.Any<bool>(),
            Arg.Any<bool?>(),
            Arg.Any<CancellationToken>()).Returns(EntriesOf(
                ("ghost", new byte[] { 9 })));
        var absent = Task.FromResult(new VersionedValue { Value = null, Version = HybridLogicalClock.Zero });
        lattice.GetWithVersionAsync("ghost", Arg.Any<CancellationToken>())
            .Returns(absent, isReadAgain ? Task.FromResult(new VersionedValue { Value = [9], Version = Hlc(5) }) : absent);
        var shard = Substitute.For<IShardRootGrain>();
        factory.GetGrain<IShardRootGrain>(Arg.Any<string>()).Returns(shard);
        return (row => shard.GetVisibleRawEntriesAsync(Arg.Any<List<string>>()).Returns([row]), CollectAsync);

        async Task<List<SnapshotEntry>> CollectAsync()
        {
            var collected = new List<SnapshotEntry>();
            await foreach (var entry in (await provider.ExportAsync(Tree, HybridLogicalClock.Zero)).Entries)
            {
                collected.Add(entry);
            }

            return collected;
        }
    }

    [Test]
    public async Task Entries_resumes_and_yields_all_when_source_enumerator_is_reclaimed_mid_stream()
    {
        // Regression for the cross-cluster bootstrap re-bootstrap loop:
        // the committed-projection pass must survive a mid-stream
        // EnumerationAbortedException from the source grain enumerator
        // (idle expiry over a slow/proxied cross-cluster export) by
        // transparently resuming, rather than aborting the whole
        // snapshot stream. ScanEntriesAsync re-opens the scan with the
        // successor of the last yielded key as the new lower bound.
        var (provider, _, cursors, lattice, _) = Create();
        cursors.GetCausalStableAsync(Tree, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<VersionVector?>(new VersionVector()));

        // First scan yields a, b then the enumerator is reclaimed; the
        // resilient resume re-opens the scan and yields the remaining c.
        lattice.EntriesAsync(
            Arg.Any<string?>(),
            Arg.Any<string?>(),
            Arg.Any<bool>(),
            Arg.Any<bool?>(),
            Arg.Any<CancellationToken>()).Returns(
                AbortingEntries(("a", new byte[] { 1 }), ("b", new byte[] { 2 })),
                EntriesOf(("c", new byte[] { 3 })));

        lattice.GetWithVersionAsync("a", Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new VersionedValue { Value = new byte[] { 1 }, Version = Hlc(1) }));
        lattice.GetWithVersionAsync("b", Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new VersionedValue { Value = new byte[] { 2 }, Version = Hlc(2) }));
        lattice.GetWithVersionAsync("c", Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new VersionedValue { Value = new byte[] { 3 }, Version = Hlc(3) }));

        var snapshot = await provider.ExportAsync(Tree, HybridLogicalClock.Zero);
        var collected = new List<SnapshotEntry>();
        await foreach (var e in snapshot.Entries)
        {
            collected.Add(e);
        }

        Assert.That(collected.Select(e => e.Key), Is.EqualTo(new[] { "a", "b", "c" }));
    }
}
