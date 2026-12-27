using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Lattice.Views;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Grain-level coverage for the best-effort write-ahead-log fallback of
/// <see cref="LatticeGrain.ScanEntryHistoryAsync"/> - the path taken when a tree
/// has not opted into a durable history view. Drives the grain directly with a
/// <see cref="FakeCommitLogReader"/> so the offset-ordered window, the honest
/// truncation report at the garbage-collection trim point, the per-mutation kind
/// mapping, and continuation paging are all asserted deterministically without a
/// real per-shard WAL.
/// </summary>
[TestFixture]
public sealed partial class LatticeGrainHistoryWalFallbackTests
{
    private const string TreeId = "hist-wal-fallback";

    private static LatticeGrain CreateGrain(IServiceProvider services, HistoryRetentionMode? retention = null)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("lattice", TreeId));

        var grainFactory = Substitute.For<IGrainFactory>();
        var optionsMonitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        optionsMonitor.Get(Arg.Any<string>()).Returns(new LatticeOptions { WalPartitions = 1 });

        var registry = Substitute.For<ILatticeRegistry>();
        grainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        registry.ResolveAsync(Arg.Any<string>()).Returns(c => Task.FromResult(c.Arg<string>()));
        registry.GetShardMapAsync(Arg.Any<string>()).Returns(Task.FromResult<ShardMap?>(null));
        registry.RouteEntriesThroughAliasAndMapStubs(_ => new TreeRegistryEntry
            {
                MaxLeafKeys = 128,
                MaxInternalChildren = 128,
                ShardCount = 1,
                HistoryRetentionMode = retention,
            });

        var optionsResolver = TestOptionsResolver.ForFactory(grainFactory, new LatticeOptions { WalPartitions = 1 });
        return new LatticeGrain(
            context, grainFactory, optionsMonitor, optionsResolver, services, NullLogger<LatticeGrain>.Instance);
    }

    private static IServiceProvider ServicesWith(ICommitLogReader? reader)
    {
        var services = Substitute.For<IServiceProvider>();
        // No IViewCatalog -> no history view -> the read path falls back to the WAL.
        services.GetService(typeof(IViewCatalog)).Returns(null);
        services.GetService(typeof(ICommitLogReader)).Returns(reader);
        return services;
    }

    private static LatticeMutation Set(string key, byte[] value, long wall, string? origin = null) => new()
    {
        TreeId = TreeId,
        Kind = MutationKind.Set,
        Key = key,
        Value = value,
        Timestamp = new HybridLogicalClock { WallClockTicks = wall },
        OriginClusterId = origin,
    };

    private static LatticeMutation CrdtDelta(string key, byte[] delta, long wall) => new()
    {
        TreeId = TreeId,
        Kind = MutationKind.Set,
        Key = key,
        Delta = delta,
        Mode = LatticeMergeMode.PnCounter,
        Timestamp = new HybridLogicalClock { WallClockTicks = wall },
    };

    private static LatticeMutation Delete(string key, long wall) => new()
    {
        TreeId = TreeId,
        Kind = MutationKind.Delete,
        Key = key,
        IsTombstone = true,
        Timestamp = new HybridLogicalClock { WallClockTicks = wall },
    };

    [Test]
    public async Task ScanEntryHistoryAsync_with_no_reader_registered_returns_empty_none_page()
    {
        var grain = CreateGrain(ServicesWith(reader: null));

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 100, null);

        Assert.Multiple(() =>
        {
            Assert.That(page.Source, Is.EqualTo(EntryHistorySource.None));
            Assert.That(page.Revisions, Is.Empty);
            Assert.That(page.Truncated, Is.False);
            Assert.That(page.Continuation, Is.Null);
        });
    }

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_returns_only_the_keys_revisions_in_offset_order()
    {
        var reader = new FakeCommitLogReader();
        reader.Append(TreeId, 0, Set("k", new byte[] { 1 }, 10));
        reader.Append(TreeId, 0, Set("other", new byte[] { 9 }, 11));
        reader.Append(TreeId, 0, Set("k", new byte[] { 2 }, 12));
        var grain = CreateGrain(ServicesWith(reader));

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 100, null);

        Assert.Multiple(() =>
        {
            Assert.That(page.Source, Is.EqualTo(EntryHistorySource.WalWindow));
            Assert.That(page.Revisions, Has.Count.EqualTo(2));
            Assert.That(page.Revisions[0].Hlc.WallClockTicks, Is.EqualTo(10));
            Assert.That(page.Revisions[1].Hlc.WallClockTicks, Is.EqualTo(12));
            Assert.That(page.Revisions.All(r => r.SourceKey == "k"), Is.True);
            Assert.That(page.Truncated, Is.False, "nothing trimmed, so the window is the full history");
        });
    }

    /// <summary>The batch's change is a revision already (issue #7031).</summary>
    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_shows_no_revision_for_the_row_a_batchs_commit_has_left([Values] bool reverse)
    {
        var reader = new FakeCommitLogReader();
        reader.Append(TreeId, 0, CrdtDelta("k", [1], 10));
        reader.Append(TreeId, 0, Set("k", [2], 12) with { KnowsDeletes = true, BuildsOnDelete = new HybridLogicalClock { WallClockTicks = 11 } });
        var grain = CreateGrain(ServicesWith(reader));

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 100, null, reverse);

        Assert.That(page.Revisions.Select(static revision => revision.Hlc.WallClockTicks), Is.EqualTo(new long[] { 10 }));
    }

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_reports_truncation_after_trim()
    {
        var reader = new FakeCommitLogReader();
        reader.Append(TreeId, 0, Set("k", new byte[] { 1 }, 10));
        reader.Append(TreeId, 0, Set("k", new byte[] { 2 }, 20));
        reader.Append(TreeId, 0, Set("k", new byte[] { 3 }, 30));
        reader.Append(TreeId, 0, Set("k", new byte[] { 4 }, 40));
        // Garbage collection has trimmed offsets [0, 2): the oldest readable entry
        // is now offset 2 (wall 30), so a partial window must be flagged.
        reader.TrimBefore(TreeId, 0, 2);
        var grain = CreateGrain(ServicesWith(reader));

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 100, null);

        Assert.Multiple(() =>
        {
            Assert.That(page.Truncated, Is.True);
            Assert.That(page.EarliestAvailable.WallClockTicks, Is.EqualTo(30),
                "earliest available is the oldest still-readable entry");
            Assert.That(page.Revisions, Has.Count.EqualTo(2));
            Assert.That(page.Revisions[0].Hlc.WallClockTicks, Is.EqualTo(30));
            Assert.That(page.Revisions[1].Hlc.WallClockTicks, Is.EqualTo(40));
        });
    }

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_maps_delete_and_crdt_delta_kinds()
    {
        var reader = new FakeCommitLogReader();
        reader.Append(TreeId, 0, Set("k", new byte[] { 1 }, 10));
        reader.Append(TreeId, 0, CrdtDelta("k", new byte[] { 7, 7 }, 20));
        reader.Append(TreeId, 0, Delete("k", 30));
        var grain = CreateGrain(ServicesWith(reader));

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 100, null);

        Assert.Multiple(() =>
        {
            Assert.That(page.Revisions, Has.Count.EqualTo(3));
            Assert.That(page.Revisions[0].Kind, Is.EqualTo(HistoryRowKind.Set));
            // The tree carries no explicit retention policy, so the MetadataOnly
            // default applies: the revision keeps its length and content hash but
            // not the value bytes.
            Assert.That(page.Revisions[0].ValuePreview, Is.Null);
            Assert.That(page.Revisions[0].ValueLength, Is.EqualTo(1));
            Assert.That(page.Revisions[0].ValueHash, Is.Not.EqualTo(0));
            Assert.That(page.Revisions[1].Kind, Is.EqualTo(HistoryRowKind.CrdtDelta));
            Assert.That(page.Revisions[1].Delta, Is.EqualTo(new byte[] { 7, 7 }));
            Assert.That(page.Revisions[1].Mode, Is.EqualTo(LatticeMergeMode.PnCounter));
            Assert.That(page.Revisions[2].Kind, Is.EqualTo(HistoryRowKind.Delete));
        });
    }

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_retains_value_bytes_under_FullValue()
    {
        var reader = new FakeCommitLogReader();
        reader.Append(TreeId, 0, Set("k", new byte[] { 1, 2, 3 }, 10));
        var grain = CreateGrain(ServicesWith(reader), HistoryRetentionMode.FullValue);

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 100, null);

        Assert.Multiple(() =>
        {
            Assert.That(page.Revisions, Has.Count.EqualTo(1));
            Assert.That(page.Revisions[0].ValuePreview, Is.EqualTo(new byte[] { 1, 2, 3 }));
            Assert.That(page.Revisions[0].RetentionShape, Is.EqualTo(HistoryRetentionMode.FullValue));
        });
    }

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_strips_value_bytes_under_MetadataOnly()
    {
        var reader = new FakeCommitLogReader();
        reader.Append(TreeId, 0, Set("k", new byte[] { 1, 2, 3 }, 10));
        var grain = CreateGrain(ServicesWith(reader), HistoryRetentionMode.MetadataOnly);

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 100, null);

        Assert.Multiple(() =>
        {
            Assert.That(page.Revisions, Has.Count.EqualTo(1));
            Assert.That(page.Revisions[0].ValuePreview, Is.Null);
            Assert.That(page.Revisions[0].ValueLength, Is.EqualTo(3));
            Assert.That(page.Revisions[0].ValueHash, Is.Not.EqualTo(0));
            Assert.That(page.Revisions[0].RetentionShape, Is.EqualTo(HistoryRetentionMode.MetadataOnly));
        });
    }

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_continuation_page_reports_the_trim_point_floor()
    {
        var reader = new FakeCommitLogReader();
        reader.Append(TreeId, 0, Set("k", new byte[] { 1 }, 10));
        reader.Append(TreeId, 0, Set("k", new byte[] { 2 }, 20));
        reader.Append(TreeId, 0, Set("k", new byte[] { 3 }, 30));
        reader.Append(TreeId, 0, Set("k", new byte[] { 4 }, 40));
        reader.Append(TreeId, 0, Set("k", new byte[] { 5 }, 50));
        // Offsets [0, 2) are trimmed: the oldest still-readable entry is wall 30.
        reader.TrimBefore(TreeId, 0, 2);
        var grain = CreateGrain(ServicesWith(reader));

        var first = await grain.ScanEntryHistoryAsync("k", null, null, 1, null);
        var second = await grain.ScanEntryHistoryAsync("k", null, null, 1, first.Continuation);

        Assert.Multiple(() =>
        {
            Assert.That(first.EarliestAvailable.WallClockTicks, Is.EqualTo(30));
            Assert.That(second.Revisions.Select(r => r.Hlc.WallClockTicks), Is.EqualTo(new long[] { 40 }));
            Assert.That(second.Truncated, Is.True);
            Assert.That(second.EarliestAvailable.WallClockTicks, Is.EqualTo(30),
                "a continuation page resumes past the trim point, but history was trimmed at the oldest readable entry, not at this page's first entry");
        });
    }

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_empty_continuation_page_still_reports_the_trim_point_floor()
    {
        var reader = new FakeCommitLogReader();
        reader.Append(TreeId, 0, Set("k", new byte[] { 1 }, 10));
        reader.Append(TreeId, 0, Set("k", new byte[] { 2 }, 20));
        reader.Append(TreeId, 0, Set("k", new byte[] { 3 }, 30));
        reader.TrimBefore(TreeId, 0, 1);
        var grain = CreateGrain(ServicesWith(reader));

        // The first page fills its limit on the last retained entry, so the
        // continuation page that follows reads nothing at all.
        var first = await grain.ScanEntryHistoryAsync("k", null, null, 2, null);
        var second = await grain.ScanEntryHistoryAsync("k", null, null, 2, first.Continuation);

        Assert.Multiple(() =>
        {
            Assert.That(first.Continuation, Is.Not.Null);
            Assert.That(second.Revisions, Is.Empty);
            Assert.That(second.Truncated, Is.True);
            Assert.That(second.EarliestAvailable.WallClockTicks, Is.EqualTo(20),
                "a truncated page must name the trim point even when it returns no revisions");
        });
    }

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_pages_through_continuation()
    {
        var reader = new FakeCommitLogReader();
        for (var i = 0; i < 5; i++)
        {
            reader.Append(TreeId, 0, Set("k", new byte[] { (byte)i }, 10 + i));
        }

        var grain = CreateGrain(ServicesWith(reader));

        var collected = new List<long>();
        string? continuation = null;
        for (var guard = 0; guard < 10; guard++)
        {
            var page = await grain.ScanEntryHistoryAsync("k", null, null, 2, continuation);
            collected.AddRange(page.Revisions.Select(r => r.Hlc.WallClockTicks));
            continuation = page.Continuation;
            if (continuation is null)
            {
                break;
            }
        }

        Assert.That(collected, Is.EqualTo(new long[] { 10, 11, 12, 13, 14 }));
    }

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_reports_a_revision_once_when_copies_replay_it()
    {
        // A resize copy, a reshard migration and a split redistribution each append
        // the entry again under its author's clock; the sample showed four rows.
        var reader = new FakeCommitLogReader();
        reader.Append(TreeId, 0, Set("k", new byte[29], 10, origin: "east"));
        reader.Append(TreeId, 0, Set("k", new byte[29], 10, origin: "east") with { IsMerge = true });
        reader.Append(TreeId, 0, Set("k", new byte[29], 10, origin: "east") with { IsMerge = true });
        reader.Append(TreeId, 0, Set("k", new byte[29], 10, origin: "east") with { IsMerge = true });
        var grain = CreateGrain(ServicesWith(reader));

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 100, null);

        Assert.That(page.Revisions.Select(r => r.Hlc.WallClockTicks).ToList(), Is.EqualTo(new long[] { 10 }));
    }

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_collapses_a_tombstone_reap_into_the_delete_it_reaps()
    {
        var reader = new FakeCommitLogReader();
        reader.Append(TreeId, 0, Set("k", new byte[] { 1 }, 10));
        reader.Append(TreeId, 0, Delete("k", 20));
        reader.Append(TreeId, 0, Delete("k", 20) with
        {
            Kind = MutationKind.Tombstone,
            IsMerge = true,
            Category = MutationCategory.Maintenance,
        });
        var grain = CreateGrain(ServicesWith(reader));

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 100, null);

        Assert.That(page.Revisions.Select(r => r.Kind).ToList(), Is.EqualTo(new[] { HistoryRowKind.Set, HistoryRowKind.Delete }));
    }

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_does_not_report_a_replay_of_an_earlier_page()
    {
        var reader = new FakeCommitLogReader();
        reader.Append(TreeId, 0, Set("k", new byte[] { 1 }, 10));
        reader.Append(TreeId, 0, Set("k", new byte[] { 2 }, 20));
        reader.Append(TreeId, 0, Set("k", new byte[] { 1 }, 10) with { IsMerge = true });
        reader.Append(TreeId, 0, Set("k", new byte[] { 3 }, 30));
        var grain = CreateGrain(ServicesWith(reader));

        var collected = new List<long>();
        string? continuation = null;
        for (var guard = 0; guard < 10; guard++)
        {
            var page = await grain.ScanEntryHistoryAsync("k", null, null, 1, continuation);
            collected.AddRange(page.Revisions.Select(r => r.Hlc.WallClockTicks));
            continuation = page.Continuation;
            if (continuation is null)
            {
                break;
            }
        }

        Assert.That(collected, Is.EqualTo(new long[] { 10, 20, 30 }));
    }

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_reports_every_write_at_its_own_clock_whatever_it_is_marked()
    {
        // Collapsing is by clock alone, so no record's own marking can hide a
        // write: a merge or maintenance record at a new clock is still a revision.
        var reader = new FakeCommitLogReader();
        reader.Append(TreeId, 0, Set("k", new byte[] { 1 }, 10, origin: "east"));
        reader.Append(TreeId, 0, Set("k", new byte[] { 2 }, 11, origin: "west") with { IsMerge = true });
        reader.Append(TreeId, 0, Set("k", new byte[] { 3 }, 12) with { Category = MutationCategory.Maintenance });
        var grain = CreateGrain(ServicesWith(reader));

        var page = await grain.ScanEntryHistoryAsync("k", null, null, 100, null);

        Assert.That(page.Revisions.Select(r => r.Hlc.WallClockTicks), Is.EqualTo(new long[] { 10, 11, 12 }));
    }

    [Test]
    public async Task ScanEntryHistoryAsync_wal_fallback_honours_hlc_bounds()
    {
        var reader = new FakeCommitLogReader();
        for (var i = 0; i < 5; i++)
        {
            reader.Append(TreeId, 0, Set("k", new byte[] { (byte)i }, 10 + i));
        }

        var grain = CreateGrain(ServicesWith(reader));

        var page = await grain.ScanEntryHistoryAsync(
            "k",
            new HybridLogicalClock { WallClockTicks = 11 },
            new HybridLogicalClock { WallClockTicks = 13 },
            100,
            null);

        Assert.That(page.Revisions.Select(r => r.Hlc.WallClockTicks), Is.EqualTo(new long[] { 11, 12, 13 }));
    }

    [Test]
    public void ScanEntryHistoryAsync_rejects_null_key()
    {
        var grain = CreateGrain(ServicesWith(reader: null));
        Assert.That(
            async () => await grain.ScanEntryHistoryAsync(null!, null, null, 10, null),
            Throws.TypeOf<ArgumentNullException>());
    }

    [Test]
    public void ScanEntryHistoryAsync_rejects_nonpositive_limit()
    {
        var grain = CreateGrain(ServicesWith(reader: null));
        Assert.That(
            async () => await grain.ScanEntryHistoryAsync("k", null, null, 0, null),
            Throws.TypeOf<ArgumentOutOfRangeException>());
    }

    [Test]
    public void ScanEntryHistoryAsync_rejects_reserved_system_tree_id()
    {
        var grain = CreateGrainForId(LatticeConstants.RegistryTreeId);
        Assert.That(
            async () => await grain.ScanEntryHistoryAsync("k", null, null, 10, null),
            Throws.TypeOf<LatticeReservedTreeNamespaceException>());
    }

    private static LatticeGrain CreateGrainForId(string treeId)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("lattice", treeId));
        var grainFactory = Substitute.For<IGrainFactory>();
        var optionsMonitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        optionsMonitor.Get(Arg.Any<string>()).Returns(new LatticeOptions());
        var optionsResolver = TestOptionsResolver.ForFactory(grainFactory);
        var services = Substitute.For<IServiceProvider>();
        return new LatticeGrain(
            context, grainFactory, optionsMonitor, optionsResolver, services, NullLogger<LatticeGrain>.Instance);
    }
}
