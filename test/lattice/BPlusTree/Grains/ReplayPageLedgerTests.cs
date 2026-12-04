using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Detectors for the process-wide replay page ledger (issue #5877): eviction
/// across rings, pages reclaimed before any leaf is shed, the demand table's
/// lease and bound, and the snapshot a serve projects from surviving an
/// eviction.
/// </summary>
[TestFixture]
public sealed class ReplayPageLedgerTests
{
    private const string Tree = "ledger-tree";

    private static ReplayPage Page(long fromExclusive, int count, long incarnation = 0, int valueBytes = 100)
    {
        var entries = new CommitLogSliceEntry[count];
        for (var i = 0; i < count; i++)
        {
            var offset = fromExclusive + 1 + i;
            entries[i] = new CommitLogSliceEntry(offset, new LatticeMutation
            {
                TreeId = Tree,
                Kind = MutationKind.Set,
                Key = $"k{offset:D6}",
                Value = new byte[valueBytes],
            });
        }

        return new ReplayPage(fromExclusive, entries, incarnation);
    }

    private static ReplayPageRing Ring(LeafResidentWorkingSet workingSet)
    {
        var ring = new ReplayPageRing(workingSet.Pages);
        ring.Reset(0);
        return ring;
    }

    [Test]
    public void Heap_pressure_halves_the_cached_pages_once_per_step_and_relief_doubles_the_cap_back()
    {
        // Issue #6166: pages give way to heap pressure, at most once per step, never below
        // the floor, and come back geometrically once the heap is not pressured.
        const long MiB = 1024 * 1024;
        var size = ReplayPageRing.EstimateBytes(Page(-1, 10, valueBytes: 64 * 1024));
        var pagesNeeded = (int)(4 * ReplayPageLedger.MinPressureCapBytes / size) + 1;
        var workingSet = new LeafResidentWorkingSet(64L * 1024 * MiB);
        var ring = Ring(workingSet);
        for (var i = 0; i < pagesNeeded; i++)
            Assert.That(ring.TryInsert(Page(i * 10 - 1, 10, valueBytes: 64 * 1024), ring.Epoch), Is.True);
        var before = workingSet.Pages.Bytes;
        var step = ReplayPageLedger.PressureStepTicks;

        workingSet.Pages.YieldToHeapPressure(10 * step);
        var halved = workingSet.Pages.Bytes;
        workingSet.Pages.YieldToHeapPressure(10 * step + 1);

        Assert.Multiple(() =>
        {
            Assert.That(before, Is.GreaterThan(4 * ReplayPageLedger.MinPressureCapBytes), "precondition: the cache is well above the floor");
            Assert.That(halved, Is.LessThanOrEqualTo(before / 2), "pressure evicted half the cached pages");
            Assert.That(workingSet.Pages.Bytes, Is.EqualTo(halved), "a second reading within the step evicts nothing more");
            Assert.That(ring.TryInsert(Page(pagesNeeded * 10 - 1, 10, valueBytes: 64 * 1024), ring.Epoch) || workingSet.Pages.Bytes <= workingSet.Pages.PressureCap,
                Is.True, "admission stays within the pressure cap");
        });

        var capped = workingSet.Pages.PressureCap;
        workingSet.Pages.RecoverFromHeapPressure(10 * step + 2);
        Assert.That(workingSet.Pages.PressureCap, Is.EqualTo(capped), "relief within the step moves nothing");
        workingSet.Pages.RecoverFromHeapPressure(12 * step);
        Assert.That(workingSet.Pages.PressureCap, Is.EqualTo(2 * capped), "relief doubles the cap");
        for (var i = 0; i < 64 && workingSet.Pages.PressureCap != long.MaxValue; i++)
            workingSet.Pages.RecoverFromHeapPressure((14 + 2 * i) * step);
        Assert.That(workingSet.Pages.PressureCap, Is.EqualTo(long.MaxValue), "sustained relief lifts the cap");
    }

    [Test]
    public void An_idle_ring_with_no_readers_releases_every_page()
    {
        // Issue #6150: a finished replay wave must not hold its pages for as long as
        // the coordinator stays active.
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        var ring = Ring(workingSet);
        for (var i = 0; i < 4; i++)
            Assert.That(ring.TryInsert(Page(i * 10 - 1, 10), ring.Epoch), Is.True);
        var used = ring.LastUsedAt;

        var early = ring.ReleaseIfIdle(used + 99, idleTicks: 100, abandonTicks: 1000);
        var released = ring.ReleaseIfIdle(used + 100, idleTicks: 100, abandonTicks: 1000);

        Assert.Multiple(() =>
        {
            Assert.That(early, Is.Zero, "nothing is released before the idle window elapses");
            Assert.That(released, Is.GreaterThan(0));
            Assert.That(ring.Pages, Is.Empty);
            Assert.That(ring.Bytes, Is.Zero);
            Assert.That(workingSet.Pages.Bytes, Is.Zero, "the ledger is credited with every released byte");
        });
    }

    [Test]
    public void An_idle_ring_keeps_the_pages_a_declared_reader_still_needs_until_it_is_abandoned()
    {
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        var ring = Ring(workingSet);
        for (var i = 0; i < 4; i++)
            Assert.That(ring.TryInsert(Page(i * 10 - 1, 10), ring.Epoch), Is.True);
        var used = ring.LastUsedAt;
        ring.NoteDemand("reader", 19, leaseTicks: long.MaxValue / 4, now: used);

        ring.ReleaseIfIdle(used + 100, idleTicks: 100, abandonTicks: 1000);
        var kept = ring.Pages.Select(p => p.FromExclusive).ToArray();
        ring.ReleaseIfIdle(used + 1000, idleTicks: 100, abandonTicks: 1000);

        Assert.Multiple(() =>
        {
            Assert.That(kept, Is.EqualTo(new long[] { 19, 29 }), "only the pages the reader has passed are released");
            Assert.That(ring.Pages, Is.Empty, "past the abandon window a stale lease no longer pins the pages");
            Assert.That(workingSet.Pages.Bytes, Is.Zero);
        });
    }

    [Test]
    public void A_ring_in_use_is_not_released()
    {
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        var ring = Ring(workingSet);
        Assert.That(ring.TryInsert(Page(-1, 10), ring.Epoch), Is.True);
        var used = ring.LastUsedAt;

        ring.Touch(used + 90);

        Assert.Multiple(() =>
        {
            Assert.That(ring.ReleaseIfIdle(used + 150, idleTicks: 100, abandonTicks: 1000), Is.Zero);
            Assert.That(ring.Pages, Has.Count.EqualTo(1));
        });
    }

    [Test]
    public void An_auto_sized_cache_keeps_only_a_bounded_amount_of_pages_no_reader_needs()
    {
        // Issue #6150: replays outside a wave must not grow the heap to the working set's budget.
        var size = ReplayPageRing.EstimateBytes(Page(-1, 10, valueBytes: 64 * 1024));
        var pages = (int)(3 * ReplayPageLedger.SpeculativePageBytes / size) + 1;
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        workingSet.Pages.Configure(LatticeOptions.AutoWalReplayPageRingBytes);
        var ring = Ring(workingSet);
        for (var i = 0; i < pages; i++)
            Assert.That(ring.TryInsert(Page(i * 10 - 1, 10, valueBytes: 64 * 1024), ring.Epoch), Is.True);
        var inUse = workingSet.Pages.Bytes;

        workingSet.Pages.TrimSpeculative(ring.LastUsedAt + ReplayPageLedger.SpeculativeRingGraceTicks + 1);

        Assert.Multiple(() =>
        {
            Assert.That(inUse, Is.LessThanOrEqualTo(ReplayPageLedger.SpeculativePageBytes * 7 / 4 + size), "a ring in use keeps at most half the bound again");
            Assert.That(workingSet.Pages.Bytes, Is.LessThanOrEqualTo(ReplayPageLedger.SpeculativePageBytes));
            Assert.That(ring.Pages[0].FromExclusive, Is.EqualTo(-1), "the head of the log, which the next wave reads first, is kept");
        });
    }

    [Test]
    public void The_speculative_bound_keeps_the_head_of_every_partition_whatever_its_log_position()
    {
        var size = ReplayPageRing.EstimateBytes(Page(-1, 10, valueBytes: 64 * 1024));
        var perMiB = (int)((1L << 20) / size);
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        workingSet.Pages.Configure(LatticeOptions.AutoWalReplayPageRingBytes);
        var low = Ring(workingSet);
        var high = Ring(workingSet);
        for (var i = 0; i < 12 * perMiB; i++)
            Assert.That(low.TryInsert(Page(i * 10 - 1, 10, valueBytes: 64 * 1024), low.Epoch), Is.True);
        for (var i = 0; i < 6 * perMiB; i++)
            Assert.That(high.TryInsert(Page(1_000_000 + i * 10 - 1, 10, valueBytes: 64 * 1024), high.Epoch), Is.True);

        Assert.Multiple(() =>
        {
            Assert.That(high.Pages, Has.Count.EqualTo(6 * perMiB), "a partition far along its log keeps its head too");
            Assert.That(low.Pages[0].FromExclusive, Is.EqualTo(-1));
            Assert.That(workingSet.Pages.Bytes, Is.LessThanOrEqualTo(ReplayPageLedger.SpeculativePageBytes * 7 / 4 + size));
        });
    }

    [Test]
    public void The_speculative_bound_trims_idle_partitions_before_one_still_in_use()
    {
        var size = ReplayPageRing.EstimateBytes(Page(-1, 10, valueBytes: 64 * 1024));
        var perMiB = (int)((1L << 20) / size);
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        workingSet.Pages.Configure(LatticeOptions.AutoWalReplayPageRingBytes);
        var idle = Ring(workingSet);
        var busy = Ring(workingSet);
        for (var i = 0; i < 4 * perMiB; i++)
            Assert.That(idle.TryInsert(Page(i * 10 - 1, 10, valueBytes: 64 * 1024), idle.Epoch), Is.True);
        for (var i = 0; i < 64 * perMiB && workingSet.Pages.Bytes <= ReplayPageLedger.SpeculativePageBytes * 3 / 2; i++)
            Assert.That(busy.TryInsert(Page(i * 10 - 1, 10, valueBytes: 64 * 1024), busy.Epoch), Is.True);
        var busyPages = busy.Pages.Count;
        var idlePages = idle.Pages.Count;
        Assert.That(workingSet.Pages.Bytes, Is.GreaterThan(ReplayPageLedger.SpeculativePageBytes * 3 / 2));

        var now = busy.LastUsedAt + ReplayPageLedger.SpeculativeRingGraceTicks + 1;
        busy.Touch(now);
        workingSet.Pages.TrimSpeculative(now);

        Assert.Multiple(() =>
        {
            Assert.That(busy.Pages, Has.Count.EqualTo(busyPages), "a partition still replaying keeps its pages while an idle one has some to give");
            Assert.That(idle.Pages, Has.Count.LessThan(idlePages));
            Assert.That(idle.Pages[0].FromExclusive, Is.EqualTo(-1));
            Assert.That(workingSet.Pages.Bytes, Is.LessThanOrEqualTo(ReplayPageLedger.SpeculativePageBytes * 3 / 2), "a ring in use keeps at most half the bound again");
        });
    }

    [Test]
    public void Pages_every_reader_has_passed_are_bounded_while_the_ring_is_in_use()
    {
        var size = ReplayPageRing.EstimateBytes(Page(-1, 10, valueBytes: 64 * 1024));
        var pages = (int)(3 * ReplayPageLedger.SpeculativePageBytes / size) + 1;
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        workingSet.Pages.Configure(LatticeOptions.AutoWalReplayPageRingBytes);
        var ring = Ring(workingSet);
        ring.NoteDemand("reader", long.MaxValue / 2, leaseTicks: long.MaxValue / 4, now: System.Diagnostics.Stopwatch.GetTimestamp());
        for (var i = 0; i < pages; i++)
            Assert.That(ring.TryInsert(Page(i * 10 - 1, 10, valueBytes: 64 * 1024), ring.Epoch), Is.True);

        Assert.That(workingSet.Pages.Bytes, Is.LessThanOrEqualTo(ReplayPageLedger.SpeculativePageBytes * 5 / 4 + size));
    }

    [Test]
    public void Pages_a_reader_still_needs_are_not_bounded_by_the_speculative_bound_and_are_trimmed_once_passed()
    {
        var size = ReplayPageRing.EstimateBytes(Page(-1, 10, valueBytes: 64 * 1024));
        var pages = (int)(2 * ReplayPageLedger.SpeculativePageBytes / size) + 1;
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        workingSet.Pages.Configure(LatticeOptions.AutoWalReplayPageRingBytes);
        var ring = Ring(workingSet);
        ring.NoteDemand("reader", -1, leaseTicks: long.MaxValue / 4, now: System.Diagnostics.Stopwatch.GetTimestamp());
        for (var i = 0; i < pages; i++)
            Assert.That(ring.TryInsert(Page(i * 10 - 1, 10, valueBytes: 64 * 1024), ring.Epoch), Is.True);
        var demanded = workingSet.Pages.Bytes;

        ring.ClearDemand("reader");
        var freed = workingSet.Pages.TrimSpeculative(ring.LastUsedAt + ReplayPageLedger.SpeculativeRingGraceTicks + 1);

        Assert.Multiple(() =>
        {
            Assert.That(demanded, Is.EqualTo(pages * size), "every page a reader still needs is kept");
            Assert.That(freed, Is.GreaterThan(0));
            Assert.That(workingSet.Pages.Bytes, Is.LessThanOrEqualTo(ReplayPageLedger.SpeculativePageBytes));
        });
    }

    [Test]
    public void A_configured_cache_size_replaces_the_speculative_bound()
    {
        var size = ReplayPageRing.EstimateBytes(Page(-1, 10, valueBytes: 64 * 1024));
        var pages = (int)(2 * ReplayPageLedger.SpeculativePageBytes / size) + 1;
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        workingSet.Pages.Configure(1L << 29);
        var ring = Ring(workingSet);
        for (var i = 0; i < pages; i++)
            Assert.That(ring.TryInsert(Page(i * 10 - 1, 10, valueBytes: 64 * 1024), ring.Epoch), Is.True);

        Assert.That(workingSet.Pages.TrimSpeculative(System.Diagnostics.Stopwatch.GetTimestamp()), Is.Zero);
        Assert.That(workingSet.Pages.Bytes, Is.EqualTo(pages * size));
    }

    [Test]
    public void A_partition_filling_after_another_filled_the_budget_still_caches_its_pages()
    {
        var size = ReplayPageRing.EstimateBytes(Page(-1, 10));
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        workingSet.Pages.Configure(4 * size);
        var first = Ring(workingSet);
        var second = Ring(workingSet);

        for (var i = 0; i < 4; i++)
            Assert.That(first.TryInsert(Page(i * 10 - 1, 10), first.Epoch), Is.True);
        for (var i = 0; i < 4; i++)
        {
            Assert.That(second.TryInsert(Page(i * 10 - 1, 10), second.Epoch), Is.True,
                "a full budget must evict across partitions, not refuse the partition that came second");
        }

        Assert.Multiple(() =>
        {
            Assert.That(second.Pages, Has.Count.GreaterThan(0));
            Assert.That(workingSet.Pages.Bytes, Is.LessThanOrEqualTo(4 * size));
        });
    }

    [Test]
    public void Pages_are_reclaimed_before_any_leaf_is_shed()
    {
        var size = ReplayPageRing.EstimateBytes(Page(-1, 10));
        var workingSet = new LeafResidentWorkingSet(10 * size);
        var ring = Ring(workingSet);
        for (var i = 0; i < 8; i++)
            Assert.That(ring.TryInsert(Page(i * 10 - 1, 10), ring.Epoch), Is.True);

        var shed = 0;
        using var older = workingSet.Register(Tree, 2 * size, snapshotBanked: true, () => shed++);
        using var newer = workingSet.Register(Tree, 4 * size, snapshotBanked: true, () => shed++);

        Assert.Multiple(() =>
        {
            Assert.That(shed, Is.Zero, "a leaf must not be shed while cached pages remain to give way");
            Assert.That(workingSet.Pages.Bytes, Is.LessThanOrEqualTo(4 * size));
            Assert.That(workingSet.ResidentBytes, Is.EqualTo(6 * size));
        });

        using var third = workingSet.Register(Tree, 6 * size, snapshotBanked: true, () => shed++);
        Assert.Multiple(() =>
        {
            Assert.That(workingSet.Pages.Bytes, Is.Zero, "every page goes before the first leaf");
            Assert.That(shed, Is.GreaterThan(0), "with no pages left, an older leaf is shed");
        });
    }

    [Test]
    public void A_page_never_displaces_a_resident_leaf()
    {
        var size = ReplayPageRing.EstimateBytes(Page(-1, 10));
        var workingSet = new LeafResidentWorkingSet(4 * size);
        var shed = 0;
        using var leaf = workingSet.Register(Tree, 4 * size, snapshotBanked: true, () => shed++);
        var ring = Ring(workingSet);

        Assert.Multiple(() =>
        {
            Assert.That(ring.TryInsert(Page(-1, 10), ring.Epoch), Is.False);
            Assert.That(shed, Is.Zero);
        });
    }

    [Test]
    public void The_page_being_inserted_is_never_the_one_evicted()
    {
        var size = ReplayPageRing.EstimateBytes(Page(-1, 10));
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        workingSet.Pages.Configure(size);
        var ring = Ring(workingSet);
        Assert.That(ring.TryInsert(Page(-1, 10), ring.Epoch), Is.True);

        var newer = Page(9, 10);
        Assert.Multiple(() =>
        {
            Assert.That(ring.TryInsert(newer, ring.Epoch), Is.True);
            Assert.That(ring.Pages, Is.EqualTo(new[] { newer }));
        });
    }

    [Test]
    public void A_serve_projects_its_snapshot_even_when_the_pages_are_evicted_under_it()
    {
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        var ring = Ring(workingSet);
        Assert.That(ring.TryInsert(Page(-1, 10), ring.Epoch), Is.True);
        Assert.That(ring.TryInsert(Page(9, 10), ring.Epoch), Is.True);

        var run = ring.RunFrom(-1);
        lock (workingSet.Gate)
            workingSet.Pages.ReclaimLocked(long.MaxValue);

        var (slice, complete, _) = ReplaySliceProjection.Project(run, -1, 19, 100, default);
        Assert.Multiple(() =>
        {
            Assert.That(ring.Pages, Is.Empty, "instrument validation: the pages were evicted");
            Assert.That(complete, Is.True);
            Assert.That(slice.Select(e => e.Offset), Is.EqualTo(Enumerable.Range(0, 20).Select(i => (long)i)));
        });
    }

    [Test]
    public void A_declared_reader_that_never_reads_stops_protecting_pages_when_its_lease_lapses()
    {
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        var ring = Ring(workingSet);
        const long declaredAt = 1_000;
        const long lease = 500;
        ring.NoteDemand("leaf-a", 4, lease, now: declaredAt);

        Assert.That(ring.LiveDemand(declaredAt + lease - 1), Is.EqualTo(new[] { 4L }), "live inside its lease");
        Assert.That(ring.LiveDemand(declaredAt + lease), Is.Empty, "lapsed at the end of its lease");
        Assert.That(ring.DemandCount, Is.Zero, "a lapsed declaration is dropped");
    }

    [Test]
    public void The_demand_table_is_bounded_and_drops_the_oldest_lease_first()
    {
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        var ring = Ring(workingSet);
        ring.NoteDemand("oldest", -100, leaseTicks: long.MaxValue / 8);
        for (var i = 0; i < ReplayPageRing.MaxDemandEntries; i++)
            ring.NoteDemand($"leaf-{i}", i, leaseTicks: long.MaxValue / 4);

        Assert.Multiple(() =>
        {
            Assert.That(ring.DemandCount, Is.EqualTo(ReplayPageRing.MaxDemandEntries));
            Assert.That(ring.LiveDemand(System.Diagnostics.Stopwatch.GetTimestamp()), Does.Not.Contain(-100L), "the oldest lease is the one dropped");
        });
    }

    [Test]
    public void A_fill_that_completes_after_the_ring_is_cleared_charges_nothing()
    {
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        var ring = Ring(workingSet);
        var epochAtFillStart = ring.Epoch;

        ring.Clear();

        Assert.Multiple(() =>
        {
            Assert.That(ring.TryInsert(Page(-1, 10), epochAtFillStart), Is.False,
                "an orphan fill finishing after deactivation must not be cached");
            Assert.That(workingSet.Pages.Bytes, Is.Zero,
                "nothing is charged to the working set for a page no ring can evict");
        });
    }

    [Test]
    public void With_no_declared_readers_the_highest_pages_are_evicted_first_even_when_the_head_was_refilled_last()
    {
        var size = ReplayPageRing.EstimateBytes(Page(-1, 10));
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        workingSet.Pages.Configure(2 * size);
        var ring = Ring(workingSet);
        Assert.That(ring.TryInsert(Page(9, 10), ring.Epoch), Is.True);
        Assert.That(ring.TryInsert(Page(-1, 10), ring.Epoch), Is.True, "the head, cached last");

        Assert.That(ring.TryInsert(Page(19, 10), ring.Epoch), Is.True);

        Assert.That(ring.Pages.Select(p => p.FromExclusive), Does.Contain(-1L),
            "with no declared readers the head is what the next wave reads first, so it stays");
    }

    [Test]
    public void The_demand_lease_is_a_named_ten_minute_constant()
        => Assert.That(LeafReplayCoordinatorGrain.ReplayDemandLease, Is.EqualTo(TimeSpan.FromMinutes(10)));

    [Test]
    public async Task A_replay_slice_read_carries_the_reader_id_on_that_call_only()
    {
        var coordinator = NSubstitute.Substitute.For<ILeafReplayCoordinatorGrain>();
        string? seen = "unset";
        NSubstitute.SubstituteExtensions.Returns(
            coordinator.ReadSliceAsync(
                NSubstitute.Arg.Any<long>(), NSubstitute.Arg.Any<long>(), NSubstitute.Arg.Any<int>(), NSubstitute.Arg.Any<CancellationToken>()),
            _ =>
            {
                seen = LeafReplayReaderContext.Current;
                return Task.FromResult<IReadOnlyList<CommitLogSliceEntry>>([]);
            });
        var reader = new ReplaySliceReader(coordinator, Tree, 0, reader: "leaf-x");

        await reader.ReadSliceAsync(-1, 10, onNarrowed: null, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(seen, Is.EqualTo("leaf-x"), "the read call carries the reader");
            Assert.That(LeafReplayReaderContext.Current, Is.Null, "and nothing after it does");
        });
    }

    [Test]
    public void With_queued_readers_at_the_head_the_pages_needed_latest_are_evicted_first()
    {
        var size = ReplayPageRing.EstimateBytes(Page(-1, 10));
        var workingSet = new LeafResidentWorkingSet(1L << 30);
        workingSet.Pages.Configure(3 * size);
        var ring = Ring(workingSet);
        ring.NoteDemand("queued", -1, leaseTicks: long.MaxValue / 4);
        ring.NoteDemand("reading", 25, leaseTicks: long.MaxValue / 4);
        for (var i = 0; i < 4; i++)
            Assert.That(ring.TryInsert(Page(i * 10 - 1, 10), ring.Epoch), Is.True);

        Assert.That(ring.Pages.Select(p => p.FromExclusive), Does.Contain(-1L),
            "the head page, which the queued reader reads first, is kept");
    }
}
