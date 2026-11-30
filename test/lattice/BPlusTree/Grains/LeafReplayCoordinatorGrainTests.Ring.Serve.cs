using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Detectors for the replay page ring as the coordinator serves it (issue
/// #5896): the incarnation check on every serve (I3, A-c), page immutability
/// (A-d), fill sharing and its aging bound (A-e), and the byte budget (A-f).
/// </summary>
public partial class LeafReplayCoordinatorGrainTests
{
    /// <summary>A WAL partition whose log and incarnation a test controls, counting storage reads.</summary>
    private sealed class ControlledLog
    {
        public List<(long Offset, LatticeMutation Mutation)> Entries { get; } = [];

        public long Incarnation { get; set; }

        public int Reads;

        public TaskCompletionSource? Gate { get; set; }

        /// <summary>Whether the log plans skips over runs a filter excludes, as read zones would.</summary>
        public bool Planning { get; set; }

        public int SkipCalls;

        public int IncarnationCalls;

        /// <summary>Whether the reader reads a page in one call, as the WAL's commit-log reader does.</summary>
        public bool Paged { get; set; }

        public int PageReads;

        /// <summary>When set, each incarnation read stays pending until the test completes it.</summary>
        public Queue<TaskCompletionSource<long>>? PendingIncarnations { get; set; }

        public ICommitLogReader Reader()
        {
            var reader = Paged ? Substitute.For<ICommitLogReader, ICommitLogPageReader>() : Substitute.For<ICommitLogReader>();
            if (reader is ICommitLogPageReader paged)
            {
                paged.ReadPageAsync(Arg.Any<string>(), Arg.Any<int>(), Arg.Any<long>(), Arg.Any<long>(), Arg.Any<int>(), Arg.Any<List<CommitLogSliceEntry>>(), Arg.Any<CancellationToken>())
                    .Returns(call => ReadPage(call.ArgAt<long>(2), call.ArgAt<long>(3), call.ArgAt<int>(4), call.ArgAt<List<CommitLogSliceEntry>>(5)));
            }

            if (Planning)
            {
                reader.SkipUnownedAsync(Arg.Any<string>(), Arg.Any<int>(), Arg.Any<long>(), Arg.Any<long>(), Arg.Any<WalKeyFilter>(), Arg.Any<int?>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
                    .Returns(call => ValueTask.FromResult(Plan(call.ArgAt<long>(2), call.ArgAt<long>(3), call.ArgAt<WalKeyFilter>(4), call.ArgAt<int>(6))));
            }

            reader.ReadAsync(Arg.Any<string>(), Arg.Any<int>(), Arg.Any<long>(), Arg.Any<CancellationToken>())
                .Returns(call => Feed(call.ArgAt<long>(2)));
            reader.GetIncarnationAsync(Arg.Any<string>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
                .Returns(_ =>
                {
                    Interlocked.Increment(ref IncarnationCalls);
                    if (PendingIncarnations is not { } pending)
                        return ValueTask.FromResult(Incarnation);
                    var read = new TaskCompletionSource<long>();
                    pending.Enqueue(read);
                    return new ValueTask<long>(read.Task);
                });
            reader.GetHeadOffsetAsync(Arg.Any<string>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
                .Returns(_ => Task.FromResult(Entries.Count == 0 ? -1L : Entries.Max(e => e.Offset)));
            return reader;
        }

        private async IAsyncEnumerable<(long, LatticeMutation)> Feed(long fromExclusive)
        {
            Interlocked.Increment(ref Reads);
            if (Gate is { } gate)
                await gate.Task;
            foreach (var entry in Entries.Where(e => e.Offset > fromExclusive).ToList())
                yield return entry;
            await Task.Yield();
        }

        /// <summary>A run of excluded entries is passed, ended by its last; a kept entry is a span to read.</summary>
        private CommitLogSkip[] Plan(long fromExclusive, long toInclusive, WalKeyFilter filter, int maxSteps)
        {
            Interlocked.Increment(ref SkipCalls);
            var steps = new List<CommitLogSkip>();
            var window = Entries.Where(e => e.Offset > fromExclusive && e.Offset <= toInclusive).OrderBy(e => e.Offset).ToList();
            var i = 0;
            while (i < window.Count && steps.Count < maxSteps)
            {
                if (!filter.Excludes(window[i].Mutation.Kind, window[i].Mutation.Key))
                {
                    steps.Add(new CommitLogSkip(window[i].Offset, window[i].Offset, default, false));
                    i++;
                    continue;
                }

                var first = window[i].Offset;
                while (i + 1 < window.Count && filter.Excludes(window[i + 1].Mutation.Kind, window[i + 1].Mutation.Key))
                    i++;
                var last = window[i].Mutation;
                steps.Add(new CommitLogSkip(first, window[i].Offset, last with { Value = null }, true));
                i++;
            }

            return steps.ToArray();
        }

        private async ValueTask<int> ReadPage(long fromExclusive, long toInclusive, int maxEntries, List<CommitLogSliceEntry> into)
        {
            Interlocked.Increment(ref PageReads);
            if (Gate is { } gate)
                await gate.Task;
            var page = Entries.Where(e => e.Offset > fromExclusive).Take(maxEntries).TakeWhile(e => e.Offset <= toInclusive).ToList();
            into.AddRange(page.Select(e => new CommitLogSliceEntry(e.Offset, e.Mutation)));
            return page.Count;
        }

        public void Append(long offset, string key, byte value) =>
            Entries.Add((offset, new LatticeMutation { TreeId = TreeId, Kind = MutationKind.Set, Key = key, Value = [value] }));
    }

    private static (LeafReplayCoordinatorGrain Grain, ControlledLog Log) RingGrain(
        ControlledLog? log = null, long ringBytes = 1L << 20, LeafResidentWorkingSet? workingSet = null)
    {
        log ??= new ControlledLog();
        var (grain, _) = CreateGrain(reader: log.Reader(), ringBytes: ringBytes, workingSet: workingSet);
        return (grain, log);
    }

    [Test]
    public async Task Leaves_replaying_one_partition_share_one_storage_read_per_page()
    {
        var (grain, log) = RingGrain();
        for (var i = 0; i < 10; i++)
            log.Append(i, "k" + i, (byte)i);

        var a = await grain.ReadSliceAsync(-1, 9, 100, new WalKeyFilter("k0", "k5"));
        var b = await grain.ReadSliceAsync(-1, 9, 100, new WalKeyFilter("k5", null));

        Assert.That(log.Reads, Is.EqualTo(1), "the second leaf is served from the page the first one read");
        Assert.That(a.Where(e => e.Mutation.Value is not null).Select(e => e.Offset), Is.EqualTo(new long[] { 0, 1, 2, 3, 4 }));
        Assert.That(b.Select(e => e.Offset), Is.EqualTo(new long[] { 5, 6, 7, 8, 9 }));
    }

    [Test]
    public async Task A_same_id_reset_then_regrow_serves_requests_inside_the_old_coverage_from_storage()
    {
        var (grain, log) = RingGrain();
        for (var i = 0; i < 6; i++)
            log.Append(i, "old" + i, 1);
        Assert.That((await grain.ReadSliceAsync(-1, 5, 100)).Count, Is.EqualTo(6));
        var readsBefore = log.Reads;

        // Purge and recreate under the same id: the log is emptied, the
        // incarnation advances, and the new tree regrows past the old high
        // without the head ever falling below it.
        log.Entries.Clear();
        log.Incarnation++;
        for (var i = 0; i < 8; i++)
            log.Append(i, "new" + i, 2);

        var slice = await grain.ReadSliceAsync(-1, 5, 100);

        Assert.That(log.Reads, Is.GreaterThan(readsBefore), "a request inside the old coverage must read storage");
        Assert.That(slice.Select(e => e.Mutation.Key), Is.All.StartsWith("new"),
            "a page of the purged log must never be served after the reset");
    }

    [Test]
    public async Task A_duplicate_coordinator_activation_never_serves_pre_reset_pages_after_a_reset()
    {
        var log = new ControlledLog();
        for (var i = 0; i < 6; i++)
            log.Append(i, "old" + i, 1);
        var (first, _) = RingGrain(log);
        var (duplicate, _) = RingGrain(log);
        await first.ReadSliceAsync(-1, 5, 100);
        await duplicate.ReadSliceAsync(-1, 5, 100);

        // Only one instance hears about the reset; the other never does.
        log.Entries.Clear();
        log.Incarnation++;
        for (var i = 0; i < 6; i++)
            log.Append(i, "new" + i, 2);
        first.RingForTest!.Reset(log.Incarnation);

        var slice = await duplicate.ReadSliceAsync(-1, 5, 100);

        Assert.That(slice.Select(e => e.Mutation.Key), Is.All.StartsWith("new"));
    }

    [Test]
    public async Task A_reset_that_lands_while_a_page_is_read_never_inserts_that_page()
    {
        var (grain, log) = RingGrain();
        for (var i = 0; i < 4; i++)
            log.Append(i, "old" + i, 1);
        log.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var read = grain.ReadSliceAsync(-1, 3, 100);
        log.Incarnation++;
        log.Gate.SetResult();
        await read;

        Assert.That(grain.RingForTest!.Pages.Where(p => p.Incarnation != log.Incarnation), Is.Empty,
            "a page read across a reset must not be cached at the old incarnation");
    }

    [Test]
    public async Task One_leafs_apply_leaves_another_leafs_slice_byte_identical()
    {
        var (grain, log) = RingGrain();
        for (var i = 0; i < 4; i++)
            log.Append(i, "k" + i, (byte)(10 + i));

        var first = await grain.ReadSliceAsync(-1, 3, 100);
        var snapshot = first.Select(e => (e.Offset, e.Mutation.Key, Value: e.Mutation.Value!.ToArray())).ToList();

        // A leaf that rewrites what it was handed - the slice array and the
        // value buffers - must not change what the next leaf receives.
        var array = (CommitLogSliceEntry[])first;
        array[0] = array[^1];
        foreach (var entry in first)
            entry.Mutation.Value![0] ^= 0xFF;

        var second = await grain.ReadSliceAsync(-1, 3, 100);
        Assert.That(second.Select(e => e.Offset), Is.EqualTo(snapshot.Select(s => s.Offset)));
        Assert.That(second.Select(e => e.Mutation.Key), Is.EqualTo(snapshot.Select(s => s.Key)));
        Assert.That(second.Select(e => e.Mutation.Value), Is.EqualTo(snapshot.Select(s => s.Value)));
    }

    [Test]
    public async Task A_reader_owning_scattered_records_crosses_the_window_with_few_skip_plans_in_one_call()
    {
        // #6166: a bulk-born leaf owes a span in which its records are scattered among every
        // other shard's. Asked one skip per span and returning one serve per call, it paid a
        // WAL-shard round trip per span and a coordinator round trip per few records, holding
        // its replay permit throughout. A plan carries many spans, and a call serves on while
        // its slice is small.
        const int budget = 64;
        var log = new ControlledLog { Planning = true };
        for (var i = 0; i < 640; i++)
            log.Append(i, i % 32 == 7 ? $"mine{i:D4}" : $"other{i:D4}", (byte)i);
        var (grain, _) = RingGrain(log);
        var filter = new WalKeyFilter("mine", "minf");

        IReadOnlyList<CommitLogSliceEntry> slice;
        using (LeafReplayReaderContext.BeginScope("leaf-scattered"))
            slice = await grain.ReadSliceAsync(-1, 639, budget, filter);
        var owned = slice.Where(e => e.Mutation.Value is not null).Select(e => e.Offset).ToList();

        Assert.Multiple(() =>
        {
            Assert.That(owned, Is.EqualTo(Enumerable.Range(0, 20).Select(k => (long)((k * 32) + 7))), "every owned record, in order");
            Assert.That(slice[^1].Offset, Is.EqualTo(639), "one call crossed the window");
            Assert.That(slice.Count, Is.LessThanOrEqualTo(budget), "the coalesced slice stays within the budget");
            Assert.That(log.SkipCalls, Is.LessThanOrEqualTo(3), "one plan covers many spans");
        });
    }

    [Test]
    public async Task A_filtered_reader_crosses_a_cold_window_it_barely_owns_in_one_call()
    {
        // #6166: a bulk-born leaf catching up to its birth close owns almost nothing in a
        // span every other shard's seed wrote. A miss served one page per call, so it
        // crossed the span in one call per budget of offsets, each a cross-silo hop.
        const int budget = 16;
        var (grain, log) = RingGrain();
        for (var i = 0; i < 600; i++)
            log.Append(i, i == 517 ? "mine" : "other" + i.ToString("D4"), (byte)i);
        var filter = new WalKeyFilter("mine", "minf");

        var slice = await grain.ReadSliceAsync(-1, 599, budget, filter);
        var owned = slice.Where(e => e.Mutation.Value is not null).Select(e => e.Offset).ToList();

        Assert.Multiple(() =>
        {
            Assert.That(owned, Is.EqualTo(new long[] { 517 }), "one call did not cross the window to the reader's only record");
            Assert.That(slice.Count, Is.LessThanOrEqualTo(budget + 1), "a wide slice returned more than its budget and one marker");
            Assert.That(log.Reads, Is.LessThanOrEqualTo(600 / budget + 8),
                "the read-ahead read pages no window needed");
        });
    }

    [Test]
    public async Task A_waiter_past_the_aging_bound_issues_its_own_fill()
    {
        var (grain, log) = RingGrain();
        log.Append(0, "k0", 1);
        var ring = new ReplayPageRing(new LeafResidentWorkingSet(1L << 30).Pages);
        ring.Reset(0);

        var stuck = new TaskCompletionSource<ReplayPage?>();
        ring.RegisterFill(-1, stuck.Task, now: 0);
        var aging = (long)(LeafReplayCoordinatorGrain.ReplayPageFillAgingBound.TotalSeconds * System.Diagnostics.Stopwatch.Frequency);

        Assert.That(ring.JoinableFill(-1, aging, aging), Is.SameAs(stuck.Task), "inside the bound a request joins");
        Assert.That(ring.JoinableFill(-1, aging + 1, aging), Is.Null, "past the bound it issues its own fill");
        stuck.SetResult(null);
        await Task.CompletedTask;
        _ = grain;
        _ = log;
    }

    [Test]
    public async Task Concurrent_requests_share_one_incarnation_read_issued_after_they_asked()
    {
        var (grain, log) = RingGrain();
        log.Append(0, "k0", 0);
        await grain.ReadSliceAsync(-1, 0, 10);
        var pending = new Queue<TaskCompletionSource<long>>();
        log.PendingIncarnations = pending;
        var before = log.IncarnationCalls;

        var first = grain.ReadIncarnationAsync().AsTask();
        var second = grain.ReadIncarnationAsync().AsTask();
        var third = grain.ReadIncarnationAsync().AsTask();
        Assert.That(log.IncarnationCalls - before, Is.EqualTo(1), "requests arriving during a read wait for the next one");

        pending.Dequeue().SetResult(0);
        Assert.That(await first, Is.Zero);
        Assert.That(log.IncarnationCalls - before, Is.EqualTo(2), "the next read is issued once the one in flight completes");
        Assert.That(second.IsCompleted, Is.False, "a request never takes a read issued before it asked (I3)");

        // An advance landed between the two reads: only a read issued after the
        // requests asked may answer them.
        pending.Dequeue().SetResult(1);
        Assert.That(await second, Is.EqualTo(1));
        Assert.That(await third, Is.EqualTo(1));
        Assert.That(log.IncarnationCalls - before, Is.EqualTo(2), "three requests cost two reads");
    }

    [Test]
    public async Task A_narrowed_reader_crossing_a_window_costs_one_storage_read_per_fill_not_per_budget()
    {
        var (grain, log) = RingGrain(new ControlledLog { Paged = true }, ringBytes: 64L << 20);
        const int entries = 4 * LeafReplayCoordinatorGrain.RingFillEntries;
        for (var i = 0; i < entries; i++)
            log.Append(i, "k" + i, (byte)i);

        var from = -1L;
        while (from < entries - 1)
        {
            var slice = await grain.ReadSliceAsync(from, entries - 1, 64);
            Assert.That(slice, Is.Not.Empty);
            from = slice[^1].Offset;
        }

        Assert.That(log.PageReads, Is.EqualTo(4), "a fill reads a whole page in one storage read, whatever the reader's budget");
    }

    [Test]
    public async Task Readers_missing_at_different_offsets_of_one_stretch_join_one_read()
    {
        var log = new ControlledLog { Paged = true, Gate = new TaskCompletionSource() };
        var (grain, _) = RingGrain(log, ringBytes: 64L << 20);
        const int entries = 2 * LeafReplayCoordinatorGrain.RingFillEntries;
        for (var i = 0; i < entries; i++)
            log.Append(i, "k" + i, (byte)i);

        var first = grain.ReadSliceAsync(-1, entries - 1, 64);
        var second = grain.ReadSliceAsync(300, entries - 1, 64);
        log.Gate.SetResult();
        var (a, b) = (await first, await second);

        Assert.Multiple(() =>
        {
            Assert.That(log.PageReads, Is.EqualTo(1), "both misses fall in one cell of the fill grid and share its read");
            Assert.That(a[0].Offset, Is.Zero);
            Assert.That(b[0].Offset, Is.EqualTo(301), "a reader joining a page from below its offset is served from its own offset");
        });
    }

    [Test]
    public async Task The_ring_never_exceeds_its_byte_budget_under_random_fills()
    {
        var rng = new Random(5896);
        var log = new ControlledLog();
        for (var i = 0; i < 400; i++)
            log.Append(i, "key" + rng.Next(1000), (byte)i);

        var workingSet = new LeafResidentWorkingSet(1L << 30);
        var grains = Enumerable.Range(0, 3).Select(_ => RingGrain(log, ringBytes: 8_000, workingSet: workingSet).Grain).ToList();
        for (var round = 0; round < 300; round++)
        {
            var grain = grains[rng.Next(grains.Count)];
            var from = rng.Next(-1, 399);
            await grain.ReadSliceAsync(from, from + rng.Next(1, 60), rng.Next(1, 40));

            foreach (var g in grains)
                Assert.That(g.RingForTest?.Bytes ?? 0, Is.LessThanOrEqualTo(8_000));
            Assert.That(workingSet.Pages.Bytes, Is.LessThanOrEqualTo(8_000),
                "all rings of one process share the one budget");
        }
    }
}
