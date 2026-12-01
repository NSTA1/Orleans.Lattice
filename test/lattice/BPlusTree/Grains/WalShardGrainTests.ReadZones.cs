using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// <see cref="WalShardGrain.SkipUnownedAsync"/> (issue #6166): the read zones let a
/// filtered reader pass a span that holds no record it keeps without reading it, and
/// what a skip returns is the filtered read of that span with its intermediate markers
/// elided (condition A-a).
/// </summary>
public partial class WalShardGrainTests
{
    private static WalRecord ZoneEntry(string key, MutationKind op = MutationKind.Set) => MakeEntry(key) with { Op = op };

    private static async Task AppendSortedBatchesAsync(WalShardGrain grain, params string[][] batches)
    {
        foreach (var batch in batches)
        {
            await grain.AppendBatchAsync(batch.Select(k => ZoneEntry(k)).ToArray(), CancellationToken.None);
        }
    }

    /// <summary>The plan's first step as the single-skip page it answers (one step per call).</summary>
    private static async Task<WalShardPage> SkipOnceAsync(
        WalShardGrain grain, long from, long to, WalKeyFilter filter, int? stampedShard, CancellationToken cancellationToken)
    {
        var steps = await grain.SkipUnownedAsync(from, to, filter, stampedShard, 1, cancellationToken);
        if (steps.Length == 0)
            return WalShardPage.Empty(from);

        var step = steps[0];
        return step.Marker is { } marker
            ? new WalShardPage { Entries = [new WalShardSequencedEntry { Sequence = step.Last, Entry = marker }], NextSequence = step.Last + 1 }
            : new WalShardPage { Entries = Array.Empty<WalShardSequencedEntry>(), NextSequence = step.Last + 1 };
    }
    private static string[] Keys(string prefix, int count) =>
        Enumerable.Range(0, count).Select(i => $"{prefix}{i:D3}").ToArray();

    [Test]
    public async Task A_skip_passes_batches_whose_keys_lie_outside_the_filter_and_stops_at_one_inside()
    {
        var grain = await CreateGrainAsync();
        await AppendSortedBatchesAsync(grain, Keys("a", 20), Keys("b", 20), Keys("m", 20), Keys("c", 20));

        var page = await SkipOnceAsync(grain, 0, 79, FilteredOwnsM, null, CancellationToken.None);
        var past = await SkipOnceAsync(grain, 60, 79, FilteredOwnsM, null, CancellationToken.None);
        var inside = await SkipOnceAsync(grain, 40, 79, FilteredOwnsM, null, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(page.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 39L }), "the skip ends at the last offset before the owned batch");
            Assert.That(page.NextSequence, Is.EqualTo(40));
            Assert.That(page.Entries[0].Entry.Key, Is.EqualTo("b019"), "the marker is the span's last record");
            Assert.That(page.Entries[0].Entry.Value, Is.Null, "the marker is routing-only");
            Assert.That(past.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 79L }));
            Assert.That(inside.Entries, Is.Empty, "a span that may hold an owned record is read, not skipped");
            Assert.That(inside.NextSequence, Is.EqualTo(60), "the reader is told to read the owned batch before asking again");
        });
    }

    [Test]
    public async Task A_skip_never_passes_a_record_no_filter_excludes()
    {
        var grain = await CreateGrainAsync();
        await AppendSortedBatchesAsync(grain, Keys("a", 20));
        await grain.AppendBatchAsync(new[] { ZoneEntry("a5", MutationKind.DeleteRange) }, CancellationToken.None);
        await AppendSortedBatchesAsync(grain, Keys("b", 20));

        var page = await SkipOnceAsync(grain, 0, 40, FilteredOwnsM, null, CancellationToken.None);

        Assert.That(page.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 19L }), "the range delete reaches every reader, so the skip stops before it");
    }

    [Test]
    public async Task A_skip_passes_keys_in_range_whose_slots_another_shard_owns()
    {
        var map = ShardMap.CreateDefault(4096, 2);
        var shard0 = new WalKeyFilter(null, null, map, 0);
        var shardOne = Enumerable.Range(0, 400).Select(i => $"k{i:D4}").Where(k => map.Resolve(k) == 1).Take(30).ToArray();
        var shardZero = Enumerable.Range(0, 400).Select(i => $"k{i:D4}").Where(k => map.Resolve(k) == 0).Take(30).ToArray();
        var grain = await CreateGrainAsync();
        await AppendSortedBatchesAsync(grain, shardOne, shardZero);

        var page = await SkipOnceAsync(grain, 0, 59, shard0, null, CancellationToken.None);

        Assert.That(page.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 29L }), "a batch every key of which hashes to the other shard's slots is passed");
    }

    [Test]
    public async Task A_skip_answers_only_below_the_durable_tail_and_proves_nothing_after_activation()
    {
        var provider = new InMemoryWalStorageProvider();
        var grain = await CreateGrainAsync(provider);
        await AppendSortedBatchesAsync(grain, Keys("a", 20));

        var beyond = await SkipOnceAsync(grain, 0, 100, FilteredOwnsM, null, CancellationToken.None);
        var reactivated = await CreateGrainAsync(provider);
        var fresh = await SkipOnceAsync(reactivated, 0, 19, FilteredOwnsM, null, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(beyond.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 19L }), "the skip ends at the durable tail, not the requested bound");
            Assert.That(fresh.Entries, Is.Empty, "an activation knows nothing of offsets it did not assign");
        });
    }

    [Test]
    public async Task Interleaved_batches_keep_their_own_runs_so_an_owned_batch_is_read_only_at_its_own_offsets()
    {
        // A batch that waits mid-way lets other batches take the offsets after its last.
        // The owned batch B (m keys) interleaves with foreign A and C: each run is its own
        // zone, so the reader passes A's and C's runs and reads only B's offsets - never a
        // zone spanning the others' records, and never one batch chained onto another's.
        var grain = await CreateGrainAsync();
        var a = default(WalShardGrain.ReadZoneCursor);
        var b = default(WalShardGrain.ReadZoneCursor);
        var c = default(WalShardGrain.ReadZoneCursor);
        grain.NoteReadZoneForTesting(ZoneEntry("a0"), 0, ref a);
        grain.NoteReadZoneForTesting(ZoneEntry("m0"), 1, ref b);
        grain.NoteReadZoneForTesting(ZoneEntry("a1"), 2, ref a);
        grain.NoteReadZoneForTesting(ZoneEntry("m1"), 3, ref b);
        grain.NoteReadZoneForTesting(ZoneEntry("c0"), 4, ref c);
        grain.NoteReadZoneForTesting(ZoneEntry("m2"), 5, ref b);
        for (var offset = 6; offset <= 20; offset++)
            grain.NoteReadZoneForTesting(ZoneEntry($"c{offset:D2}"), offset, ref c);

        var atStart = grain.SkippableThroughForTesting(0, 20, FilteredOwnsM);
        var atOwned = grain.SkippableThroughForTesting(1, 20, FilteredOwnsM);
        var betweenOwned = grain.SkippableThroughForTesting(2, 20, FilteredOwnsM);
        var afterOwned = grain.SkippableThroughForTesting(6, 20, FilteredOwnsM);

        Assert.Multiple(() =>
        {
            Assert.That(atStart.Through, Is.EqualTo(0), "A's run before B's first offset is passed");
            Assert.That(atOwned.Through, Is.EqualTo(-1));
            Assert.That(atOwned.ReadThrough, Is.EqualTo(1), "only B's own run is read, not a span through its last offset");
            Assert.That(betweenOwned.Through, Is.EqualTo(2), "A's run between B's runs is passed");
            Assert.That(afterOwned.Through, Is.EqualTo(20), "C's run after B has ended is passed");
        });
    }
    [Test]
    public async Task A_reader_with_no_shard_map_passes_records_stamped_for_other_shards_and_reads_its_own()
    {
        // A default-map tree's leaves judge records by their stamped shard index, so the
        // filter is range-only. Every shard's batch then overlaps the leaf's range; only
        // the stamp tells them apart.
        var grain = await CreateGrainAsync();
        WalRecord[] Batch(int shard, string prefix) =>
            Keys(prefix, 20).Select(k => ZoneEntry(k) with { ShardIndex = shard }).ToArray();
        await grain.AppendBatchAsync(Batch(3, "m"), CancellationToken.None);
        await grain.AppendBatchAsync(Batch(7, "m"), CancellationToken.None);
        await grain.AppendBatchAsync(Batch(3, "m"), CancellationToken.None);

        var rangeOnly = await SkipOnceAsync(grain, 0, 59, FilteredOwnsM, null, CancellationToken.None);
        var shard7AtStart = await SkipOnceAsync(grain, 0, 59, FilteredOwnsM, 7, CancellationToken.None);
        var shard3AtForeign = await SkipOnceAsync(grain, 20, 59, FilteredOwnsM, 3, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(rangeOnly.Entries, Is.Empty, "without the stamp every batch may hold a kept record");
            Assert.That(shard7AtStart.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 19L }), "shard 7 passes shard 3's batch");
            Assert.That(shard3AtForeign.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 39L }), "shard 3 passes shard 7's batch and stops at its own");
        });
    }

    [Test]
    public async Task A_stamped_skip_never_passes_a_record_the_stamped_judge_keeps_for_random_batches()
    {
        var random = new Random(61662);
        var skipped = 0;
        for (var round = 0; round < 12; round++)
        {
            var grain = await CreateGrainAsync();
            var records = new List<WalRecord>();
            for (var b = 0; b < 40; b++)
            {
                var shard = random.Next(0, 130);
                var batch = Enumerable.Range(0, random.Next(1, 25))
                    .Select(_ => ZoneEntry($"k{random.Next(0, 900):D4}", random.Next(50) == 0 ? MutationKind.DeleteRange : MutationKind.Set) with { ShardIndex = shard })
                    .ToArray();
                await grain.AppendBatchAsync(batch, CancellationToken.None);
                records.AddRange(batch);
                if (random.Next(10) == 0)
                    grain.FoldReadZonesForTesting();
            }

            for (var probe = 0; probe < 40; probe++)
            {
                var lo = random.Next(0, 1000);
                var filter = random.Next(2) == 0 ? default : new WalKeyFilter($"k{lo:D4}", $"k{lo + random.Next(1, 300):D4}");
                var shard = random.Next(0, 130);
                var from = random.Next(0, records.Count);
                var skip = await SkipOnceAsync(grain, from, records.Count - 1, filter, shard, CancellationToken.None);
                if (skip.Entries.Count == 0)
                    continue;

                skipped++;
                var through = (int)skip.Entries[0].Sequence;
                for (var offset = from; offset <= through; offset++)
                {
                    var record = records[offset];
                    var judged = BPlusLeafGrain.ShouldApplyDuringReplay(
                        WalRecordConverter.FromWalRecord(record), shard, filter.LowKeyInclusive, filter.HighKeyExclusive, null);
                    Assert.That(judged, Is.False, $"round {round}: offset {offset} was passed but the stamped judge applies it");
                }

                Assert.That(skip.Entries[0].Entry.Key, Is.EqualTo(records[through].Key));
                var marker = WalRecordConverter.FromWalRecord(skip.Entries[0].Entry);
                Assert.That(
                    BPlusLeafGrain.ShouldApplyDuringReplay(marker, shard, filter.LowKeyInclusive, filter.HighKeyExclusive, null),
                    Is.False,
                    $"round {round}: the stamped judge applies the skip's routing-only marker");
            }
        }

        Assert.That(skipped, Is.GreaterThan(20), "instrument validation: the probes skipped");
    }
    [Test]
    public async Task Folding_keeps_old_history_as_fine_as_new_so_a_seed_span_is_read_only_near_its_owned_records()
    {
        // A bulk seed far wider than the zone cap: 64 shards' runs of 8 records interleave in
        // every chunk, chunks ascending by key. A reader owning one shard's slice of an early
        // chunk must read only near that chunk, however many folds the seed after it forced.
        const int shards = 64;
        const int perRun = 8;
        const int chunks = 640;
        var grain = await CreateGrainAsync();
        var offset = 0L;
        for (var c = 0; c < chunks; c++)
        {
            for (var s = 0; s < shards; s++)
            {
                var cursor = default(WalShardGrain.ReadZoneCursor);
                for (var i = 0; i < perRun; i++)
                {
                    var key = $"k{c:D5}{(i * shards) + s:D4}";
                    grain.NoteReadZoneForTesting(ZoneEntry(key) with { ShardIndex = s }, offset++, ref cursor);
                }
            }
        }

        var last = offset - 1;
        var filter = new WalKeyFilter("k000020128", "k000020256");
        long read = 0, from = 0;
        var calls = 0;
        while (from <= last && calls++ < 100_000)
        {
            var (through, readThrough) = grain.SkippableThroughForTesting(from, last, filter, stampedShard: 5);
            if (through >= from)
                from = through + 1;
            else if (readThrough >= from)
            {
                read += readThrough - from + 1;
                from = readThrough + 1;
            }
            else
                break;
        }

        TestContext.Out.WriteLine($"[fold] entries={offset} zones={grain.ReadZoneCountForTesting} read={read} calls={calls}");
        Assert.Multiple(() =>
        {
            Assert.That(from, Is.EqualTo(last + 1), "the reader passed the whole seed");
            Assert.That(grain.ReadZoneCountForTesting, Is.LessThanOrEqualTo(WalShardGrain.MaxReadZones));
            Assert.That(read, Is.LessThanOrEqualTo(4 * shards * perRun), "the reader read only near the chunk it owns records in");
        });
    }
    [Test]
    public async Task A_multi_step_plan_is_the_single_skips_it_replaces_for_random_batches()
    {
        // A plan is the sequence of answers single skips give when each is asked from where
        // the previous one ended: contiguous from the start, a passed span ending at its
        // marker, a span to read ending where the reader must ask again.
        var random = new Random(61664);
        var planned = 0;
        for (var round = 0; round < 10; round++)
        {
            var grain = await CreateGrainAsync();
            var appended = 0;
            for (var b = 0; b < 50; b++)
            {
                var shard = random.Next(0, 6);
                var start = random.Next(0, 900);
                var batch = Enumerable.Range(0, random.Next(1, 25))
                    .Select(i => ZoneEntry($"k{start + i:D4}", random.Next(60) == 0 ? MutationKind.DeleteRange : MutationKind.Set) with { ShardIndex = shard })
                    .ToArray();
                await grain.AppendBatchAsync(batch, CancellationToken.None);
                appended += batch.Length;
                if (random.Next(15) == 0)
                    grain.FoldReadZonesForTesting();
            }

            for (var probe = 0; probe < 30; probe++)
            {
                var lo = random.Next(0, 1000);
                var filter = new WalKeyFilter($"k{lo:D4}", $"k{lo + random.Next(1, 200):D4}");
                int? shard = random.Next(3) == 0 ? null : random.Next(0, 6);
                var from = random.Next(0, appended);
                var to = Math.Min(appended - 1, from + random.Next(0, appended));
                var plan = await grain.SkipUnownedAsync(from, to, filter, shard, 32, CancellationToken.None);
                if (plan.Length > 1)
                    planned++;

                var position = (long)from;
                foreach (var step in plan)
                {
                    var single = await SkipOnceAsync(grain, position, to, filter, shard, CancellationToken.None);
                    Assert.That(step.First, Is.EqualTo(position), $"round {round}: the plan is contiguous");
                    Assert.That(single.NextSequence, Is.EqualTo(step.Last + 1), $"round {round}: the step ends where a single skip does");
                    Assert.That(single.Entries.Count == 1, Is.EqualTo(step.Marker is not null), $"round {round}: the step passes exactly where a single skip does");
                    if (step.Marker is { } marker)
                        Assert.That(marker.Key, Is.EqualTo(single.Entries[0].Entry.Key));
                    position = step.Last + 1;
                }

                Assert.That(plan.Length, Is.LessThanOrEqualTo(32));
            }
        }

        Assert.That(planned, Is.GreaterThan(20), "instrument validation: plans carried several steps");
    }
    [Test]
    public async Task A_skip_equals_the_filtered_read_of_its_span_for_random_batches_filters_and_folds()
    {
        var random = new Random(6166);
        var map = ShardMap.CreateDefault(4096, 3);
        var odd = ShardMap.CreateDefault(100, 3);
        var skipped = 0;
        for (var round = 0; round < 12; round++)
        {
            var grain = await CreateGrainAsync();
            var appended = 0;
            for (var b = 0; b < 40; b++)
            {
                var size = random.Next(1, 30);
                var start = random.Next(0, 900);
                var batch = new WalRecord[size];
                for (var i = 0; i < size; i++)
                {
                    var op = random.Next(40) == 0 ? MutationKind.DeleteRange : MutationKind.Set;
                    batch[i] = ZoneEntry($"k{start + (i * random.Next(1, 4)):D4}", op);
                }

                await grain.AppendBatchAsync(batch, CancellationToken.None);
                appended += size;
                if (random.Next(10) == 0)
                    grain.FoldReadZonesForTesting();
            }

            for (var probe = 0; probe < 40; probe++)
            {
                var lo = random.Next(0, 1000);
                var hi = lo + random.Next(1, 200);
                var filter = random.Next(3) switch
                {
                    0 => new WalKeyFilter($"k{lo:D4}", $"k{hi:D4}"),
                    1 => new WalKeyFilter($"k{lo:D4}", $"k{hi:D4}", map, random.Next(3)),
                    _ => new WalKeyFilter(null, null, odd, random.Next(3)),
                };
                var from = random.Next(0, appended);
                var to = from + random.Next(0, appended);

                var skip = await SkipOnceAsync(grain, from, to, filter, null, CancellationToken.None);
                if (skip.Entries.Count == 0)
                    continue;

                var through = skip.Entries[0].Sequence;
                skipped++;
                var read = await grain.ReadFilteredAsync(from, through, (int)(through - from + 1), filter, CancellationToken.None);
                Assert.Multiple(() =>
                {
                    Assert.That(through, Is.InRange(from, to));
                    Assert.That(read.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { through }), $"round {round}: the skipped span held a kept record");
                    Assert.That(read.Entries[0].Entry.Key, Is.EqualTo(skip.Entries[0].Entry.Key));
                    Assert.That(read.Entries[0].Entry.Op, Is.EqualTo(skip.Entries[0].Entry.Op));
                    Assert.That(skip.NextSequence, Is.EqualTo(read.NextSequence));
                });
            }
        }

        Assert.That(skipped, Is.GreaterThan(20), "instrument validation: the probes skipped");
    }
}
