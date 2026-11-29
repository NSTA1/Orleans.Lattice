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

    private static string[] Keys(string prefix, int count) =>
        Enumerable.Range(0, count).Select(i => $"{prefix}{i:D3}").ToArray();

    [Test]
    public async Task A_skip_passes_batches_whose_keys_lie_outside_the_filter_and_stops_at_one_inside()
    {
        var grain = await CreateGrainAsync();
        await AppendSortedBatchesAsync(grain, Keys("a", 20), Keys("b", 20), Keys("m", 20), Keys("c", 20));

        var page = await grain.SkipUnownedAsync(0, 79, FilteredOwnsM, CancellationToken.None);
        var past = await grain.SkipUnownedAsync(60, 79, FilteredOwnsM, CancellationToken.None);
        var inside = await grain.SkipUnownedAsync(40, 79, FilteredOwnsM, CancellationToken.None);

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

        var page = await grain.SkipUnownedAsync(0, 40, FilteredOwnsM, CancellationToken.None);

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

        var page = await grain.SkipUnownedAsync(0, 59, shard0, CancellationToken.None);

        Assert.That(page.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 29L }), "a batch every key of which hashes to the other shard's slots is passed");
    }

    [Test]
    public async Task A_skip_answers_only_below_the_durable_tail_and_proves_nothing_after_activation()
    {
        var provider = new InMemoryWalStorageProvider();
        var grain = await CreateGrainAsync(provider);
        await AppendSortedBatchesAsync(grain, Keys("a", 20));

        var beyond = await grain.SkipUnownedAsync(0, 100, FilteredOwnsM, CancellationToken.None);
        var reactivated = await CreateGrainAsync(provider);
        var fresh = await reactivated.SkipUnownedAsync(0, 19, FilteredOwnsM, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(beyond.Entries.Select(e => e.Sequence), Is.EqualTo(new[] { 19L }), "the skip ends at the durable tail, not the requested bound");
            Assert.That(fresh.Entries, Is.Empty, "an activation knows nothing of offsets it did not assign");
        });
    }

    [Test]
    public async Task Interleaved_batches_keep_their_own_zones_so_a_foreign_batch_is_passed_after_an_owned_one_ends()
    {
        // Batches take the lock per entry, so concurrent batches interleave offsets. The
        // owned batch B (m keys) interleaves with foreign A and C; once B has ended, C's
        // remaining offsets hold nothing the reader keeps and must be passable.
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
        var afterOwned = grain.SkippableThroughForTesting(6, 20, FilteredOwnsM);

        Assert.Multiple(() =>
        {
            Assert.That(atStart.Through, Is.EqualTo(-1), "the owned batch's span is read");
            Assert.That(atStart.ReadThrough, Is.EqualTo(5), "the reader is told to read through the owned batch's last offset");
            Assert.That(afterOwned.Through, Is.EqualTo(20), "the foreign batch is passed once the owned one has ended");
        });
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

                var skip = await grain.SkipUnownedAsync(from, to, filter, CancellationToken.None);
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
