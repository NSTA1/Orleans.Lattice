using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A counter is deleted and written as a plain value, and its key moves from leaf to leaf. The log still has a copy of the counter from an
/// earlier move, and the newest leaf may read it. Each leaf on the way has to know that the delete removed a counter (issue #7169).
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// After the counter has moved once and was deleted: S stores snapshots, O opens every leaf again, M moves the key, W writes the plain value,
    /// and A adds to the counter again.
    /// </summary>
    private static readonly string[] WaysOfADeletedCounter = ["SWO", "SOWO", "SOSOWSO", "MW", "MWO", "MSWO", "MOWO", "MSOWO", "SOMSW", "MOMW", "SAO", "MOA"];

    [Test]
    public Task Deleted_counter_does_not_come_back_on_what_is_written_after_it_wherever_the_key_moves(
        [ValueSource(nameof(WaysOfADeletedCounter))] string way, [Values] bool oldLeafStops, [Values] bool newLeafOpens) =>
        DeletedCounterMovesAsync(way, declares: null, oldLeafStops, newLeafOpens);

    /// <summary>In a tree declared for counters only an atomic batch may do this. There the plain value was lost if the old leaf stopped.</summary>
    [Test]
    public Task Plain_value_over_a_deleted_counter_survives_a_division_in_a_tree_of_counters([Values("SWO", "MWO")] string way, [Values] bool newLeafOpens) =>
        DeletedCounterMovesAsync(way, LatticeMergeMode.GCounter, oldLeafStops: true, newLeafOpens);

    private static Task DeletedCounterMovesAsync(string way, LatticeMergeMode? declares, bool oldLeafStops, bool newLeafOpens) => OneTurnAtATimeAsync(async () =>
    {
        for (var (calls, struck) = (0, true); struck; calls++)
        {
            var shard = new StoryShard(maxLeafKeys: 6, declares);
            await shard.OpenRootAsync();
            foreach (var known in new[] { "a1", "a2", "x1", "x3" })
                await shard.Root.SetAsync(known, [1]);
            await shard.Root.ApplyCrdtDeltaAsync(KeyThatMoves, LatticeMergeMode.GCounter, GCounterDeltaBytes("r1", 1));
            // The counter itself leaves the log, so the first new leaf logs a copy of it.
            await StoreSnapshotsAsync(shard);
            shard.Trim();
            await MoveAsync(shard);
            await shard.Root.DeleteAsync(KeyThatMoves);
            foreach (var step in way)
            {
                switch (step)
                {
                    case 'S':
                        await StoreSnapshotsAsync(shard);
                        break;
                    case 'O':
                        foreach (var leaf in shard.Leaves.Values.Where(static leaf => leaf.Row.TreeId is { Length: > 0 }).ToArray())
                        {
                            leaf.Crash();
                            await shard.ReopenAsync(leaf);
                        }

                        break;
                    case 'M':
                        await MoveAsync(shard);
                        break;
                    case 'W':
                        await shard.Root.SetAsync(KeyThatMoves, GCounterState(("r2", 2)));
                        break;
                    case 'A':
                        await shard.Root.ApplyCrdtDeltaAsync(KeyThatMoves, LatticeMergeMode.GCounter, GCounterDeltaBytes("r2", 2));
                        break;
                }
            }

            struck = await MoveAsync(shard, calls);
            Assert.That(await AmountAsync(shard), Is.EqualTo(2), $"moved, stopped after {calls} calls");
            var newest = Owner(shard);
            if (newLeafOpens)
            {
                newest.Crash();
                await shard.ReopenAsync(newest);
            }

            await newest.Grain.DriveStarvedCheckpointAsync();
            Assert.That(await AmountAsync(shard), Is.EqualTo(2), $"the new leaf has read on, stopped after {calls} calls");
            newest.Crash();
            Assert.That(await AmountAsync(shard), Is.EqualTo(2), $"and has opened again, stopped after {calls} calls");
        }

        static DeferredWorkLeaf Owner(StoryShard shard) => shard.Leaves.Values.Where(static leaf => leaf.Row.TreeId is { Length: > 0 }
            && string.CompareOrdinal(leaf.Row.LowKeyInclusive, KeyThatMoves) <= 0
            && (leaf.Row.HighKeyExclusive is not { } high || string.CompareOrdinal(KeyThatMoves, high) < 0)).MaxBy(static leaf => leaf.Row.LowKeyInclusive ?? string.Empty, StringComparer.Ordinal)!;

        async Task<bool> MoveAsync(StoryShard shard, int? stopAfter = null)
        {
            var from = Owner(shard);
            if (stopAfter is { } calls)
                shard.Cut(calls, oldLeafStops ? from.Crash : null);
            for (var more = 0; Owner(shard) == from || from.IsGone || from.Row.SplitState == SplitState.SplitInProgress; more++)
            {
                Assert.That(more, Is.LessThan(20), "the leaf divides");
                try
                {
                    await shard.Root.SetAsync($"{from.Row.LowKeyInclusive ?? "b"}a{more:D2}", [1]);
                }
                catch (IOException)
                {
                    shard.Heal();
                }
            }

            var cut = shard.WasCut;
            shard.Heal();
            return cut && stopAfter is not null;
        }

        static async Task StoreSnapshotsAsync(StoryShard shard)
        {
            foreach (var leaf in shard.Leaves.Values.Where(static leaf => leaf.Row.TreeId is { Length: > 0 }).ToArray())
            {
                await leaf.Grain.DriveStarvedCheckpointAsync();
                await leaf.Grain.CaptureSnapshotAsync();
            }
        }

        static async Task<long?> AmountAsync(StoryShard shard) =>
            await shard.Root.GetAsync(KeyThatMoves) is { } value ? ((GCounter)CrdtShape.ForGCounter().DeserializeState(value)).Value : null;
    });

    /// <summary>The snapshot lists a key whose delete removed a counter, over openings, until the tombstone is cleaned up. It lists no other deleted key.</summary>
    [Test]
    public async Task Snapshot_lists_a_deleted_counter_until_its_tombstone_is_cleaned_up([Values] bool opensInBetween)
    {
        var leaf = new DeferredWorkLeaf { WritesLog = true };
        await leaf.ActivateAsync();
        await leaf.Grain.ApplyCrdtDeltaAsync("counter", LatticeMergeMode.GCounter, GCounterDeltaBytes("r1", 1));
        await leaf.Grain.SetAsync("plain", [1]);
        await leaf.Grain.SetAsync("other", [1]);
        await leaf.Grain.DeleteAsync("counter");
        await leaf.Grain.DeleteAsync("plain");
        for (var i = 0; i < 2; i++)
        {
            await leaf.Grain.DriveStarvedCheckpointAsync();
            await leaf.Grain.CaptureSnapshotAsync();
            Assert.That(leaf.Stored!.DeletesUnderRows?.Keys, Is.EqualTo(new[] { "counter" }));
            if (opensInBetween)
                await leaf.RestartAsync(cleanly: false);
        }

        Assert.That((await leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero)).EntriesRemoved, Is.EqualTo(2), "both tombstones are cleaned up");
        await leaf.Grain.DriveStarvedCheckpointAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(leaf.Stored!.DeletesUnderRows, Is.Null);
    }
}
