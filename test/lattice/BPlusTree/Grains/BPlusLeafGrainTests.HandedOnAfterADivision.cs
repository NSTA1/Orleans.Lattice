using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A leaf divides beside open batches, and the leaf before hands on what a decided one did to the key: when a refused read asks for it, and when that leaf opens (issue #7131).
/// One letter is one step: b prepares an increase by 2, v a value of 4 and x a delete, 2 and 3 decide the first and the second, B and V bring their ends, i adds 32 and d deletes,
/// D divides, S stores snapshots and | opens all leaves. Read at the end, and after two more openings.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>What a caller has added since lies on top of the value. By the stamps alone the row is newer, and the value was passed over: 32 for good, also after the end.</summary>
    [Test]
    public Task A_value_that_is_handed_on_comes_under_what_was_added_since(
        [Values("vSD3i|", "vD3iS|V", "vD3iSiV", "vDi3S|V", "viD3S|V", "vdDi3|V")] string order) => OneTurnAtATimeAsync(() =>
        ReadsAfterDivisionAsync(order, 4 + 32 * order.Count(static step => step == 'i')));

    /// <summary>
    /// An older batch's increase was replaced, and is handed on as gone. The leaf that has the key passes it over and notes that the batch is over there, also in the log: the leaf before hands it on once more when it opens, and
    /// a snapshot from before names the batch as open. The 2 came back, or the key could not be read.
    /// </summary>
    [Test]
    public Task A_replaced_change_that_is_handed_on_twice_does_not_come_back(
        [Values("bxDi23SVB", "b|v3Di2", "bviD23SB", "bvS3Dd2|VB")] string order) => OneTurnAtATimeAsync(() =>
        ReadsAfterDivisionAsync(order, order switch { "bxDi23SVB" => 32, "bvS3Dd2|VB" => null, _ => 36 }));

    /// <summary>A decided delete has reached the key in memory only. Once it is noted that the batch is over, the log has to have the delete: an opening read what was deleted until the end came.</summary>
    [Test]
    public Task A_delete_that_is_noted_as_done_is_in_the_log([Values("ixSD3", "ixDS3", "ixDS|3")] string order) => OneTurnAtATimeAsync(() => ReadsAfterDivisionAsync(order, null));

    private static async Task ReadsAfterDivisionAsync(string order, int? expected)
    {
        const LatticeMergeMode mode = LatticeMergeMode.GCounter;
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1) };
        await shard.OpenRootAsync();
        var key = KeyIn('q', 1);
        await shard.Root.SetAsync("a10", [1]);
        await shard.Root.SetAsync("z20", [1]);
        var (older, newer, added, filler) = (new StoryBatch(1), new StoryBatch(2), 0, 0);
        foreach (var step in order)
        {
            switch (step)
            {
                case 'b':
                    older.Values[key] = GCounterState(("b", 2));
                    older.Changes[key] = (GCounterDeltaBytes("b", 2), mode);
                    Assert.That(await shard.PrepareAsync(older), Is.True);
                    break;
                case 'v' or 'x':
                    newer.Values[key] = step == 'x' ? [] : GCounterState(("v", 4));
                    if (step == 'x')
                        newer.Deletes.Add(key);
                    Assert.That(await shard.PrepareAsync(newer), Is.True);
                    break;
                case '2' or '3':
                    await shard.DecideAsync(step == '2' ? older : newer, committed: true);
                    break;
                case 'B' or 'V':
                    await shard.EndAsync(step == 'B' ? older : newer, logs: true);
                    break;
                case 'i':
                    await shard.Root.ApplyCrdtDeltaAsync(key, mode, GCounterDeltaBytes($"i{added++}", 32));
                    break;
                case 'd':
                    await shard.Root.DeleteAsync(key);
                    break;
                case 'D':
                    for (var leaves = shard.Leaves.Count; shard.Leaves.Count == leaves; filler++)
                        await shard.Root.SetAsync($"a{filler:D2}", [1]);
                    break;
                case 'S':
                    foreach (var leaf in shard.Leaves.Values.ToArray())
                    {
                        await leaf.Grain.CaptureSnapshotAsync();
                        await leaf.Grain.DriveStarvedCheckpointAsync();
                    }

                    break;
                default:
                    await OpenAllAsync();
                    break;
            }
        }

        List<int?> read = [];
        for (var i = 0; i < 3; i++)
        {
            read.Add(await ReadAsync());
            await OpenAllAsync();
        }

        Assert.That(read, Is.EqualTo(new[] { expected, expected, expected }));

        async Task OpenAllAsync()
        {
            foreach (var leaf in shard.Leaves.Values.ToArray())
            {
                leaf.Crash();
                await shard.ReopenAsync(leaf);
            }
        }

        // A caller that is refused asks again, and the leaf gets the missing value meanwhile.
        async Task<int?> ReadAsync()
        {
            for (var asked = 0; ; asked++)
            {
                try
                {
                    return await shard.Root.GetAsync(key) is { } value ? CounterLeaf(mode, undeclared: true).Decode(value) : null;
                }
                catch (StaleShardRoutingException) when (asked < 20)
                {
                    shard.Clock.Advance(TimeSpan.FromSeconds(2));
                    await Task.Yield();
                }
            }
        }
    }
}
