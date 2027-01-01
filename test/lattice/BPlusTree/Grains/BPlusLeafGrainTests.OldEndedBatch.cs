using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A batch has ended, and a leaf holds a prepare of it as open all the same: it read the prepare again when it opened, or got
/// it at its birth, and has no note of the end, and the registry gave it no answer just then. The decision is older than the registry reports it to readers. Seen in a real
/// upgrade: such a key read as "not there", and an increase counted from nothing.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static readonly TimeSpan NoLongerReported = new LatticeOptions().TxDecisionRetention + TimeSpan.FromMinutes(1);

    /// <summary>
    /// The counter holds 4 (r4) before the batch, which adds 1 (r1). Returns what a read by key has to find, and the leaf that answers.
    /// </summary>
    private static async Task<(StoryShard Shard, DeferredWorkLeaf Leaf, string Key, StoryBatch Batch, int Right)> WithOldBatchAsync(
        string leaf, string outcome, string registry, bool existed = true)
    {
        var (shard, donor, key) = await OpenWithHeldPositionAsync();
        if (existed)
            await RunAsync(shard, 4, key, isChange: true);
        StoryBatch batch;
        if (outcome == "committed, in the row")
        {
            batch = await RunAsync(shard, 1, key, isChange: true);
        }
        else
        {
            // Nobody tells the leaf of the end.
            batch = await PrepareChangeAsync(shard, 1, key);
            await shard.DecideAsync(batch, committed: outcome == "committed, not in the row");
            await shard.Registry.ForgetAsync(batch.Id);
        }

        await donor.Grain.DriveStarvedCheckpointAsync();
        await donor.Grain.CaptureSnapshotAsync();
        shard.Clock.Advance(NoLongerReported);
        if (registry == "pruned")
            await RunAsync(shard, 100, "a10", isChange: false);
        donor.Witnesses.Clear();
        donor.Stored!.UnstoredWitnesses = null;

        // A leaf that can ask when it opens ends such a batch by itself. Under load it may get no answer then.
        shard.IsRegistrySilent = true;
        await OpenAsync(shard, donor);
        Assert.That(donor.Grain.PendingTransactionCount, Is.GreaterThanOrEqualTo(2), "precondition: the leaf holds the batch as open, beside the one that holds its position");
        var answers = donor;
        if (leaf != "donor")
        {
            await WriteUntilAsync(shard, () => donor.Row.HighKeyExclusive is not null);
            answers = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(key))!.Value);
            Assert.That(answers, Is.Not.SameAs(donor), "precondition: the key has moved");
            if (leaf == "born, and opened")
            {
                answers.Witnesses.Clear();
                await OpenAsync(shard, answers);
            }
        }

        shard.IsRegistrySilent = registry == "silent";
        return (shard, answers, key, batch, (existed ? 4 : 0) + (outcome == "aborted" ? 0 : 1));
    }

    private static int? AmountOf(byte[]? held) => held is null ? null : (int)((GCounter)CrdtShape.ForGCounter().DeserializeState(held)).Value;

    /// <summary>What a read by key finds: the amount, null for "not there", or the name of what it threw.</summary>
    private static async Task<object?> AmountReadAsync(StoryShard shard, string key, string how)
    {
        // A caller that is sent away asks again, as LatticeGrain does for 30 s.
        for (var asked = 0; ; asked++)
        {
            var found = await AmountReadOnceAsync(shard, key, how);
            if (found is not nameof(StaleShardRoutingException) || asked == 12)
                return found;
            shard.Clock.Advance(TimeSpan.FromSeconds(2));
            await Task.Delay(25);
        }
    }

    private static async Task<T> AskedAgainAsync<T>(StoryShard shard, Func<Task<T>> call)
    {
        for (var asked = 0; ; asked++)
        {
            try
            {
                return await call();
            }
            catch (StaleShardRoutingException) when (asked < 12)
            {
                shard.Clock.Advance(TimeSpan.FromSeconds(2));
                await Task.Delay(25);
            }
        }
    }

    private static async Task<object?> AmountReadOnceAsync(StoryShard shard, string key, string how)
    {
        try
        {
            switch (how)
            {
                case "get":
                    return AmountOf(await shard.Root.GetAsync(key));
                case "optimistic get":
                    var early = await shard.Root.TryGetOptimisticAsync(key);
                    return AmountOf(early.IsValidated ? early.Value : await shard.Root.GetAsync(key));
                case "exists":
                    return await shard.Root.ExistsAsync(key) ? "there" : null;
                case "version":
                    return AmountOf((await shard.Root.GetWithVersionAsync(key)).Value);
                case "many":
                    return AmountOf((await shard.Root.GetManyAsync(["a10", key])).GetValueOrDefault(key));
                default:
                    throw new ArgumentException(how);
            }
        }
        catch (Exception ex) when (ex is not ArgumentException)
        {
            return ex.GetType().Name;
        }
    }

    [Test]
    public Task Key_read_beside_an_old_ended_batch_is_never_not_there(
        [Values("donor", "born", "born, and opened")] string leaf,
        [Values("committed, in the row", "committed, not in the row", "aborted")] string outcome,
        [Values("kept", "pruned", "silent")] string registry,
        [Values] bool existed,
        [Values("get", "optimistic get", "exists", "version", "many")] string how) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, answers, key, _, right) = await WithOldBatchAsync(leaf, outcome, registry, existed);
        var held = answers.Grain.PendingTransactionCount;

        var found = await AmountReadAsync(shard, key, how);

        List<object?> allowed = [right == 0 ? null : how == "exists" ? "there" : right];
        if (registry == "pruned" && outcome == "committed, not in the row")
            allowed.Add(!existed ? null : how == "exists" ? "there" : 4); // nobody knows of the batch: it may be open still
        if (registry == "silent")
            allowed.AddRange([nameof(LatticeTransactionOutcomeUnavailableException), nameof(IOException)]); // the harness' own fault
        Assert.That(allowed, Does.Contain(found), $"batches the leaf holds as open: {held}");
    });

    [Test]
    public Task Increase_beside_an_old_ended_batch_counts_from_what_is_there(
        [Values("donor", "born", "born, and opened")] string leaf,
        [Values("committed, in the row", "committed, not in the row", "aborted")] string outcome,
        [Values("kept", "pruned")] string registry) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, answers, key, _, right) = await WithOldBatchAsync(leaf, outcome, registry);

        // As GCounterAccessor does it: the writer sends its own total, from what it has just read.
        for (var i = 0; i < 2; i++)
        {
            var now = await AskedAgainAsync(shard, () => shard.Root.GetAsync(key)) is { } held ? (GCounter)CrdtShape.ForGCounter().DeserializeState(held) : new GCounter();
            await AskedAgainAsync(shard, () => shard.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r4", now.Increments.GetValueOrDefault("r4") + 3)));
        }

        List<object?> allowed = [right + 6];
        if (registry == "pruned" && outcome == "committed, not in the row")
            allowed.Add(4 + 6);
        Assert.That(allowed, Does.Contain(await AmountReadAsync(shard, key, "get")));
        await OpenAsync(shard, answers);
        Assert.That(allowed, Does.Contain(await AmountReadAsync(shard, key, "get")), "opened again");
    });

    [Test]
    public Task Conditional_write_beside_an_old_ended_batch_overwrites_nothing(
        [Values("donor", "born", "born, and opened")] string leaf,
        [Values("committed, in the row", "committed, not in the row", "aborted")] string outcome,
        [Values("kept", "pruned", "silent")] string registry, [Values] bool getOrSet) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, _, key, _, right) = await WithOldBatchAsync(leaf, outcome, registry);
        List<object?> allowed = [right];
        if (registry == "pruned" && outcome == "committed, not in the row")
            allowed.Add(4);
        try
        {
            if (getOrSet)
                Assert.That(allowed, Does.Contain(AmountOf(await AskedAgainAsync(shard, () => shard.Root.GetOrSetAsync(key, GCounterState(("r9", 90)))))));
            else
                Assert.That(await AskedAgainAsync(shard, () => shard.Root.SetIfVersionAsync(key, GCounterState(("r9", 90)), HybridLogicalClock.Zero)), Is.False, "only for a key that is not there");
        }
        catch (Exception ex) when (registry == "silent" && ex is LatticeTransactionOutcomeUnavailableException or IOException)
        {
        }

        shard.IsRegistrySilent = false;
        Assert.That(allowed, Does.Contain(await AmountReadAsync(shard, key, "get")));
    });

    /// <summary>A scan or a count may leave such a key out, as in v10.6.0. It shows no wrong value.</summary>
    [Test]
    public Task Scan_beside_an_old_ended_batch_shows_the_right_value_or_leaves_the_key_out(
        [Values("donor", "born", "born, and opened")] string leaf,
        [Values("committed, in the row", "committed, not in the row", "aborted")] string outcome,
        [Values("kept", "pruned")] string registry) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, _, key, _, right) = await WithOldBatchAsync(leaf, outcome, registry);
        List<object?> allowed = [right, null];
        if (registry == "pruned" && outcome == "committed, not in the row")
            allowed.Add(4);

        var page = await AskedAgainAsync(shard, () => shard.Root.GetSortedEntriesBatchAsync(null, null, 100));
        var keys = await shard.Root.GetSortedKeysBatchAsync(null, null, 100);

        var shown = page.Entries.Where(row => row.Key == key).Select(static row => AmountOf(row.Value)).ToArray();
        Assert.That(shown, Has.Length.LessThanOrEqualTo(1));
        Assert.That(allowed, Does.Contain(shown.Length == 0 ? null : (object?)shown[0]));
        Assert.That(keys.Keys, Is.EqualTo(page.Entries.Select(static row => row.Key)));
        Assert.That(await shard.Root.CountAsync(), Is.EqualTo(keys.Keys.Count));
    });

    /// <summary>What came after the batch counts, and not its prepare.</summary>
    [Test]
    public Task What_came_after_an_old_ended_batch_is_read(
        [Values("donor", "born", "born, and opened")] string leaf,
        [Values("an increase", "a value", "a delete")] string then,
        [Values("get", "optimistic get", "exists", "version", "many")] string how) => OneTurnAtATimeAsync(async () =>
    {
        var (shard, answers, key, _, right) = await WithOldBatchAsync(leaf, "committed, in the row", "kept");
        if (then == "an increase")
            await AskedAgainAsync(shard, () => shard.Root.ApplyCrdtDeltaAsync(key, LatticeMergeMode.GCounter, GCounterDeltaBytes("r8", 8)));
        else if (then == "a value")
            await shard.Root.SetAsync(key, GCounterState(("r8", 8)));
        else
            await shard.Root.DeleteAsync(key);
        object? expected = then == "a delete" ? null : how == "exists" ? "there" : then == "a value" ? 8 : right + 8;

        Assert.That(await AmountReadAsync(shard, key, how), Is.EqualTo(expected));
        await OpenAsync(shard, answers);
        Assert.That(await AmountReadAsync(shard, key, how), Is.EqualTo(expected), "opened again");
    });
}
