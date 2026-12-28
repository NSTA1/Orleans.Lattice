using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A leaf divides while a batch is open on keys that move, and a batch that had ended before added to a counter that was replaced since.
    /// The new leaf opens again and again. What the ended batch added does not come back, and what the open one changes is never lost:
    /// its end does not say what that was, so only the prepare in the log does.
    /// </summary>
    [Test]
    public Task A_new_leaf_passes_over_what_was_settled_before_its_birth_and_nothing_else(
        [Values("nothing", "a snapshot", "a snapshot of an older silo", "a row of an older silo", "a snapshot and a row of an older silo",
            "a snapshot after an opening", "a snapshot of an older silo after an opening",
            "the first call is lost", "the division is resumed", "a second division", "a second division after an opening", "a rebuild", "a donor of an older silo")] string between,
        [Values] bool endsAreTrimmed,
        [Values("older", "younger", "none")] string open,
        [Values] bool commits) => OneTurnAtATimeAsync(async () =>
    {
        var shard = new StoryShard(maxLeafKeys: 6) { RowInterval = static () => TimeSpan.FromHours(1), EndsBringChanges = false };
        await shard.OpenRootAsync();
        var (replaced, waiting) = (KeyIn('m', 1 - EndsPartition), KeyIn('n', 1 - EndsPartition));
        foreach (var other in new[] { "a10", "a20", "z10", "z20" })
            await shard.Root.SetAsync(other, Encoding.UTF8.GetBytes(other));
        var donor = shard.Leaves.Values.Single();
        var third = new StoryBatch(8);
        await ChangeAsync(third, waiting, 8);
        if (open == "older")
            Assert.That(await shard.PrepareAsync(third), Is.True);
        var old = new StoryBatch(1);
        await ChangeAsync(old, replaced, 1);
        await RunAsync(old);
        var value = new StoryBatch(2);
        value.Values[replaced] = Joined(null, GCounterDeltaBytes("r2", 2));
        await RunAsync(value);
        if (open == "younger")
        {
            await ChangeAsync(third, replaced, 16);
            Assert.That(await shard.PrepareAsync(third), Is.True);
        }

        if (between == "a donor of an older silo")
            donor.Row.LowKeyInclusive = "a";
        if (between is "the first call is lost" or "the division is resumed")
            shard.Cut(between == "the first call is lost" ? 0 : 1, null);
        await WriteUntilAsync(() => shard.Leaves.Count > 1);
        shard.Heal();
        await WriteUntilAsync(() => donor.Row.HighKeyExclusive is not null);
        var born = shard.LeafOf((await shard.Root.GetLeafIdForKeyAsync(replaced))!.Value);
        Assert.That(born, Is.Not.SameAs(donor));
        if (endsAreTrimmed)
            shard.Trim(EndsPartition);

        var isKnown = between is not ("the first call is lost" or "a donor of an older silo") && !between.Contains("of an older silo");
        if (between.StartsWith("a snapshot") && between.EndsWith("an opening"))
            await OpenAsync();
        switch (between)
        {
            case "a snapshot" or "a snapshot after an opening":
                await born.Grain.CaptureSnapshotAsync();
                break;
            case "a snapshot of an older silo" or "a snapshot of an older silo after an opening":
                await born.Grain.CaptureSnapshotAsync();
                ForgetInSnapshot();
                break;
            case "a row of an older silo":
                ForgetInRow();
                break;
            case "a snapshot and a row of an older silo":
                await born.Grain.CaptureSnapshotAsync();
                ForgetInSnapshot();
                ForgetInRow();
                break;
            case "a second division" or "a second division after an opening":
                if (between.EndsWith("opening"))
                    await OpenAsync();
                for (var i = 0; i < 8 && born.Row.HighKeyExclusive is null; i++)
                    await shard.Root.SetAsync($"l{i}", [1]);
                Assert.That(born.Row.HighKeyExclusive, Is.Not.Null, "it divided");
                break;
            case "a rebuild":
                await born.Grain.RebuildProjectionFromWalAsync();
                break;
        }

        for (var openings = 0; openings < 3; openings++)
        {
            await OpenAsync();
            await JudgeAsync($"after opening {openings}", isDone: false);
        }

        if (open == "none")
            return;
        await shard.DecideAsync(third, commits);
        await OpenAsync();
        // A snapshot from right after the birth claims the open prepare, which the donor still holds. Until the end comes a read is refused, or shows
        // what the key had before if the names are gone.
        if (!between.StartsWith("a snapshot") || between.EndsWith("an opening"))
            await JudgeAsync("decided", commits);
        await shard.EndAsync(third, logs: true);
        await JudgeAsync("ended", commits);
        await OpenAsync();
        await JudgeAsync("opened after the end", commits);

        void ForgetInSnapshot() => (born.Stored!.SettledAtBirth, born.Stored.BatchesOpenElsewhere, born.Stored.StampsOfBatchesOpenElsewhere) = (null, null, null);

        void ForgetInRow() => (born.Row.SettledAtBirth, born.Row.BatchesOpenAtBirth, born.Row.LogEndsAtBirth, born.Row.BirthReadPositions) = (null, null, null, null);

        async Task JudgeAsync(string when, bool isDone)
        {
            var rest = isDone && open == "younger" ? 16 : 0;
            Assert.That(await HeldAsync(replaced), isKnown ? Is.EqualTo(2 + rest) : Is.EqualTo(2 + rest).Or.EqualTo(3 + rest), $"replaced, {when}");
            Assert.That(await HeldAsync(waiting), Is.EqualTo(isDone ? 8 : 0), $"waiting, {when}");
        }

        async Task<int> HeldAsync(string key) => await shard.Root.GetAsync(key) is { } held ? int.Parse(Held(held, "new counter")!) : 0;

        async Task OpenAsync()
        {
            foreach (var leaf in shard.Leaves.Values.Where(leaf => leaf != donor).ToArray())
            {
                leaf.Crash();
                await shard.ReopenAsync(leaf);
            }
        }

        async Task ChangeAsync(StoryBatch batch, string key, int amount)
        {
            var delta = GCounterDeltaBytes($"r{amount}", amount);
            batch.Changes[key] = (delta, LatticeMergeMode.GCounter);
            batch.Values[key] = Joined(await shard.Root.GetAsync(key), delta);
        }

        async Task RunAsync(StoryBatch batch)
        {
            Assert.That(await shard.PrepareAsync(batch), Is.True);
            await shard.DecideAsync(batch, committed: true);
            await shard.EndAsync(batch, logs: true);
        }

        async Task WriteUntilAsync(Func<bool> isDone)
        {
            for (var i = 0; i < 12 && !isDone(); i++)
            {
                try
                {
                    await shard.Root.SetAsync($"a0{i}", [5]);
                }
                catch (IOException)
                {
                }
            }

            Assert.That(isDone(), Is.True, "divided");
        }
    });

    /// <summary>
    /// Which prepares a leaf passes over that knows up to where all batches but the named ones were settled at its birth: only a
    /// change its own shard has logged, no higher than that, by a batch that is not named for the key.
    /// </summary>
    [TestCase("an ended batch", true)]
    [TestCase("an ended batch of another cluster", true)]
    [TestCase("an ended batch, just at the position", true)]
    [TestCase("a batch above the position", false)]
    [TestCase("a batch of another shard", false)]
    [TestCase("a batch that is named", false)]
    [TestCase("a batch that is named for another key", true)]
    [TestCase("a batch that is marked later", false)]
    [TestCase("an ended batch, but the position is missing", false)]
    [TestCase("an ended batch, but the names came from elsewhere", false)]
    public async Task A_leaf_passes_over_only_what_its_birth_says_was_settled(string which, bool isPassedOver)
    {
        var key = KeyIn('m', 1 - EndsPartition);
        var batch = Guid.NewGuid();
        var prepare = BuildPreparedSet(batch, key, GCounterState(("r1", 1)), 100) with
        {
            PrepareStampOriginal = true,
            Delta = GCounterDeltaBytes("r1", 1),
            Mode = LatticeMergeMode.GCounter,
            ShardIndex = which == "a batch of another shard" ? 3 : 0,
            OriginClusterId = which.EndsWith("another cluster") ? "west" : string.Empty,
        };
        var at = which switch { "an ended batch, just at the position" => 5, "a batch above the position" => 6, _ => 2 };
        GrowingWal[] wal = [new(), new()];
        wal[1 - EndsPartition].GrowTo(8, offset => offset == at ? prepare : BuildCommittedSet($"z{offset}", [1], 50 + offset));
        var names = which switch
        {
            "a batch that is named" => new BatchOpenElsewhere[] { new(key, batch, null) },
            "a batch that is named for another key" => [new("other", batch, null)],
            _ => null,
        };
        var leaf = new DeferredWorkLeaf { Wal = wal };
        leaf.Row.TreeId = MaterialiserTreeId;
        leaf.Row.ShardIndex = 0;
        leaf.Row.LowKeyInclusive = "m";
        leaf.Row.BatchesOpenAtBirth = names;
        leaf.Row.SettledAtBirth = which.EndsWith("is missing") ? null : [5, 5];
        if (which.EndsWith("from elsewhere"))
            leaf.Stored = new LeafSnapshotBlob { SnapshotOffset = 0, SnapshotOffsetsByPartition = [0, 0], Rows = [new("z0", LwwValue<byte[]>.Create([1], new() { WallClockTicks = 1 }), null)], CapturedAtTicks = 1 };
        await leaf.ActivateAsync();
        if (which is "a batch that is marked later" or "a batch of another shard")
        {
            if (which.EndsWith("later"))
                await leaf.Grain.MarkSagaShadowAsync(batch, [key]);
            Assert.That(leaf.Grain.WasSettledBeforeBirthForTest(prepare, at), Is.False);
            return;
        }

        Assert.That(leaf.Grain.PendingTransactionCount, Is.EqualTo(isPassedOver ? 0 : 1));
    }
}
