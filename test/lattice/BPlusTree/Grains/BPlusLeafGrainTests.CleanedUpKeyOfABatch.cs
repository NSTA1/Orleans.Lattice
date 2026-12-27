using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>A batch wrote a key, the key was deleted or expired, and compaction has cleaned it up. It stays gone.</summary>
public partial class BPlusLeafGrainTests
{
    private static readonly LatticeMergeMode[] KindsOfABatch = [LatticeMergeMode.LwwRegister, LatticeMergeMode.GCounter, LatticeMergeMode.OrSet];

    /// <summary>Removes the key, and waits until compaction would clean it up.</summary>
    private static async Task RemoveAsync(DeletedBatchLeaf it, string how)
    {
        if (how != "expired")
            await it.DeleteAsync();
        else if (it.IsPlain)
            await it.Leaf.Grain.SetAsync(it.Key, [4], DateTime.UtcNow.AddMilliseconds(30).Ticks);
        else
            await it.WriteAsync(it.Key, 4, DateTime.UtcNow.AddMilliseconds(30).Ticks);
        await Task.Delay(50);
    }

    private static async Task<byte[]> DigestOfRowsAsync(DeletedBatchLeaf it)
    {
        await it.Leaf.Grain.GetProjectionDigestAsync();
        return [.. it.Leaf.Grain.PersistedProjectionHash!];
    }

    [Test]
    public async Task A_cleaned_up_key_of_a_batch_stays_gone_when_its_leaf_reads_the_log_again(
        [ValueSource(nameof(KindsOfABatch))] LatticeMergeMode mode, [Values("deleted", "range deleted", "expired")] string removed,
        [Values("opens from the log", "opens from a snapshot that claims less", "online snapshot")] string how, [Values(0, 1)] int readLast)
    {
        var it = new DeletedBatchLeaf(mode, removed.StartsWith("range"), 1, readLast);
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 2);
        await it.CommitAsync(batch);
        await RemoveAsync(it, removed);
        await it.PadAsync();
        await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        Assert.That(await it.Leaf.Grain.GetRawEntryAsync(it.Key), Is.Null, "precondition: cleaned up");
        var digest = await DigestOfRowsAsync(it);

        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.Null);

        await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        Assert.That(await it.Leaf.Grain.GetRawEntryAsync(it.Key), Is.Null, "the next clean-up takes the tombstone");
        Assert.That(await DigestOfRowsAsync(it), Is.EqualTo(digest), "the digest of the rows");
    }

    [Test]
    public async Task A_deleted_key_is_cleaned_up_once_no_batch_waits_on_it(
        [ValueSource(nameof(KindsOfABatch))] LatticeMergeMode mode, [Values("deleted", "range deleted", "expired")] string removed, [Values] bool commits, [Values] bool reopens)
    {
        var it = new DeletedBatchLeaf(mode, removed.StartsWith("range"), 1, 0);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 2);
        await RemoveAsync(it, removed);
        await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        Assert.That(await it.Leaf.Grain.GetRawEntryAsync(it.Key), Is.Not.Null, "the batch waits");

        await (commits ? it.CommitAsync(batch) : it.AbortAsync(batch));
        var left = await it.ReadAsync(it.Key);
        await it.Leaf.Grain.CompactTombstonesAsync(TimeSpan.Zero);
        Assert.That(await it.Leaf.Grain.GetRawEntryAsync(it.Key) is null, Is.EqualTo(left is null), "cleaned up if it is still deleted");
        if (!reopens)
            return;

        await it.PadAsync();
        Assert.That(await ReadAfterAsync(it, "opens from the log", it.Key), Is.EqualTo(left));
    }
}
