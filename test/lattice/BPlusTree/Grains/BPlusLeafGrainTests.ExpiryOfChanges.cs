using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>docs/lattice/ttl.md: "A durable (no-TTL) CRDT write leaves any existing expiry unchanged." A batch's change is such a write.</summary>
public partial class BPlusLeafGrainTests
{
    private static readonly long LaterExpiry = new DateTime(2399, 1, 1, 0, 0, 0, DateTimeKind.Utc).Ticks;
    private static readonly long EarlierExpiry = new DateTime(2398, 1, 1, 0, 0, 0, DateTimeKind.Utc).Ticks;

    /// <summary>
    /// Y and y change the key with a later and an earlier expiry, i without one. s writes a plain value with the earlier expiry, t without, d deletes. v prepares a batch that changes the
    /// key by 1, p one that writes it as the plain value 2, V and P end them. The first step has the amount 8, the second 16, and so on. Only a plain value or a delete ends an expiry.
    /// </summary>
    [TestCase("YvV", true, 9, 'Y')]
    [TestCase("vYV", true, 17, 'Y')]
    [TestCase("svV", true, 9, 'y')]
    [TestCase("yvYV", true, 41, 'Y')]
    [TestCase("YvVi", true, 73, 'Y')]
    [TestCase("YdvV", true, 1, null)]
    [TestCase("YtvV", true, 17, null)]
    [TestCase("YvpVP", true, 2, null)]
    [TestCase("YpvVP", true, 3, null)]
    [TestCase("pYvVP", true, 19, 'Y')]
    [TestCase("YpvVyP", true, 131, 'y')]
    [TestCase("ypYvVP", true, 35, 'Y')]
    [TestCase("YpsvVP", true, 33, 'y')]
    [TestCase("YvV", false, 9, 'Y')]
    [TestCase("vYV", false, 17, 'Y')]
    [TestCase("svV", false, 9, 'y')]
    [TestCase("pYvVP", false, 19, 'Y')]
    public Task A_batchs_change_leaves_the_expiry_as_it_is(string story, bool isPrepared, int amount, char? expiry) => OneTurnAtATimeAsync(async () =>
    {
        foreach (var mode in new[] { LatticeMergeMode.GCounter, LatticeMergeMode.OrSet })
        {
            foreach (var how in new[] { "opens from the log", "opens from a snapshot" })
            {
                var it = CounterLeaf(mode, undeclared: true);
                await it.OpenAsync();
                await PlayExpiryAsync(it, story, mode, isPrepared);
                var expected = (amount, expiry switch { 'Y' => LaterExpiry, 'y' => EarlierExpiry, _ => 0 });

                Assert.That(Held(it), Is.EqualTo(expected), $"{mode}, the open leaf");
                await it.PadAsync();
                await ReadBytesAfterAsync(it, how, it.Key);
                Assert.That(Held(it), Is.EqualTo(expected), $"{mode}, {how}");
                var stored = FoldedRow(it.Leaf.Wal, it.Key)!.Value;
                Assert.That((it.Decode(stored.Value!), stored.ExpiresAtTicks), Is.EqualTo(expected), $"{mode}, in a backup");
            }
        }

        static (int, long) Held(DeletedBatchLeaf it) => (it.Decode(it.Leaf.Grain.EntriesForTest[it.Key].Value!), it.Leaf.Grain.EntriesForTest[it.Key].ExpiresAtTicks);
    });

    /// <summary>The same for a batch of another cluster.</summary>
    [Test]
    public async Task A_change_of_another_clusters_batch_leaves_the_expiry_as_it_is([Values] bool isPreparedFirst)
    {
        var it = new DeletedBatchLeaf(LatticeMergeMode.GCounter, false, 1, 1) { ClusterId = "here" };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        if (!isPreparedFirst)
            await it.WriteAsync(it.Key, 8, LaterExpiry);
        using (LatticeOriginContext.With("west"))
            await it.PrepareAsync(batch, 1);
        if (isPreparedFirst)
            await it.WriteAsync(it.Key, 8, LaterExpiry);
        await it.CommitAsync(batch);

        Assert.That((await it.ReadAsync(it.Key), it.Leaf.Grain.EntriesForTest[it.Key].ExpiresAtTicks), Is.EqualTo((9, LaterExpiry)), "the open leaf");
        await it.PadAsync();
        it.Leaf.Crash();
        await it.Leaf.ActivateAsync();
        Assert.That((await it.ReadAsync(it.Key), it.Leaf.Grain.EntriesForTest[it.Key].ExpiresAtTicks), Is.EqualTo((9, LaterExpiry)), "after it opened again");
    }

    private static async Task PlayExpiryAsync(DeletedBatchLeaf it, string story, LatticeMergeMode mode, bool isPrepared)
    {
        var (change, plain, amount) = (Guid.NewGuid(), Guid.NewGuid(), 8);
        HybridLogicalClock stagedAt = default;
        foreach (var step in story)
        {
            switch (step)
            {
                case 'Y' or 'y' or 'i':
                    await it.WriteAsync(it.Key, amount, step switch { 'Y' => LaterExpiry, 'y' => EarlierExpiry, _ => 0 });
                    break;
                case 's' or 't':
                    await it.Leaf.Grain.SetAsync(it.Key, await PlainAsync(mode, amount), step == 's' ? EarlierExpiry : 0);
                    break;
                case 'd':
                    await it.DeleteAsync();
                    break;
                case 'v':
                    stagedAt = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
                    if (!isPrepared)
                        break;
                    using (LatticeStagedKindContext.With(it.Key, mode))
                        await it.PrepareAsync(change, 1);
                    break;
                case 'V' when isPrepared:
                    await it.CommitAsync(change);
                    break;
                case 'V':
                    await EndAsync(it, change, (await PlainAsync(mode, 1), it.Change(1)), stamp: stagedAt, kind: mode);
                    break;
                case 'p':
                    using (LatticeOriginalPrepareStampContext.WithoutPreparedRoute())
                    {
                        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
                        await PrepareAsync(it.Leaf.Grain, plain, await PlainAsync(mode, 2), it.Key);
                    }

                    break;
                default:
                    await it.CommitAsync(plain);
                    break;
            }

            amount *= 2;
        }
    }
}
