using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A first sync, or the repair after two clusters were compared, brings the whole state of a counter or set and no change. The receiver joins it with what the key holds and writes the sum
/// back as an ordinary write under the peer's name, if nothing has come between. It looks like a plain value in the log, but it has replaced nothing (issue #7131).
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const string Peer = "peer";

    /// <summary>What the key holds, with the peer's (1) joined in, written as the receiver writes it.</summary>
    private static async Task TakeWholeStateAsync(DeletedBatchLeaf it, LatticeMergeMode mode, params int[] sum)
    {
        using var origin = LatticeOriginContext.With(Peer);
        var held = await it.Leaf.Grain.GetRawEntryAsync(it.Key);
        var written = await it.Leaf.Grain.SetIfVersionAsync(it.Key, await ValueOfAsync(mode, sum), held is { IsTombstone: false } row ? row.Timestamp : HybridLogicalClock.Zero);
        Assert.That(written.Success, Is.True, "precondition");
    }

    /// <summary>A batch (4) is open beside the sync, or had ended before it and is in the sum. Its end is read after the write, and it counts once. The same if a silo of v10.6.0 logged the write, which does not say what was open.</summary>
    [Test]
    public async Task A_batch_beside_the_whole_state_of_a_peer_counts_once(
        [ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values] bool isOpen, [Values] bool hasOwnName, [Values] bool isOfOlderSilo, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = new DeletedBatchLeaf(mode, range: false, rangeIn: 1, readLast: 1) { ClusterId = hasOwnName ? "home" : "" };
        if (!hasOwnName)
            it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 4);
        if (!isOpen)
            await it.CommitAsync(batch);

        await TakeWholeStateAsync(it, mode, isOpen ? [8, 1] : [8, 4, 1]);
        it.Leaf.Wal[1].Rewrite(record => record is { IsPrepared: false, Delta: null } && record.Key == it.Key
            ? record with { Mode = mode, DeleteScope = isOfOlderSilo ? null : record.DeleteScope }
            : record);
        if (isOfOlderSilo)
        {
            // Nor does it log the row that the end leaves.
            it.LogCommit(batch);
            Assert.That(await ReadAfterAsync(it, how is "opens from the log" ? how : "online snapshot", it.Key), Is.EqualTo(13));
            return;
        }

        if (isOpen)
            await it.CommitAsync(batch);

        await HoldsAsync(it, 13, how);
    }

    /// <summary>A plain value of this cluster, whose records have its own name, did replace what had ended before it.</summary>
    [Test]
    public async Task A_plain_value_of_the_own_cluster_still_replaces_a_batch_that_ended_before_it(
        [ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values] bool isBeforeItWasDeclared, [Values("opens from the log", "online snapshot")] string how)
    {
        var it = new DeletedBatchLeaf(mode, range: false, rangeIn: 1, readLast: 1) { ClusterId = "home" };
        await it.OpenAsync();
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 4);
        await it.CommitAsync(batch);
        await it.Leaf.Grain.SetAsync(it.Key, await ValueOfAsync(mode, 1));
        it.Leaf.Wal[1].Rewrite(record => record is { IsPrepared: false, Delta: null } && record.Key == it.Key
            ? record with { OriginClusterId = "home", Mode = isBeforeItWasDeclared ? LatticeMergeMode.LwwRegister : record.Mode }
            : record);

        await HoldsAsync(it, 1, how);
    }

    /// <summary>A change that the peer made before the sum was written here, and that is not in it, comes later. It counts.</summary>
    [Test]
    public async Task A_peers_change_that_is_older_than_the_sum_and_not_in_it_counts(
        [ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values] bool hadValue, [Values("", "opens", "stores and opens")] string between, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        if (hadValue)
            await it.WriteAsync(it.Key, 8);
        var madeAt = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        await Task.Delay(20);
        await TakeWholeStateAsync(it, mode, hadValue ? [8, 1] : [1]);
        if (between.StartsWith("stores"))
            await StoreSnapshotAsync(it);
        if (between.EndsWith("opens"))
            await OpenOnceMoreAsync(it);

        using (LatticeOriginContext.With(Peer))
        using (LatticeHlcOverrideContext.With(madeAt))
            await it.WriteAsync(it.Key, 2);

        await HoldsAsync(it, hadValue ? 11 : 3, how);
    }

    /// <summary>
    /// The key had been deleted before the state came. What the peer changed before the delete stays gone, and what it changed after that counts, also if the state is newer than both.
    /// </summary>
    [Test]
    public async Task A_peers_change_from_before_a_delete_stays_gone_under_a_whole_state(
        [ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values] bool isFromBeforeTheDelete, [Values("", "opens", "stores and opens")] string between, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var before = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        await Task.Delay(20);
        await it.DeleteAsync();
        await Task.Delay(20);
        var after = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        await Task.Delay(20);
        await TakeWholeStateAsync(it, mode, 1);
        it.Leaf.Wal[1].Rewrite(record => record is { Kind: MutationKind.Set, IsPrepared: false, Delta: null } && record.Key == it.Key ? record with { Mode = mode } : record);
        if (between.StartsWith("stores"))
            await StoreSnapshotAsync(it);
        if (between.EndsWith("opens"))
            await OpenOnceMoreAsync(it);

        using (LatticeOriginContext.With(Peer))
        using (LatticeHlcOverrideContext.With(isFromBeforeTheDelete ? before : after))
            await it.WriteAsync(it.Key, 2);

        await HoldsAsync(it, isFromBeforeTheDelete ? 1 : 3, how);
    }

    /// <summary>The state comes twice, with a batch (4) and a change of the peer (2) between, and the second has neither. A delete after that takes all.</summary>
    [Test]
    public async Task A_whole_state_that_comes_twice_changes_nothing_more(
        [ValueSource(nameof(DeclaredKinds))] LatticeMergeMode mode, [Values] bool isOpenOverBoth, [Values] bool isDeletedAfterwards, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(mode, undeclared: false);
        await it.OpenAsync();
        await it.WriteAsync(it.Key, 8);
        var madeAt = HybridLogicalClock.Tick(await it.Leaf.Grain.GetClockAsync());
        var batch = Guid.NewGuid();
        await it.PrepareAsync(batch, 4);
        await Task.Delay(20);
        await TakeWholeStateAsync(it, mode, 8, 1);
        using (LatticeOriginContext.With(Peer))
        using (LatticeHlcOverrideContext.With(madeAt))
            await it.WriteAsync(it.Key, 2);
        if (!isOpenOverBoth)
            await it.CommitAsync(batch);

        await TakeWholeStateAsync(it, mode, isOpenOverBoth ? [8, 1, 2] : [8, 1, 2, 4]);
        it.Leaf.Wal[1].Rewrite(record => record is { Kind: MutationKind.Set, IsPrepared: false, Delta: null } && record.Key == it.Key ? record with { Mode = mode } : record);
        if (isOpenOverBoth)
            await it.CommitAsync(batch);
        if (isDeletedAfterwards)
            await it.DeleteAsync();

        await HoldsAsync(it, isDeletedAfterwards ? null : 15, how);
    }
}
