using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Replication.Tests;

/// <summary>
/// A receiver bootstrapped while an origin saga's decision has aged out over a
/// stranded prepare (issue #4481). The saga committed and its terminal drained
/// keyA, but keyB's bucket was never drained; the decision's tombstone then
/// outlived <c>TxDecisionRetention</c>, so the frozen registry snapshot reports
/// the saga as <see cref="TxStatus.Indeterminate"/>. The export must ship the
/// saga whole: the receiver's registry has no row for it, so a keyB shipped as a
/// prepared row would read as in flight there and serve its pre-saga value
/// beside keyA's post-saga value, with nothing on either side ever repairing it.
/// </summary>
public partial class BootstrapAtomicVisibilityTests
{
    private static (string KeyA, string KeyB) AgedKeysOnDistinctShards()
    {
        const string keyA = "stranded-alpha";
        var shardA = LatticeSharding.GetShardIndex(keyA, LatticeConstants.DefaultShardCount);
        for (var i = 0; i < 1000; i++)
        {
            var candidate = $"stranded-beta-{i}";
            if (LatticeSharding.GetShardIndex(candidate, LatticeConstants.DefaultShardCount) != shardA)
            {
                return (keyA, candidate);
            }
        }

        throw new InvalidOperationException("could not find two keys on distinct shards");
    }

    /// <summary>
    /// Replays an export onto a fresh receiver tree through the same apply seam
    /// the bootstrap coordinator drives: committed rows as replicated writes,
    /// prepared rows into the receiver's pending buckets.
    /// </summary>
    private async Task ReplayOntoReceiverAsync(string receiverTree, IEnumerable<SnapshotEntry> entries)
    {
        var apply = _cluster.Client.GetGrain<IReplicationApplyGrain>(receiverTree);
        foreach (var entry in entries)
        {
            if (entry.IsPrepared)
            {
                await apply.ApplyPreparedSetAsync(
                    entry.Key, entry.Value, entry.Timestamp, ClusterId, sourceVectorClock: null,
                    expiresAtTicks: entry.ExpiresAtTicks, entry.TransactionId,
                    atomicBatchSize: entry.AtomicBatchSize, atomicBatchIndex: entry.AtomicBatchIndex);
            }
            else
            {
                await apply.ApplySetAsync(
                    entry.Key, entry.Value, entry.Timestamp, ClusterId, sourceVectorClock: null,
                    expiresAtTicks: entry.ExpiresAtTicks);
            }
        }
    }

    [Test]
    public async Task Receiver_bootstrapped_over_an_aged_out_commit_with_a_stranded_prepare_serves_the_saga_whole()
    {
        const string receiverTree = "snap-stranded-receiver";
        var (keyA, keyB) = AgedKeysOnDistinctShards();
        var sourceHlc = Hlc(3_000);
        var txid = Guid.NewGuid();

        var source = _cluster.Client.GetGrain<IReplicationApplyGrain>(AgedTree);
        await source.ApplyPreparedSetAsync(
            keyA, new byte[] { 1 }, sourceHlc, ClusterId, sourceVectorClock: null,
            expiresAtTicks: 0, txid, atomicBatchSize: 2, atomicBatchIndex: 0);
        await source.ApplyPreparedSetAsync(
            keyB, new byte[] { 2 }, sourceHlc, ClusterId, sourceVectorClock: null,
            expiresAtTicks: 0, txid, atomicBatchSize: 2, atomicBatchIndex: 1);

        // The saga commits and its terminal reaches keyA's shard only, so keyB's
        // bucket is stranded; then the decision ages out of the readable window.
        var shardA = LatticeSharding.GetShardIndex(keyA, LatticeConstants.DefaultShardCount);
        await source.ApplyTxTerminalAsync(txid, committed: true, shardIndex: shardA, Hlc(3_100), ClusterId);
        var registry = _cluster.Client.GetGrain<ITxRegistryGrain>(AgedTree);
        await registry.ForgetAsync(txid);
        await Task.Delay(TimeSpan.FromMilliseconds(700));

        var snapshot = await registry.SnapshotAsync();
        var sourceLattice = _cluster.Client.GetGrain<ILattice>(AgedTree);
        await Assert.MultipleAsync(async () =>
        {
            Assert.That(snapshot.TryGetValue(txid, out var aged) ? aged : TxStatus.InFlight,
                Is.EqualTo(TxStatus.Indeterminate), "precondition: the decision has aged out while its row is stored");
            Assert.That(await sourceLattice.GetAsync(keyA), Is.EqualTo(new byte[] { 1 }),
                "precondition: the terminal drained keyA on the source");
        });

        var stream = await _provider.ExportAsync(AgedTree, HybridLogicalClock.Zero);
        var entries = (await DrainAsync(stream)).Where(e => e.Key == keyA || e.Key == keyB).ToList();
        await ReplayOntoReceiverAsync(receiverTree, entries);

        var receiver = _cluster.Client.GetGrain<ILattice>(receiverTree);
        var receivedA = await receiver.GetAsync(keyA);
        var receivedB = await receiver.GetAsync(keyB);
        Assert.Multiple(() =>
        {
            Assert.That(receivedA, Is.EqualTo(new byte[] { 1 }), "keyA arrives post-saga");
            Assert.That(receivedB, Is.EqualTo(new byte[] { 2 }),
                "keyB must arrive post-saga beside keyA: the recorded verdict behind the aged-out row is a commit");
        });
    }

    /// <summary>
    /// Issue #7103: a row that an aborted batch had left in place belongs in the export, or a receiver deletes
    /// its copy of it. The registry no longer reports the old decision, but it has the abort on record, so a
    /// plain read finds the row as well (issue #7118).
    /// </summary>
    [Test]
    public async Task Export_ships_the_row_behind_a_stranded_prepare_of_an_aged_out_abort()
    {
        const string key = "stranded-abort";
        var (tree, registry) = await WriteRowsAsync(key);
        var txid = await PrepareAsync(key);
        await registry.MarkAbortedAsync(txid);
        await AgeOutAsync(registry, txid);
        Assert.That(await tree.GetAsync(key), Is.EqualTo(new byte[] { 5 }));

        Assert.That(await ExportedRowsAsync(key), Is.EqualTo(new[] { (false, (byte)5, Hlc(5_500)) }));
    }

    /// <summary>
    /// Issue #7103: the scan finds the row, and then a batch commits a new value whose delivery does not
    /// come and whose decision ages out. The export must not leave the key out. It reads the new value, because
    /// the decision is still on record. The leaf ends such a batch by itself once it reads its log
    /// again, which a timer makes it do at any time, so the test keeps it from that.
    /// </summary>
    [Test]
    public async Task Export_ships_a_key_it_found_when_a_later_batch_commits_and_its_decision_ages_out()
    {
        const string key = "stranded-later";
        var (tree, registry) = await WriteRowsAsync(key);
        var prepared = 0;
        byte[]? plain = [0];
        LeafSettlementHold.Armed = true;
        _provider.BeforeCommittedEntryForTesting = async next =>
        {
            if (next != key || Interlocked.Exchange(ref prepared, 1) != 0)
                return;

            var txid = await PrepareAsync(key);
            await registry.MarkCommittedAsync(txid);
            await AgeOutAsync(registry, txid);
            plain = await tree.GetAsync(key);
        };
        try
        {
            var rows = await ExportedRowsAsync(key);

            Assert.That(plain, Is.EqualTo(new byte[] { 6 }), "a plain read finds what the batch has committed");
            // The last pass adds what batches have committed since the export began, here the same value again.
            Assert.That(rows, Is.EqualTo(new[] { (false, (byte)6, Hlc(5_600)), (false, (byte)6, Hlc(5_600)) }));
        }
        finally
        {
            LeafSettlementHold.Armed = false;
            _provider.BeforeCommittedEntryForTesting = null;
        }
    }

    /// <summary>
    /// While armed, a leaf that asks for a decision in order to end a batch by itself gets no answer. It then
    /// leaves the batch as it is.
    /// </summary>
    private sealed class LeafSettlementHold : IIncomingGrainCallFilter
    {
        internal static volatile bool Armed;

        public Task Invoke(IIncomingGrainCallContext context) =>
            Armed && context.InterfaceMethod?.Name == nameof(ITxRegistryGrain.GetStatusForSettlementAsync)
                && context.SourceId?.Type.ToString()?.Contains("bplusleaf", StringComparison.OrdinalIgnoreCase) == true
                ? throw new TimeoutException("Held by the test.")
                : context.Invoke();
    }

    private async Task<(ILattice Tree, ITxRegistryGrain Registry)> WriteRowsAsync(string key)
    {
        var source = _cluster.Client.GetGrain<IReplicationApplyGrain>(AgedTree);
        foreach (var written in new[] { "a-first", "stranded-aaa", key })
        {
            await source.ApplySetAsync(written, new byte[] { 5 }, Hlc(5_500), ClusterId, sourceVectorClock: null, expiresAtTicks: 0);
        }

        return (_cluster.Client.GetGrain<ILattice>(AgedTree), _cluster.Client.GetGrain<ITxRegistryGrain>(AgedTree));
    }

    /// <summary>Prepares a new value for the key in a batch of its own. No end of the batch is delivered.</summary>
    private async Task<Guid> PrepareAsync(string key)
    {
        var txid = Guid.NewGuid();
        await _cluster.Client.GetGrain<IReplicationApplyGrain>(AgedTree).ApplyPreparedSetAsync(
            key, new byte[] { 6 }, Hlc(5_600), ClusterId, sourceVectorClock: null,
            expiresAtTicks: 0, txid, atomicBatchSize: 1, atomicBatchIndex: 0);
        return txid;
    }

    private static async Task AgeOutAsync(ITxRegistryGrain registry, Guid txid)
    {
        await registry.ForgetAsync(txid);
        await TestPoll.UntilAsync(
            async () => (await registry.SnapshotAsync()).GetValueOrDefault(txid) == TxStatus.Indeterminate,
            "the decision to age out while its row is stored", timeout: TimeSpan.FromSeconds(20));
    }

    private async Task<List<(bool IsPrepared, byte Value, HybridLogicalClock Timestamp)>> ExportedRowsAsync(string key)
    {
        var stream = await _provider.ExportAsync(AgedTree, HybridLogicalClock.Zero);
        return [.. (await DrainAsync(stream)).Where(entry => entry.Key == key).Select(row => (row.IsPrepared, row.Value[0], row.Timestamp))];
    }

    [Test]
    public async Task Re_bootstrap_over_a_populated_receiver_deletes_a_key_a_recorded_commit_deleted()
    {
        // The receiver already holds older values for both keys - a peer that
        // fell off the log re-bootstraps over its existing copy, which the
        // bootstrap drain does not clear. The saga set keyA and deleted keyB;
        // keyB's prepared delete is the stranded bucket. Shipping the
        // committed delete as an absence would leave keyB's older value beside
        // keyA's post-saga value.
        const string receiverTree = "snap-stranded-delete-receiver";
        const string sourceCluster = "snap-stranded-delete-origin";
        var (keyA, keyB) = AgedKeysOnDistinctShards();
        keyA += "-del";
        keyB += "-del";
        while (LatticeSharding.GetShardIndex(keyA, LatticeConstants.DefaultShardCount)
            == LatticeSharding.GetShardIndex(keyB, LatticeConstants.DefaultShardCount))
        {
            keyB += "x";
        }

        var txid = Guid.NewGuid();
        var source = _cluster.Client.GetGrain<IReplicationApplyGrain>(AgedTree);
        await source.ApplyPreparedSetAsync(
            keyA, new byte[] { 1 }, Hlc(4_000), ClusterId, sourceVectorClock: null,
            expiresAtTicks: 0, txid, atomicBatchSize: 2, atomicBatchIndex: 0);
        await source.ApplyPreparedDeleteAsync(
            keyB, Hlc(4_000), ClusterId, sourceVectorClock: null, txid, atomicBatchSize: 2, atomicBatchIndex: 1);
        var shardA = LatticeSharding.GetShardIndex(keyA, LatticeConstants.DefaultShardCount);
        await source.ApplyTxTerminalAsync(txid, committed: true, shardIndex: shardA, Hlc(4_100), ClusterId);
        var registry = _cluster.Client.GetGrain<ITxRegistryGrain>(AgedTree);
        await registry.ForgetAsync(txid);
        await Task.Delay(TimeSpan.FromMilliseconds(700));

        var applier = _cluster.Silos.OfType<Orleans.TestingHost.InProcessSiloHandle>().First()
            .SiloHost.Services.GetRequiredService<IReplicationApplier>();
        var receiver = _cluster.Client.GetGrain<ILattice>(receiverTree);
        foreach (var (key, value) in new[] { (keyA, (byte)8), (keyB, (byte)9) })
        {
            await applier.ApplyAsync(new WalRecord
            {
                TreeId = receiverTree,
                Op = MutationKind.Set,
                Key = key,
                Value = new[] { value },
                Timestamp = Hlc(1_000),
                OriginClusterId = sourceCluster,
            });
        }

        Assert.That(await receiver.GetAsync(keyB), Is.EqualTo(new byte[] { 9 }), "precondition: the receiver holds keyB's older value");

        var stream = await _provider.ExportAsync(AgedTree, HybridLogicalClock.Zero);
        var entries = (await DrainAsync(stream)).Where(e => e.Key == keyA || e.Key == keyB).ToList();
        using (LatticeBootstrapApplyContext.BeginScope())
        {
            foreach (var entry in entries)
            {
                if (Orleans.Lattice.Replication.Grains.LatticeBootstrapCoordinatorGrain.ToSnapshotWalRecord(
                        entry, receiverTree, sourceCluster, LatticeMergeMode.LwwRegister) is { } record)
                {
                    await applier.ApplyAsync(record);
                }
            }
        }

        var receivedA = await receiver.GetAsync(keyA);
        var receivedB = await receiver.GetAsync(keyB);
        Assert.Multiple(() =>
        {
            Assert.That(receivedA, Is.EqualTo(new byte[] { 1 }), "keyA arrives post-saga");
            Assert.That(receivedB, Is.Null, "keyB's delete must reach the receiver beside keyA's write");
        });
    }

    [Test]
    public async Task Re_bootstrap_over_a_populated_receiver_deletes_a_key_a_committed_saga_deleted_before_its_terminal_drained()
    {
        // The frozen registry view records the saga as Committed (its decision
        // is still inside the retention window), but its terminal reached only
        // keyA's shard, so keyB's prepared delete still sits in a pending bucket.
        // The committed pass reads keyB as absent and emits nothing, so unless
        // the prepared pass ships the delete as a committed tombstone the
        // receiver keeps keyB's older value (#4504).
        const string tree = "snap-committed-pending-delete";
        const string receiverTree = "snap-committed-pending-delete-receiver";
        const string sourceCluster = "snap-committed-pending-delete-origin";
        var (keyA, keyB) = AgedKeysOnDistinctShards();
        keyA += "-cpd";
        keyB += "-cpd";
        while (LatticeSharding.GetShardIndex(keyA, LatticeConstants.DefaultShardCount)
            == LatticeSharding.GetShardIndex(keyB, LatticeConstants.DefaultShardCount))
        {
            keyB += "x";
        }

        var txid = Guid.NewGuid();
        var source = _cluster.Client.GetGrain<IReplicationApplyGrain>(tree);
        await source.ApplyPreparedSetAsync(
            keyA, new byte[] { 1 }, Hlc(5_000), ClusterId, sourceVectorClock: null,
            expiresAtTicks: 0, txid, atomicBatchSize: 2, atomicBatchIndex: 0);
        await source.ApplyPreparedDeleteAsync(
            keyB, Hlc(5_000), ClusterId, sourceVectorClock: null, txid, atomicBatchSize: 2, atomicBatchIndex: 1);
        var shardA = LatticeSharding.GetShardIndex(keyA, LatticeConstants.DefaultShardCount);
        await source.ApplyTxTerminalAsync(txid, committed: true, shardIndex: shardA, Hlc(5_100), ClusterId);

        var registrySnapshot = await _cluster.Client.GetGrain<ITxRegistryGrain>(tree).SnapshotAsync();
        Assert.That(registrySnapshot.TryGetValue(txid, out var decided) ? decided : TxStatus.InFlight,
            Is.EqualTo(TxStatus.Committed), "precondition: the frozen registry view records the saga as committed");

        var applier = _cluster.Silos.OfType<Orleans.TestingHost.InProcessSiloHandle>().First()
            .SiloHost.Services.GetRequiredService<IReplicationApplier>();
        var receiver = _cluster.Client.GetGrain<ILattice>(receiverTree);
        foreach (var (key, value) in new[] { (keyA, (byte)8), (keyB, (byte)9) })
        {
            await applier.ApplyAsync(new WalRecord
            {
                TreeId = receiverTree,
                Op = MutationKind.Set,
                Key = key,
                Value = new[] { value },
                Timestamp = Hlc(1_000),
                OriginClusterId = sourceCluster,
            });
        }

        Assert.That(await receiver.GetAsync(keyB), Is.EqualTo(new byte[] { 9 }), "precondition: the receiver holds keyB's older value");

        var stream = await _provider.ExportAsync(tree, HybridLogicalClock.Zero);
        var entries = (await DrainAsync(stream)).Where(e => e.Key == keyA || e.Key == keyB).ToList();

        using (LatticeBootstrapApplyContext.BeginScope())
        {
            foreach (var entry in entries)
            {
                if (Orleans.Lattice.Replication.Grains.LatticeBootstrapCoordinatorGrain.ToSnapshotWalRecord(
                        entry, receiverTree, sourceCluster, LatticeMergeMode.LwwRegister) is { } record)
                {
                    await applier.ApplyAsync(record);
                }
            }
        }

        var receivedA = await receiver.GetAsync(keyA);
        var receivedB = await receiver.GetAsync(keyB);
        Assert.Multiple(() =>
        {
            Assert.That(receivedA, Is.EqualTo(new byte[] { 1 }), "keyA arrives post-saga");
            Assert.That(entries.Where(e => e.Key == keyB),
                Has.Some.Matches<SnapshotEntry>(e => e.IsTombstone && !e.IsPrepared && e.Timestamp == Hlc(5_000)),
                "keyB's committed delete must ship as a committed tombstone row at the saga's prepare HLC");
            Assert.That(receivedB, Is.Null, "keyB's committed delete must reach the receiver beside keyA's write");
        });
    }
}
