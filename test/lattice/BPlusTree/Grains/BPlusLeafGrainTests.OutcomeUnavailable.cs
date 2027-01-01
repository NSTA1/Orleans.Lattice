using NSubstitute;
using Orleans.Lattice;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #2215. A read of a key under a prepared saga mutation must ask the
/// per-tree registry for the saga's outcome, and when that call fails in
/// transport the read throws the typed, retryable
/// <see cref="LatticeTransactionOutcomeUnavailableException"/> - never the raw
/// transport exception and never a guessed value. Each discriminator below
/// fails on the unfixed code (the raw <see cref="TimeoutException"/> escapes,
/// which the <c>Throws.TypeOf</c> constraint rejects) and passes with the fix.
/// <para>
/// The guards pin the unchanged half of the rule: a registry that answers
/// <see cref="TxStatus.Indeterminate"/> still hides the key, and a fault that is
/// not a transport failure propagates as itself.
/// </para>
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static (BPlusLeafGrain Grain, ITxRegistryGrain Registry) BuildLeafWithFailingRegistry(Exception fault)
    {
        var (grain, registry) = BuildLeafWithRegistry(TxStatus.Committed);
        registry.GetStatusAsync(Arg.Any<Guid>()).Returns(Task.FromException<TxStatus>(fault));
        registry.GetStatusManyAsync(Arg.Any<IReadOnlyList<Guid>>())
            .Returns(Task.FromException<Dictionary<Guid, TxStatus>>(fault));
        return (grain, registry);
    }

    private static void AssertOutcomeUnavailable(
        LatticeTransactionOutcomeUnavailableException? ex, Guid txid, string? key, Exception fault)
    {
        Assert.That(ex, Is.Not.Null);
        Assert.Multiple(() =>
        {
            Assert.That(ex!.TreeId, Is.EqualTo(SnapshotPrecedenceTreeId));
            Assert.That(ex.Key, Is.EqualTo(key));
            Assert.That(ex.KeyCount, Is.EqualTo(1));
            Assert.That(ex.TransactionIds, Is.EqualTo(new[] { txid }));
            Assert.That(ex.InnerException, Is.SameAs(fault));
        });
    }

    // ---- discriminators: single-key paths (ResolvePendingStatusAsync) ----

    [Test]
    public async Task GetAsync_with_an_unreachable_registry_throws_outcome_unavailable_not_a_raw_timeout()
    {
        LatticeRegistrySnapshotContext.Current = null;
        var fault = new TimeoutException("registry response timeout");
        var (grain, _) = BuildLeafWithFailingRegistry(fault);
        var txid = Guid.NewGuid();
        await SeedPreparedOverrideAsync(grain, txid);

        var ex = Assert.ThrowsAsync(Is.TypeOf<LatticeTransactionOutcomeUnavailableException>(),
            async () => await grain.GetAsync("k")) as LatticeTransactionOutcomeUnavailableException;

        AssertOutcomeUnavailable(ex, txid, "k", fault);
    }

    [Test]
    public async Task GetWithVersionAsync_with_an_unreachable_registry_throws_outcome_unavailable_not_a_raw_timeout()
    {
        LatticeRegistrySnapshotContext.Current = null;
        var fault = new TimeoutException("registry response timeout");
        var (grain, _) = BuildLeafWithFailingRegistry(fault);
        var txid = Guid.NewGuid();
        await SeedPreparedOverrideAsync(grain, txid);

        var ex = Assert.ThrowsAsync(Is.TypeOf<LatticeTransactionOutcomeUnavailableException>(),
            async () => await grain.GetWithVersionAsync("k")) as LatticeTransactionOutcomeUnavailableException;

        AssertOutcomeUnavailable(ex, txid, "k", fault);
    }

    [Test]
    public async Task ExistsAsync_with_an_unreachable_registry_throws_outcome_unavailable_not_a_raw_timeout()
    {
        LatticeRegistrySnapshotContext.Current = null;
        var fault = new TimeoutException("registry response timeout");
        var (grain, _) = BuildLeafWithFailingRegistry(fault);
        var txid = Guid.NewGuid();
        await SeedPreparedOverrideAsync(grain, txid);

        var ex = Assert.ThrowsAsync(Is.TypeOf<LatticeTransactionOutcomeUnavailableException>(),
            async () => await grain.ExistsAsync("k")) as LatticeTransactionOutcomeUnavailableException;

        AssertOutcomeUnavailable(ex, txid, "k", fault);
    }

    [Test]
    public async Task GetAsync_with_an_unavailable_registry_silo_throws_outcome_unavailable()
    {
        // An OrleansException-family transport failure is translated exactly as
        // a response timeout is.
        LatticeRegistrySnapshotContext.Current = null;
        var fault = new SiloUnavailableException("registry silo gone");
        var (grain, _) = BuildLeafWithFailingRegistry(fault);
        var txid = Guid.NewGuid();
        await SeedPreparedOverrideAsync(grain, txid);

        var ex = Assert.ThrowsAsync(Is.TypeOf<LatticeTransactionOutcomeUnavailableException>(),
            async () => await grain.GetAsync("k")) as LatticeTransactionOutcomeUnavailableException;

        AssertOutcomeUnavailable(ex, txid, "k", fault);
    }

    // ---- discriminators: scan path (SnapshotPendingForReadAsync) ----

    [Test]
    public async Task GetManyAsync_with_an_unreachable_registry_throws_outcome_unavailable_not_a_raw_timeout()
    {
        LatticeRegistrySnapshotContext.Current = null;
        var fault = new TimeoutException("registry response timeout");
        var (grain, _) = BuildLeafWithFailingRegistry(fault);
        var txid = Guid.NewGuid();
        await SeedPreparedOverrideAsync(grain, txid);

        var ex = Assert.ThrowsAsync(Is.TypeOf<LatticeTransactionOutcomeUnavailableException>(),
            async () => await grain.GetManyAsync(["k"])) as LatticeTransactionOutcomeUnavailableException;

        AssertOutcomeUnavailable(ex, txid, key: null, fault);
    }

    [Test]
    public async Task GetKeysAsync_with_an_unreachable_registry_throws_outcome_unavailable_not_a_raw_timeout()
    {
        LatticeRegistrySnapshotContext.Current = null;
        var fault = new TimeoutException("registry response timeout");
        var (grain, _) = BuildLeafWithFailingRegistry(fault);
        var txid = Guid.NewGuid();
        await SeedPreparedOverrideAsync(grain, txid);

        var ex = Assert.ThrowsAsync(Is.TypeOf<LatticeTransactionOutcomeUnavailableException>(),
            async () => await grain.GetKeysAsync()) as LatticeTransactionOutcomeUnavailableException;

        AssertOutcomeUnavailable(ex, txid, key: null, fault);
    }

    // ---- guards: pass on both arms ----

    /// <summary>
    /// Nobody can say how the batch ended, and nothing is on record. v10.6.0 answered that the key is not there, so an increase started from nothing. It lasts only until the answer can be had.
    /// </summary>
    [Test]
    public async Task Read_by_key_refuses_while_nobody_knows_how_the_batch_ended_and_a_scan_leaves_the_key_out()
    {
        LatticeRegistrySnapshotContext.Current = null;
        var (grain, registry) = BuildLeafWithRegistry(TxStatus.Indeterminate);
        registry.GetStatusManyAsync(Arg.Any<IReadOnlyList<Guid>>()).Returns(call => call.Arg<IReadOnlyList<Guid>>().ToDictionary(static id => id, static _ => TxStatus.Indeterminate));
        registry.GetRecordedStatusManyAsync(Arg.Any<IReadOnlyList<Guid>>()).Returns(static call => call.Arg<IReadOnlyList<Guid>>().ToDictionary(static id => id, static _ => TxStatus.InFlight));
        var txid = Guid.NewGuid();
        await SeedPreparedOverrideAsync(grain, txid);
        Func<Task>[] reads =
        [
            () => grain.GetAsync("k"), () => grain.ExistsAsync("k"), () => grain.GetWithVersionAsync("k"), () => grain.GetManyAsync(["k"]),
            () => grain.GetOrSetAsync("k", [7]),
        ];
        foreach (var read in reads)
        {
            var refused = Assert.ThrowsAsync<LatticeTransactionOutcomeUnavailableException>(() => read());
            Assert.That((refused!.Key, refused.TransactionIds.Single()), Is.EqualTo(("k", txid)));
        }

        Assert.That(await grain.GetKeysAsync(), Is.Empty);
        Assert.That(await grain.CountAsync(), Is.Zero);
        Assert.That(await grain.GetVisibleRawEntriesAsync(["k"]), Is.EqualTo(new LwwEntry?[] { null }), "what views and tree copies read");

        registry.GetStatusAsync(txid).Returns(TxStatus.Aborted);
        Assert.That(await grain.GetAsync("k"), Is.Not.Null, "the row, once the answer is known");
    }

    [Test]
    public async Task GetAsync_with_a_non_transport_registry_fault_propagates_the_fault_unchanged()
    {
        // Only a transport failure is translated: a genuine registry fault is not
        // a statement that the outcome is merely unavailable.
        LatticeRegistrySnapshotContext.Current = null;
        var fault = new InvalidOperationException("registry bug");
        var (grain, _) = BuildLeafWithFailingRegistry(fault);
        await SeedPreparedOverrideAsync(grain, Guid.NewGuid());

        var ex = Assert.ThrowsAsync<InvalidOperationException>(async () => await grain.GetAsync("k"));
        Assert.That(ex, Is.SameAs(fault));
    }

    [Test]
    public async Task GetManyAsync_with_a_cancelled_registry_call_propagates_the_cancellation()
    {
        LatticeRegistrySnapshotContext.Current = null;
        var fault = new OperationCanceledException("cancelled");
        var (grain, _) = BuildLeafWithFailingRegistry(fault);
        await SeedPreparedOverrideAsync(grain, Guid.NewGuid());

        Assert.That(async () => await grain.GetManyAsync(["k"]), Throws.InstanceOf<OperationCanceledException>());
    }

    [Test]
    public async Task GetAsync_with_an_unreachable_registry_on_a_key_without_a_prepare_does_not_consult_it()
    {
        // The registry is only asked when the result depends on it.
        LatticeRegistrySnapshotContext.Current = null;
        var (grain, registry) = BuildLeafWithFailingRegistry(new TimeoutException("down"));
        await grain.SetAsync("plain", [9]);

        Assert.That(await grain.GetAsync("plain"), Is.EqualTo(new byte[] { 9 }));
        await registry.DidNotReceive().GetStatusAsync(Arg.Any<Guid>());
    }
}
