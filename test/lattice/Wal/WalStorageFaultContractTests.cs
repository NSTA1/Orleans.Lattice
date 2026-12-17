using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.Wal;

/// <summary>
/// Issue #6863: a transient storage fault on the WAL append path reached every
/// write verb's caller as the provider's own exception type - on Azure Table
/// storage a raw <c>TableTransactionFailedException</c>, or a bare
/// <see cref="TimeoutException"/> for the issue #5810 phase-2 refusal - so a
/// caller had to know the backend to tell a retryable stall from a failure. A
/// fault the provider classifies as transient now reaches the caller as a
/// <see cref="LatticeSaturatedException"/> carrying
/// <see cref="LatticeSaturationSource.WalStorageFault"/>, with the provider's
/// exception kept as the inner exception. A non-transient fault is unchanged.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class WalStorageFaultContractTests
{
    private static readonly FaultingWalStorageProvider Wal = new();

    // More than the shard root's own attempts at a leaf dispatch, so the fault outlasts them.
    private const int Attempts = 16;

    // Trees whose flush deadline is short, so a hung append is abandoned quickly.
    private const string DeadlineTree = "storage-fault-deadline";
    private const string DeadlineRetriedTree = "storage-fault-deadline-retried";
    private static readonly TimeSpan ShortFlushTimeout = TimeSpan.FromMilliseconds(300);

    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void TearDown() => Wal.Disarm();

    [Test]
    public async Task SetAsync_transient_storage_fault_surfaces_as_storage_fault_refusal_with_provider_inner()
    {
        var tree = await WarmTreeAsync("storage-fault-set");
        Wal.FailNextAppends("storage-fault-set", Attempts, () => new IOException("simulated 500 OperationTimedOut"));

        var thrown = await CatchAsync(() => tree.SetAsync("k", [1]));

        AssertStorageFault(thrown, typeof(IOException));
        Wal.Disarm();
        await tree.SetAsync("k", [2]);
        Assert.That(await tree.GetAsync("k"), Is.EqualTo(new byte[] { 2 }), "the shard recovers once the store does");
    }

    [Test]
    public async Task SetAsync_phase_two_refusal_timeout_surfaces_as_storage_fault_refusal_not_bare_timeout()
    {
        var tree = await WarmTreeAsync("storage-fault-refusal");
        Wal.FailNextAppends("storage-fault-refusal", Attempts,
            () => new TimeoutException("Phase-2 commit for partition 'p' was refused ... the write may be retried (issue #5810)."));

        var thrown = await CatchAsync(() => tree.SetAsync("k", [1]));

        AssertStorageFault(thrown, typeof(TimeoutException));
    }

    [Test]
    public async Task SetManyAsync_transient_storage_fault_surfaces_as_storage_fault_refusal_with_provider_inner()
    {
        var tree = await WarmTreeAsync("storage-fault-set-many");
        Wal.FailNextAppends("storage-fault-set-many", Attempts, () => new IOException("simulated 500 OperationTimedOut"));

        var thrown = await CatchAsync(() => tree.SetManyAsync(
        [
            new("a", [1]),
            new("b", [2]),
            new("c", [3]),
        ]));

        Assert.That(thrown, Is.TypeOf<LatticeSaturatedException>(), thrown?.ToString());
        Assert.That(((LatticeSaturatedException)thrown!).SaturationSource, Is.EqualTo(LatticeSaturationSource.WalStorageFault));
        Assert.That(FindStorageFault(thrown)?.InnerException, Is.TypeOf<IOException>());
    }

    [Test]
    public async Task SetManyAtomicAsync_transient_storage_fault_surfaces_as_saturation_carrying_the_storage_fault()
    {
        var tree = await WarmTreeAsync("storage-fault-atomic");
        Wal.FailNextAppends("storage-fault-atomic", Attempts, () => new IOException("simulated 500 OperationTimedOut"));

        var thrown = await CatchAsync(() => tree.SetManyAtomicAsync(
        [
            new("a", [1]),
            new("b", [2]),
        ]));

        Assert.That(thrown, Is.InstanceOf<LatticeSaturatedException>(), thrown?.ToString());
        var storageFault = FindStorageFault(thrown);
        Assert.That(storageFault, Is.Not.Null, "the storage-fault refusal is in the chain: " + thrown);
        Assert.That(storageFault!.InnerException, Is.TypeOf<IOException>());
        Assert.That(thrown!.Message, Does.Contain("transient storage fault").And.Contain("NextIndex"),
            "the saga's own refusal describes the storage fault, not a saturation signal");
        Assert.That(thrown.Message, Does.Not.Contain("stayed Saturated"));
    }

    [Test]
    public async Task SetAsync_single_transient_storage_fault_is_still_retried_inside_the_shard_root()
    {
        var tree = await WarmTreeAsync("storage-fault-retried");
        Wal.FailNextAppends("storage-fault-retried", 1, () => new TimeoutException("Phase-2 commit ... was refused (issue #5810)."));

        await tree.SetAsync("k", [1]);

        Assert.That(await tree.GetAsync("k"), Is.EqualTo(new byte[] { 1 }));
    }

    [Test]
    public async Task SetAsync_flush_deadline_surfaces_as_storage_fault_refusal_not_bare_timeout()
    {
        var tree = await WarmTreeAsync(DeadlineTree);
        Wal.HangNextAppends(DeadlineTree, Attempts);

        var thrown = await CatchAsync(() => tree.SetAsync("k", [1]));

        AssertStorageFault(thrown, typeof(TimeoutException));
        Assert.That(thrown!.InnerException!.Message, Does.Contain(nameof(LatticeOptions.WalFlushTimeout)));
    }

    [Test]
    public async Task SetAsync_single_flush_deadline_is_still_retried_inside_the_shard_root()
    {
        var tree = await WarmTreeAsync(DeadlineRetriedTree);
        Wal.HangNextAppends(DeadlineRetriedTree, 1);

        await tree.SetAsync("k", [1]);

        Assert.That(await tree.GetAsync("k"), Is.EqualTo(new byte[] { 1 }));
    }

    [Test]
    public async Task SetAsync_non_transient_storage_fault_still_surfaces_as_a_failure()
    {
        var tree = await WarmTreeAsync("storage-fault-permanent");
        Wal.FailNextAppends("storage-fault-permanent", Attempts, () => new InvalidDataException("simulated 400 payload too large"));

        var thrown = await CatchAsync(() => tree.SetAsync("k", [1]));

        Assert.That(thrown, Is.TypeOf<InvalidDataException>(), thrown?.ToString());
    }

    private static void AssertStorageFault(Exception? thrown, Type innerType)
    {
        Assert.That(thrown, Is.TypeOf<LatticeSaturatedException>(), thrown?.ToString());
        var refusal = (LatticeSaturatedException)thrown!;
        Assert.Multiple(() =>
        {
            Assert.That(refusal.SaturationSource, Is.EqualTo(LatticeSaturationSource.WalStorageFault));
            Assert.That(refusal.InnerException, Is.TypeOf(innerType));
            Assert.That(refusal.Message, Does.Contain("outcome is unknown"));
            Assert.That(refusal.WriteOutcomeUnknown, Is.True, "the property survives the grain boundary");
        });
    }

    private static LatticeSaturatedException? FindStorageFault(Exception? thrown)
    {
        for (var e = thrown; e is not null; e = e.InnerException)
        {
            if (e is LatticeSaturatedException { SaturationSource: LatticeSaturationSource.WalStorageFault } fault)
            {
                return fault;
            }
        }

        return null;
    }

    private static async Task<Exception?> CatchAsync(Func<Task> write)
    {
        try
        {
            await write();
            return null;
        }
        catch (Exception ex)
        {
            return ex;
        }
    }

    private async Task<ILattice> WarmTreeAsync(string treeId)
    {
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(
            treeId,
            new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1, MaxLeafKeys = 64, MaxInternalChildren = 4 });
        var tree = _cluster.Client.GetGrain<ILattice>(treeId);
        await tree.SetAsync("warm", [0]);
        return tree;
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddWalStorage(_ => Wal);
            siloBuilder.ConfigureLattice(DeadlineTree, o => o.WalFlushTimeout = ShortFlushTimeout);
            siloBuilder.ConfigureLattice(DeadlineRetriedTree, o => o.WalFlushTimeout = ShortFlushTimeout);
        }
    }
}
