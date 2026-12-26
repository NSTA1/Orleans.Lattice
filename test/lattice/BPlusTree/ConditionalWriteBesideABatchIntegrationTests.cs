using System.Text;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A conditional write of a key that has a value, beside an atomic batch that has the key prepared and is not
/// decided yet. The batch must stay invisible to it, as it is to a read.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class ConditionalWriteBesideABatchIntegrationTests
{
    private TestCluster _cluster = null!;

    /// <summary>The conditional write under test.</summary>
    public enum ConditionalWrite
    {
        /// <summary>Writes only if the key is absent, and returns the value otherwise.</summary>
        GetOrSet,

        /// <summary>Writes only if the key has no version.</summary>
        SetIfAbsent,

        /// <summary>Writes only if the key has the version just read.</summary>
        SetIfUnchanged,
    }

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
        RegistryHold.LetGo();
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown() => RegistryHold.LetGo();

    /// <summary>An absent key is still absent to both calls, and a wrong version is still refused.</summary>
    [Test]
    public async Task Conditional_write_of_an_absent_key_writes_only_without_a_version()
    {
        var (_, tree) = await CreateTreeAsync();

        Assert.That(await tree.SetIfVersionAsync("x", "other"u8.ToArray(), (await tree.GetWithVersionAsync("a")).Version), Is.False);
        Assert.That(await tree.SetIfVersionAsync("x", "first"u8.ToArray(), HybridLogicalClock.Zero), Is.True);
        Assert.That(await tree.GetOrSetAsync("y", "first"u8.ToArray()), Is.Null);
        Assert.That((Text(await tree.GetAsync("x")), Text(await tree.GetAsync("y"))), Is.EqualTo(("first", "first")));
    }

    /// <summary>The batch is a real one, held just before it records its commit.</summary>
    [Test]
    public async Task Conditional_write_sees_the_stored_value_beside_a_batch_that_commits_later([Values] ConditionalWrite write)
    {
        var (_, tree) = await CreateTreeAsync();
        RegistryHold.Hold(nameof(ITxRegistryGrain.MarkCommittedAsync));
        var batch = tree.SetManyAtomicAsync([new("a", "new"u8.ToArray()), new("b", "new"u8.ToArray())]);
        await RegistryHold.Reached.WaitAsync(TimeSpan.FromSeconds(30));

        var result = await WriteAsync(tree, write);
        RegistryHold.LetGo();
        await batch;

        await AssertResultAsync(tree, write, result, batchValue: "new");
    }

    /// <summary>The same beside a batch that aborts.</summary>
    [Test]
    public async Task Conditional_write_sees_the_stored_value_beside_a_batch_that_aborts_later([Values] ConditionalWrite write)
    {
        var (treeId, tree) = await CreateTreeAsync();
        string result;
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            var shard = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/0");
            var (batch, decisions) = await PrepareAsync(treeId, shard, "a");

            result = await WriteAsync(tree, write);

            await decisions.MarkAbortedAsync(batch);
            await shard.AppendTxTerminalAsync(batch, committed: false);
            await decisions.ForgetAsync(batch);
        }

        await AssertResultAsync(tree, write, result, batchValue: "old");
    }

    private async Task<(Guid Batch, ITxRegistryGrain Decisions)> PrepareAsync(string treeId, IShardRootGrain shard, string key)
    {
        var batch = Guid.NewGuid();
        var decisions = TxRegistryRouting.GetRegistry(_cluster.GrainFactory, treeId, batch);
        await decisions.RegisterParticipantsAsync(batch, [0]);
        LatticeTransactionContext.Set(batch);
        try
        {
            using var prepared = LatticePreparedContext.BeginScope();
            await shard.SetAsync(key, "new"u8.ToArray());
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }

        return (batch, decisions);
    }

    private async Task<(string TreeId, ILattice Tree)> CreateTreeAsync()
    {
        var treeId = $"conditional-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 1 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        await tree.SetAsync("a", "old"u8.ToArray());
        await tree.SetAsync("b", "old"u8.ToArray());
        return (treeId, tree);
    }

    private static async Task<string> WriteAsync(ILattice tree, ConditionalWrite write)
    {
        var read = await tree.GetWithVersionAsync("a");
        Assert.That(Text(read.Value), Is.EqualTo("old"), "precondition: a read beside the batch finds the stored value");
        return write switch
        {
            ConditionalWrite.GetOrSet => Text(await tree.GetOrSetAsync("a", "other"u8.ToArray())),
            ConditionalWrite.SetIfAbsent => (await tree.SetIfVersionAsync("a", "other"u8.ToArray(), HybridLogicalClock.Zero)).ToString(),
            _ => (await tree.SetIfVersionAsync("a", "other"u8.ToArray(), read.Version)).ToString(),
        };
    }

    private static async Task AssertResultAsync(ILattice tree, ConditionalWrite write, string result, string batchValue)
    {
        var end = Text(await tree.GetAsync("a"));
        TestContext.Out.WriteLine($"{write}: returned {result}, value at the end {end}");
        Assert.That((result, end), Is.EqualTo(write switch
        {
            ConditionalWrite.GetOrSet => ("old", batchValue),
            ConditionalWrite.SetIfAbsent => ("False", batchValue),

            // It wrote after the batch had prepared, so the newer stamp wins, as for a plain write.
            _ => ("True", "other"),
        }));
    }

    private static string Text(byte[]? value) => value is null ? "absent" : Encoding.UTF8.GetString(value);

    /// <summary>Holds the next call of one method of the registry.</summary>
    private static class RegistryHold
    {
        private static TaskCompletionSource _reached = New(), _letGo = New();
        private static string? _method;

        private static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static Task Reached => _reached.Task;

        internal static void Hold(string method)
        {
            (_reached, _letGo) = (New(), New());
            Volatile.Write(ref _method, method);
        }

        internal static void LetGo()
        {
            Volatile.Write(ref _method, null);
            _letGo.TrySetResult();
        }

        internal static async Task InvokeAsync(IOutgoingGrainCallContext call)
        {
            if (call.InterfaceMethod is { } called && called.DeclaringType == typeof(ITxRegistryGrain)
                && called.Name == Volatile.Read(ref _method)
                && Interlocked.CompareExchange(ref _method, null, called.Name) == called.Name)
            {
                _reached.TrySetResult();
                await _letGo.Task;
            }

            await call.Invoke();
        }
    }

    private sealed class RegistryFilter : IOutgoingGrainCallFilter
    {
        public Task Invoke(IOutgoingGrainCallContext context) => RegistryHold.InvokeAsync(context);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<RegistryFilter>();
        }
    }
}
