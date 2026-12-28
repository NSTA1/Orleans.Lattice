using System.Collections.Concurrent;
using Orleans.Configuration;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7015: while one leaf cannot open, the other leaves of its shard stay reachable. A shard root serves
/// most calls one at a time, so every call that waited for the closed leaf held up all calls after it.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed partial class ClosedLeafBlocksItsShardIntegrationTests
{
    private const int Callers = 3;

    private const string InClosed = "k00";

    private const string InOpen = "k23";

    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(5);

    /// <summary>A read waits for five sixths of it.</summary>
    private static readonly TimeSpan ResponseTimeout = TimeSpan.FromSeconds(18);

    private static readonly Dictionary<string, Func<ILattice, string, Task>> Operations = new()
    {
        ["set"] = (tree, key) => tree.SetAsync(key, New),
        ["delete"] = (tree, key) => tree.DeleteAsync(key),
    };

    private static byte[] Old => "{\"Score\":1}"u8.ToArray();

    private static byte[] New => "{\"Score\":2}"u8.ToArray();

    private sealed record Scored(int Score);

    private static LatticePredicateNode AnyScore =>
        LatticePredicatePushdown.Compile<Scored>(s => s.Score >= 0, JsonLatticeSerializer<Scored>.Default);

    private static IEnumerable<string> OperationNames => Operations.Keys;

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
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown()
    {
        _closed?.Open();
        _closed = null;
    }

    [TestCaseSource(nameof(OperationNames))]
    public async Task Other_leaf_of_the_shard_is_read_after_one_wait_for_the_closed_leaf(string operation)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var tree = await CloseOneLeafAsync();

        var calls = Enumerable.Range(0, Callers).Select(_ => Operations[operation](tree, InClosed)).ToList();
        await _closed!.Called.WaitAsync(TimeSpan.FromSeconds(20));
        Assert.That(await tree.ExistsAsync(InOpen), Is.True);
        var waits = _closed.FullWaits;
        foreach (var call in calls)
            Assert.That(async () => await call, Throws.TypeOf<LatticeSaturatedException>());

        // The shard root lets point writes overlap, so those that are already there wait together.
        var together = operation == "set" ? Callers : 1;
        Assert.Multiple(() =>
        {
            Assert.That(waits, Is.LessThanOrEqualTo(together), "the read of the other leaf waited for no more than one wait");
            Assert.That(_closed.FullWaits, Is.InRange(1, together), "no call waits after that");
        });

        _closed.Open();
        await UntilOpenAsync(() => Operations[operation](tree, InClosed));
        Assert.That(
            await tree.GetAsync(InClosed),
            Is.EqualTo(operation switch { "set" => New, "delete" => null, _ => Old }));
    }

    /// <summary>
    /// A batch with a condition reads the old values first. It waits for the leaf as long as that read did,
    /// but not in the shard root.
    /// </summary>
    [Test]
    public async Task Atomic_write_with_a_condition_succeeds_when_the_leaf_opens_in_time()
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var tree = await CloseOneLeafAsync();
        var read = tree.GetAsync(InClosed);
        await _closed!.Refused.WaitAsync(TimeSpan.FromSeconds(60));

        // Without the tree in between, which repeats a refused call twice.
        var treeId = tree.GetPrimaryKeyString();
        var batch = _cluster.GrainFactory.GetGrain<IAtomicWriteGrain>($"{treeId}/batch")
            .ExecuteGuardedAsync(treeId, [new(InClosed, New), new(InOpen, New)], AnyScore);
        Assert.That(await tree.ExistsAsync(InOpen), Is.True);
        _closed.Open();
        await read;
        Assert.That(await batch, Is.EqualTo(AtomicWriteOutcome.Committed));

        Assert.That(await tree.GetAsync(InClosed), Is.EqualTo(New));
        Assert.That(_closed.FullWaits, Is.EqualTo(1), "only the first read waited in the shard");
    }

    /// <summary>A tree of one shard with several leaves, of which one gets no answer from its log.</summary>
    private async Task<ILattice> CloseOneLeafAsync()
    {
        var treeId = $"closed-leaf-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 8 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        for (var i = 0; i < 24; i++)
            await tree.SetAsync($"k{i:D2}", Old);
        var shard = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/0");
        var leaf = (await shard.GetLeafIdForKeyAsync(InClosed))!.Value;
        Assert.That(await shard.GetLeafIdForKeyAsync(InOpen), Is.Not.EqualTo(leaf), "precondition: two leaves");
        _closed = new ClosedLeaf(leaf);
        await _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(leaf).ForceDeactivateAsync();
        return tree;
    }

    private static Task UntilOpenAsync(Func<Task> call) => TestPoll.UntilAsync(
        async () =>
        {
            try
            {
                await call();
                return true;
            }
            catch (LatticeSaturatedException)
            {
                return false;
            }
        },
        "the leaf to open and serve the call",
        timeout: TimeSpan.FromMinutes(2),
        cadence: TimeSpan.FromMilliseconds(100));

    private static ClosedLeaf? _closed;

    /// <summary>A leaf that gets no answer from its log, and the calls that waited their whole budget for it.</summary>
    private sealed class ClosedLeaf(GrainId id)
    {
        private readonly TaskCompletionSource _called = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _refused = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _open = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ConcurrentDictionary<ActivationId, TaskCompletionSource> _brokenOff = new();
        private ActivationId _reader;
        private int _fullWaits;
        private int _refusals;

        internal GrainId Id => id;

        internal Task Called => _called.Task;

        /// <summary>How often it refused a call at once.</summary>
        internal int Refusals => Volatile.Read(ref _refusals);

        internal Task Refused => _refused.Task;

        internal int FullWaits => Volatile.Read(ref _fullWaits);

        internal void Open() => _open.TrySetResult();

        /// <summary>From now on the leaf's activation gets an error from its log instead of no answer, so that it can end.</summary>
        internal void BreakOff() => _brokenOff[_reader].TrySetResult();

        internal async Task MeetAsync(IOutgoingGrainCallContext call)
        {
            if (call.SourceId == id && call.InterfaceMethod?.DeclaringType == typeof(ILeafReplayCoordinatorGrain))
            {
                var brokenOff = _brokenOff.GetOrAdd(_reader = call.SourceContext!.ActivationId, _ => new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
                if (await Task.WhenAny(_open.Task, brokenOff) == brokenOff)
                    throw new TimeoutException("the log did not answer");
            }

            if (call.TargetId != id)
            {
                await call.Invoke();
                return;
            }

            if (call.InterfaceMethod?.Name != nameof(IBPlusLeafGrain.ForceDeactivateAsync))
                _called.TrySetResult();
            try
            {
                await call.Invoke();
            }
            catch (LatticeSaturatedException refused) when (refused.InnerException is TimeoutException)
            {
                Interlocked.Increment(ref _fullWaits);
                throw;
            }
            catch (LatticeSaturatedException)
            {
                Interlocked.Increment(ref _refusals);
                _refused.TrySetResult();
                throw;
            }
        }
    }

    private sealed class ClosedLeafFilter : IOutgoingGrainCallFilter
    {
        public Task Invoke(IOutgoingGrainCallContext context) =>
            _closed is { } closed ? closed.MeetAsync(context) : context.Invoke();
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.ConfigureLattice(o => o.LeafReplayBarrierWaitBudget = Budget);
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.Configure<SiloMessagingOptions>(o => o.ResponseTimeout = ResponseTimeout);
            siloBuilder.AddOutgoingGrainCallFilter<ClosedLeafFilter>();
        }
    }
}
