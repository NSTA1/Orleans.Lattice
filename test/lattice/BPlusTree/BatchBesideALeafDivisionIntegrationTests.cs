using System.Collections.Concurrent;
using System.Text;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A leaf divides while an atomic batch has one of its keys prepared. The key goes to the new leaf, and the
/// prepare stays on the old one until the batch ends. The batches are real ones, held on their way.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class BatchBesideALeafDivisionIntegrationTests
{
    private const string Key = "z";

    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private TestCluster _cluster = null!;

    /// <summary>What is asked for the key.</summary>
    public enum Ask
    {
        /// <summary>A read of the key.</summary>
        Read,

        /// <summary>A read of the key together with another key of the batch.</summary>
        ReadBoth,

        /// <summary>A read of the key with its version.</summary>
        ReadVersion,

        /// <summary>Whether the key exists.</summary>
        Exists,

        /// <summary>A write that asks for the key to be absent, and returns the value otherwise.</summary>
        GetOrSet,

        /// <summary>A write that asks for the key to have no version.</summary>
        SetIfAbsent,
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
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown() => HeldCall.LetAllGo();

    /// <summary>
    /// The batch creates the key, so no row of it moves. Once the batch has committed, the new leaf must not
    /// take the key for absent, although the value has not come yet.
    /// </summary>
    [Test]
    public Task Key_that_a_batch_creates_is_not_absent_on_the_new_leaf_once_the_batch_committed([Values] Ask ask) =>
        AskNewLeafAfterCommitAsync(ask, existed: false);

    /// <summary>The same for a key that had a value: once the batch has committed, nobody may get the old one.</summary>
    [Test]
    public Task Key_that_a_batch_changes_has_its_new_value_on_the_new_leaf_once_the_batch_committed([Values] Ask ask) =>
        AskNewLeafAfterCommitAsync(ask, existed: true);

    private async Task AskNewLeafAfterCommitAsync(Ask ask, bool existed)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, _, batch, end) = await CommitOnADividedLeafAsync(existed);

        // An answer may take until the value has come.
        var asked = AskAsync(tree, ask);
        await Task.WhenAny(asked, Task.Delay(TimeSpan.FromSeconds(2)));
        end.LetGo();
        await batch.WaitAsync(Limit);
        var answer = await asked.WaitAsync(Limit);
        var stored = Text(await tree.GetAsync(Key));

        TestContext.Out.WriteLine($"{ask}: answered {answer}, value at the end {stored}");
        Assert.That((answer, stored), Is.EqualTo((ask switch
        {
            Ask.ReadBoth => "new, new",
            Ask.Exists => "True",
            Ask.SetIfAbsent => "False",
            _ => "new",
        }, "new")));
    }

    /// <summary>Commits a batch whose key a division has taken to a new leaf, and holds the delivery of its values.</summary>
    private async Task<(ILattice Tree, IShardRootGrain Shard, Task Batch, HeldCall End)> CommitOnADividedLeafAsync(bool existed)
    {
        var (tree, shard) = await CreateTreeAsync();
        if (existed)
            await tree.SetAsync(Key, Bytes("old"));
        var commit = HeldCall.OfRegistry(nameof(ITxRegistryGrain.MarkCommittedAsync));
        var batch = tree.SetManyAtomicAsync([new("a", Bytes("new")), new(Key, Bytes("new"))]);
        await commit.Reached.WaitAsync(Limit);

        var oldLeaf = await LeafOfAsync(shard);
        await tree.SetManyAsync(Rows("cdefgh")).WaitAsync(Limit);
        await TestPoll.UntilAsync(async () => await LeafOfAsync(shard) != oldLeaf, "the division to take the key", timeout: Limit);
        Assert.That(Text(await tree.GetAsync(Key)), Is.EqualTo(existed ? "old" : "absent"), "precondition: nothing to see before the commit");

        var end = HeldCall.Of(typeof(IShardRootGrain), nameof(IShardRootGrain.AppendTxTerminalAsync));
        commit.LetGo();
        await end.Reached.WaitAsync(Limit);
        Assert.That(Text(await tree.GetAsync("a")), Is.EqualTo("new"), "precondition: the batch's other key shows the commit");
        return (tree, shard, batch, end);
    }

    /// <summary>
    /// The leaf divides while a conditional write waits for the registry, and the row moves. The write must
    /// then be decided where the row went.
    /// </summary>
    [Test]
    public async Task Conditional_write_is_decided_anew_when_the_key_moves_while_it_waits_for_the_registry(
        [Values(Ask.GetOrSet, Ask.SetIfAbsent)] Ask ask)
    {
        using var origin = LatticeAccessGateContext.EnterSystemOrigin();
        var (tree, shard) = await CreateTreeAsync();
        await tree.SetAsync(Key, Bytes("old"));
        var commit = HeldCall.OfRegistry(nameof(ITxRegistryGrain.MarkCommittedAsync));
        var batch = tree.SetManyAtomicAsync([new(Key, Bytes("new"))]);
        await commit.Reached.WaitAsync(Limit);
        var oldLeaf = await LeafOfAsync(shard);

        var status = HeldCall.OfRegistry(nameof(ITxRegistryGrain.GetStatusAsync), call => call.SourceId == oldLeaf);
        var asked = AskAsync(tree, ask);
        await status.Reached.WaitAsync(Limit);

        // The last step of the division waits for the turn that is held, so only the rows are waited for.
        var moved = HeldCall.Of(typeof(IBPlusLeafGrain), nameof(IBPlusLeafGrain.SetCheckpointOffsetHintsAsync), call => call.SourceId == oldLeaf);
        var division = tree.SetManyAsync(Rows("cdefgh"));
        await moved.Reached.WaitAsync(Limit);
        moved.LetGo();
        await Task.Delay(TimeSpan.FromMilliseconds(500));
        status.LetGo();

        var answer = await asked.WaitAsync(Limit);
        await division.WaitAsync(Limit);
        var stored = Text(await tree.GetAsync(Key));
        commit.LetGo();
        await batch.WaitAsync(Limit);
        Assert.That((answer, stored), Is.EqualTo((ask == Ask.GetOrSet ? "old" : "False", "old")));
    }

    private static async Task<string> AskAsync(ILattice tree, Ask ask)
    {
        switch (ask)
        {
            case Ask.Read:
                return Text(await tree.GetAsync(Key));
            case Ask.ReadBoth:
                var both = await tree.GetManyAsync(["a", Key]);
                return $"{Text(both.GetValueOrDefault("a"))}, {Text(both.GetValueOrDefault(Key))}";
            case Ask.ReadVersion:
                return Text((await tree.GetWithVersionAsync(Key)).Value);
            case Ask.Exists:
                return (await tree.ExistsAsync(Key)).ToString();
            case Ask.GetOrSet:
                return Text(await tree.GetOrSetAsync(Key, Bytes("other")));
            default:
                return (await tree.SetIfVersionAsync(Key, Bytes("other"), HybridLogicalClock.Zero)).ToString();
        }
    }

    private async Task<(ILattice Tree, IShardRootGrain Shard)> CreateTreeAsync()
    {
        var treeId = $"batch-division-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(treeId, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(treeId);
        await tree.SetAsync("a", Bytes("old"));
        await tree.SetAsync("b", Bytes("old"));
        return (tree, _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{treeId}/0"));
    }

    private static async Task<GrainId> LeafOfAsync(IShardRootGrain shard) => (await shard.GetLeafIdForKeyAsync(Key))!.Value;

    private static List<KeyValuePair<string, byte[]>> Rows(string keys) => [.. keys.Select(key => new KeyValuePair<string, byte[]>(key.ToString(), Bytes("row")))];

    private static byte[] Bytes(string value) => Encoding.UTF8.GetBytes(value);

    private static string Text(byte[]? value) => value is null ? "absent" : Encoding.UTF8.GetString(value);

    /// <summary>Holds the next call of one grain method before it is delivered.</summary>
    private sealed class HeldCall(Type grain, string method, Func<IOutgoingGrainCallContext, bool>? only)
    {
        private static readonly ConcurrentDictionary<HeldCall, bool> Waiting = new();

        private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _letGo = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal Task Reached => _reached.Task;

        internal static HeldCall OfRegistry(string method, Func<IOutgoingGrainCallContext, bool>? only = null) => Of(typeof(ITxRegistryGrain), method, only);

        internal static HeldCall Of(Type grain, string method, Func<IOutgoingGrainCallContext, bool>? only = null)
        {
            var held = new HeldCall(grain, method, only);
            All.Enqueue(held);
            Waiting[held] = true;
            return held;
        }

        private static readonly ConcurrentQueue<HeldCall> All = new();

        internal void LetGo()
        {
            Waiting.TryRemove(this, out _);
            _letGo.TrySetResult();
        }

        internal static void LetAllGo()
        {
            while (All.TryDequeue(out var held))
                held.LetGo();
        }

        internal static async Task PassAsync(IOutgoingGrainCallContext call)
        {
            foreach (var held in Waiting.Keys)
            {
                if (held.Matches(call) && Waiting.TryRemove(held, out _))
                {
                    held._reached.TrySetResult();
                    await held._letGo.Task;
                }
            }

            await call.Invoke();
        }

        private bool Matches(IOutgoingGrainCallContext call) =>
            call.InterfaceMethod is { } called && called.DeclaringType == grain && called.Name == method && only?.Invoke(call) != false;
    }

    private sealed class HeldCallFilter : IOutgoingGrainCallFilter
    {
        public Task Invoke(IOutgoingGrainCallContext context) => HeldCall.PassAsync(context);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));

            // So that a batch write divides its leaf itself, and reads run beside it.
            siloBuilder.ConfigureLattice(o => o.AsyncLeafSplitCompletion = false);
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<HeldCallFilter>();
        }
    }
}
