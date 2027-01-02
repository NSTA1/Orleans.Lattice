using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #7131: a write is still being logged when a division moves its key, so the old leaf sends the row to the new
/// one, which logs it again. That record must say who wrote it. Without it, a few hundred of them keep every leaf of
/// the partition from moving its stored position. And each leaf that opens must still find the row in the log: no
/// snapshot is ever stored here, so the log is all a leaf has.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class RelocatedWriteIntegrationTests
{
    private const string Late = "k3";

    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private TestCluster _cluster = null!;

    /// <summary>What happens to the new leaf or to its record.</summary>
    public enum Then
    {
        /// <summary>The leaves close and open again.</summary>
        Reopened,

        /// <summary>The new leaf divides too, and the key goes on.</summary>
        DividesAgain,

        /// <summary>The new leaf has the row, and the old one does not hear of it.</summary>
        AnswerLost,

        /// <summary>The shard's generation is raised between the new leaf's check and its record.</summary>
        GenerationRaised,

        /// <summary>Writes fill the new leaf while the record is on its way.</summary>
        DividesMeanwhile,
    }

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
        await _cluster.WaitForAppendFenceGateAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        Calls.Reset();
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [TearDown]
    public void TearDown() => Calls.Reset();

    [Test]
    public async Task Row_sent_on_by_a_dividing_leaf_is_logged_as_the_new_leafs_own_and_found_again([Values] Then then)
    {
        var (tree, shard, log) = await NewTreeAsync($"relocated-{then}", maxLeafKeys: 4);
        for (var i = 0; i < 4; i++)
            await tree.SetAsync($"k{i}", Bytes("old"));
        var donor = (await ChainAsync(shard)).Single();
        var unstampedBefore = await UnstampedAsync(log);

        // The division waits for the first write. The late one comes while it waits, so it does not wait for that one.
        var first = Calls.Hold("k0");
        var earlier = tree.SetManyAsync([new("k0", Bytes("old"))]);
        await first.Entered.Task.WaitAsync(Limit);
        var trigger = tree.SetManyAsync([new("k00", Bytes("old"))]);
        await Task.Delay(500);
        Assert.That(trigger.IsCompleted, Is.False, "precondition: the division waits for the first write");
        var late = Calls.Hold(Late);
        var write = tree.SetAsync(Late, Bytes("late"));
        await late.Entered.Task.WaitAsync(Limit);
        var moved = Calls.HoldDivisionOf(donor);
        first.Release.SetResult();
        await earlier;
        await moved.Entered.Task.WaitAsync(Limit);

        Calls.LoseAnswer = then == Then.AnswerLost;
        Calls.RaiseGeneration = then == Then.GenerationRaised;
        var record = then == Then.DividesMeanwhile ? Calls.HoldRelocated(Late) : null;
        late.Release.SetResult();
        if (record is not null)
            await record.Entered.Task.WaitAsync(Limit);
        else if (then == Then.AnswerLost)
            await Task.WhenAny(write, Task.Delay(500));
        else
            await write.WaitAsync(Limit);
        Assert.That(Calls.Relocations, Is.GreaterThan(0), "precondition: the old leaf has sent the row on");

        moved.Release.SetResult();
        if (record is null)
            await trigger.WaitAsync(Limit);
        Task[] more = then is Then.DividesAgain or Then.DividesMeanwhile ? [.. Enumerable.Range(1, 4).Select(i => tree.SetAsync($"k2{i}", Bytes("old")))] : [];
        if (record is not null)
        {
            // A leaf divides only after the division that made it (issue #7084), and that one waits for the row. So the
            // key cannot leave the new leaf between its check and its record. It goes on right after.
            await Task.Delay(1000);
            Assert.That((trigger.IsCompleted, Calls.ReceiverDivides.Task.IsCompleted), Is.EqualTo((false, false)), "the divisions of the old leaf and of the new one");
            record.Release.SetResult();
            await trigger.WaitAsync(Limit);
        }

        await Task.WhenAll(more).WaitAsync(Limit);
        try
        {
            await write.WaitAsync(Limit);
        }
        catch (TimeoutException) when (then == Then.AnswerLost)
        {
            await tree.SetAsync(Late, Bytes("late"));
        }

        var leaves = more.Length > 0 ? 3 : 2;
        await TestPoll.UntilAsync(
            async () => (await ChainAsync(shard)).Count >= leaves && (await LeafChainTiling.FindBreaksAsync(_cluster.Client, shard)).Count == 0,
            "the divisions to end", timeout: Limit);
        var unstamped = await UnstampedAsync(log);

        foreach (var id in await ChainAsync(shard))
        {
            var leaf = _cluster.Client.GetGrain<IBPlusLeafGrain>(id);
            await leaf.CloseAsync(leaf.ForceDeactivateAsync, "the leaf to close", Limit);
            Assert.That(await _cluster.Client.GetGrain<ILeafSnapshotStorageGrain>(id.GetGuidKey()).LoadAsync(CancellationToken.None), Is.Null, "precondition: the log is all there is");
        }

        Assert.Multiple(async () =>
        {
            Assert.That(await OwnerAnswerAsync(shard, Late), Is.EqualTo("late"), "the leaf that owns the key, opened from the log");
            Assert.That(Text(await tree.GetAsync(Late)), Is.EqualTo("late"));
            foreach (var key in new[] { "k0", "k00", "k1", "k2" })
                Assert.That(Text(await tree.GetAsync(key)), Is.EqualTo("old"), key);
            if (then == Then.GenerationRaised)
                Assert.That(Calls.Refused, Is.True, "precondition: the log refused the record once");
            else
                Assert.That(unstamped, Is.EqualTo(unstampedBefore), "no leaf has to read past the record because nobody knows whose it is");
        });
    }

    /// <summary>
    /// What a user sees of it: after a fill, every leaf reads the whole log when it opens. The log knows only the last 256
    /// unstamped keys of a partition by name, and takes the others for everybody's.
    /// </summary>
    [Test]
    public async Task Fill_whose_writes_run_beside_divisions_logs_no_merge_without_its_writer()
    {
        var (tree, _, _) = await NewTreeAsync("relocated-fill", maxLeafKeys: 16);
        Calls.SlowLog = true;
        for (var round = 0; round < 10 && Calls.Relocations < 5; round++)
        {
            var start = round * 2_000;
            var next = start - 1;
            await Task.WhenAll(Enumerable.Range(0, 64).Select(async _ =>
            {
                for (int i; (i = Interlocked.Increment(ref next)) < start + 2_000;)
                    await tree.SetAsync($"k{i * 7919 % 20_011:D5}", Bytes("v"));
            }));
        }

        Assert.That(Calls.Relocations, Is.GreaterThanOrEqualTo(5), "precondition: divisions have moved keys of running writes");
        Assert.That(Calls.UnstampedMerges, Is.Zero);
    }

    private static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);

    private static string? Text(byte[]? value) => value is null ? null : Encoding.UTF8.GetString(value);

    private async Task<(ILattice Tree, IShardRootGrain Shard, IWalShardGrain Log)> NewTreeAsync(string name, int maxLeafKeys)
    {
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(name, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = maxLeafKeys });
        return (_cluster.Client.GetGrain<ILattice>(name), _cluster.Client.GetGrain<IShardRootGrain>($"{name}/0"), _cluster.Client.GetGrain<IWalShardGrain>($"{name}/0"));
    }

    private static async Task<long> UnstampedAsync(IWalShardGrain log) =>
        (await log.GetSplitCutAsync(default, null, null, CancellationToken.None)).UnstampedWatermark;

    private async Task<List<GrainId>> ChainAsync(IShardRootGrain shard)
    {
        var chain = new List<GrainId>();
        for (var next = await shard.GetLeftmostLeafIdAsync(); next is { } id; next = await _cluster.Client.GetGrain<IBPlusLeafGrain>(id).GetNextSiblingAsync())
            chain.Add(id);
        return chain;
    }

    private async Task<string?> OwnerAnswerAsync(IShardRootGrain shard, string key)
    {
        foreach (var id in await ChainAsync(shard))
        {
            var leaf = _cluster.Client.GetGrain<IBPlusLeafGrain>(id);
            var range = (await leaf.GetKeyRangeAndNextSiblingAsync()).KeyRange;
            if (SplitBoundary.Owns(key, range.LowKeyInclusive, range.HighKeyExclusive))
                return Text(await leaf.GetAsync(key));
        }

        return null;
    }

    private sealed class HeldCall
    {
        internal TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    /// <summary>Holds and changes single calls. Static, because the silo makes its own; one test at a time.</summary>
    private sealed class Calls : IOutgoingGrainCallFilter
    {
        private static readonly object Gate = new();
        private static readonly List<(Func<IOutgoingGrainCallContext, bool> Matches, HeldCall Call)> Holds = [];
        private static int _relocations;
        private static int _unstampedMerges;

        internal static int Relocations => Volatile.Read(ref _relocations);
        internal static int UnstampedMerges => Volatile.Read(ref _unstampedMerges);

        /// <summary>Done once the leaf that got the row makes a leaf of its own.</summary>
        internal static TaskCompletionSource ReceiverDivides { get; private set; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private static GrainId _receiver;
        internal static volatile bool LoseAnswer;
        internal static volatile bool RaiseGeneration;
        internal static volatile bool Refused;

        /// <summary>Answers each append after a few milliseconds, as a store does, so that writes are on their way when a leaf divides.</summary>
        internal static volatile bool SlowLog;

        internal static void Reset()
        {
            lock (Gate)
            {
                Holds.ForEach(static hold => hold.Call.Release.TrySetResult());
                Holds.Clear();
            }

            LoseAnswer = RaiseGeneration = Refused = SlowLog = false;
            _relocations = _unstampedMerges = 0;
            _receiver = default;
            ReceiverDivides = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        /// <summary>Holds the next record of <paramref name="key"/>.</summary>
        internal static HeldCall Hold(string key) => Hold(call => Records(call).Any(record => record.Key == key));

        internal static HeldCall HoldRelocated(string key) => Hold(call => Relocations > 0 && Records(call).Any(record => record.Key == key));

        /// <summary>Holds the division once the rows have moved and before the leaf's range narrows.</summary>
        internal static HeldCall HoldDivisionOf(GrainId leaf) =>
            Hold(call => call.SourceId == leaf && call.InterfaceMethod?.Name == nameof(IBPlusLeafGrain.SetCheckpointOffsetHintsAsync));

        private static HeldCall Hold(Func<IOutgoingGrainCallContext, bool> matches)
        {
            var call = new HeldCall();
            lock (Gate)
                Holds.Add((matches, call));
            return call;
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            ArgumentNullException.ThrowIfNull(context);
            HeldCall? held = null;
            lock (Gate)
            {
                if (Holds.FindIndex(hold => hold.Matches(context)) is >= 0 and var i)
                {
                    held = Holds[i].Call;
                    Holds.RemoveAt(i);
                }
            }

            if (held is not null)
            {
                held.Entered.TrySetResult();
                await held.Release.Task;
            }

            var stamp = StampOf(context);
            if (RaiseGeneration && Relocations > 0 && stamp is { Generation: > 0 } raised && Records(context).Any(static record => record.Key == Late))
            {
                RaiseGeneration = false;
                Refused = (await ((IWalShardGrain)context.Grain).ClaimRoutingGenerationAsync(raised.Initiator, raised.Generation + 1, CancellationToken.None)).Accepted;
            }

            // A write that more leaves have sent on than a stamp can name goes without one, by design.
            if (stamp is null && (SplitTransferScope.IsTransfer || WalForwardChain.Current is not { Length: 0 }))
                Interlocked.Add(ref _unstampedMerges, Records(context).Count(static record => record.IsMerge));
            var isRelocation = context.InterfaceMethod?.Name == nameof(IBPlusLeafGrain.MergeManyStampedAsync)
                && context.Request.GetArgument(2) is WalRoutingStamp { IsSet: false, ForcesUnstamped: false };
            if (isRelocation)
            {
                _receiver = context.TargetId;
                Interlocked.Increment(ref _relocations);
            }

            if (context.SourceId == _receiver && context.InterfaceMethod?.Name == nameof(IBPlusLeafGrain.InitializeSiblingAsync))
                ReceiverDivides.TrySetResult();
            if (SlowLog && IsAppend(context))
                await Task.Delay(Random.Shared.Next(1, 20));
            await context.Invoke();
            if (isRelocation && LoseAnswer)
            {
                LoseAnswer = false;
                throw new TimeoutException("The answer was lost.");
            }
        }

        private static bool IsAppend(IOutgoingGrainCallContext context) =>
            context.InterfaceMethod is { } method && method.DeclaringType == typeof(IWalShardGrain) && method.Name.StartsWith("Append", StringComparison.Ordinal);

        private static IEnumerable<WalRecord> Records(IOutgoingGrainCallContext context) => !IsAppend(context)
            ? []
            : context.Request.GetArgument(0) switch
            {
                WalRecord record => [record],
                IEnumerable<WalRecord> batch => batch,
                WalMergedAppendPart[] parts => parts.SelectMany(static part => part.Entries),
                _ => [],
            };

        private static WalAppendStamp? StampOf(IOutgoingGrainCallContext context) => !IsAppend(context)
            ? null
            : context.Request.GetArgument(0) is WalMergedAppendPart[] parts
                ? parts.FirstOrDefault(static part => part.Stamp is null or { Generation: > 0 }).Stamp
                : context.Request.GetArgument(1) as WalAppendStamp?;
    }

    private sealed class NoSnapshots : IGrainStorage
    {
        private readonly EnumerableMemoryGrainStorage _inner = new();

        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => _inner.ReadStateAsync(stateName, grainId, grainState);

        public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => stateName == "leaf-snapshot"
            ? throw new InvalidOperationException("The row is too large.")
            : _inner.WriteStateAsync(stateName, grainId, grainState);

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => _inner.ClearStateAsync(stateName, grainId, grainState);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.Services.AddKeyedSingleton<IGrainStorage>(name, static (_, _) => new NoSnapshots()));
            siloBuilder.ConfigureLattice(static options => options.WalPartitions = 1);
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.Services.AddSingleton<IOutgoingGrainCallFilter, Calls>();
        }
    }
}
