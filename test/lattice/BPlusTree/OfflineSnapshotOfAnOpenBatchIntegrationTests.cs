using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// An offline snapshot is taken while an atomic batch is open, and a leaf has divided meanwhile (issue
/// #7108). The batch's prepare stays on the old leaf, and the row it replaces has gone to the new one.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class OfflineSnapshotOfAnOpenBatchIntegrationTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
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
        Hold.ReleaseAll();
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void TearDown() => Hold.ReleaseAll();

    [Test]
    public async Task The_copy_has_a_committed_batch_whole_when_a_leaf_divided_meanwhile(
        [Values] bool deletes, [Values] bool divisionHasEnded)
    {
        var (tree, copy) = await SnapshotBesideABatchAsync(deletes, divisionHasEnded, isDecided: true);

        Assert.That(copy, Is.EqualTo(tree.Select(_ => deletes ? "absent" : "batch")));
    }

    [Test]
    public async Task The_copy_has_nothing_of_a_batch_that_is_not_decided(
        [Values] bool deletes, [Values] bool divisionHasEnded)
    {
        var (_, copy) = await SnapshotBesideABatchAsync(deletes, divisionHasEnded, isDecided: false);

        Assert.That(copy, Is.All.EqualTo("old"));
    }

    [Test]
    public async Task A_key_deleted_after_the_batch_was_prepared_stays_deleted_in_the_copy([Values] bool divisionHasEnded)
    {
        var (_, copy) = await SnapshotBesideABatchAsync(deletes: false, divisionHasEnded, isDecided: true, deletesLater: true);

        Assert.That(copy, Is.EqualTo(new[] { "batch", "absent" }));
    }
    /// <summary>Returns the batch's keys, and what the copy holds for them.</summary>
    private async Task<(string[] Keys, string[] Copy)> SnapshotBesideABatchAsync(
        bool deletes, bool divisionHasEnded, bool isDecided, bool deletesLater = false)
    {
        var id = $"open-batch-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        var all = Enumerable.Range(0, 24).Select(static i => $"k-{i:D2}").ToArray();
        foreach (var key in all)
        {
            await tree.SetAsync(key, "old"u8.ToArray());
        }

        var shard = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{id}/0");
        var dividing = (await Leaf((await shard.GetLeftmostLeafIdAsync())!.Value).GetNextSiblingAsync())!.Value;
        var held = await Leaf(dividing).GetKeysAsync();
        string[] keys = [all[0], held[^1]];

        var decided = Hold.Arm(isDecided ? nameof(IShardRootGrain.AppendTxTerminalAsync) : nameof(ITxRegistryGrain.MarkCommittedAsync), typeof(AtomicWriteGrain));
        var batch = tree.SetManyAtomicAsync(
            deletes ? [] : [.. keys.Select(key => KeyValuePair.Create(key, "batch"u8.ToArray()))],
            deletes ? [.. keys] : [],
            $"batch-{Guid.NewGuid():N}");
        await (await Task.WhenAny(decided, batch)).WaitAsync(Limit);
        Assert.That(batch.IsCompleted, Is.False, "precondition: the batch is open");

        // New keys in front of the batch's key, so that its row moves. As when a silo stops, an
        // interrupted division stays where it is: behind the move of the rows, before its end.
        Hold.InterruptsDivisions = !divisionHasEnded;
        var next = (await Leaf(dividing).GetNextSiblingAsync())!.Value;
        try
        {
            for (var i = 0; i < 8 && await Leaf(dividing).GetNextSiblingAsync() == next; i++)
            {
                await Leaf(dividing).SetAsync($"{held[0]}-{i}", "old"u8.ToArray());
            }
        }
        catch (TimeoutException) when (!divisionHasEnded)
        {
        }

        var range = await Leaf(dividing).GetKeyRangeAndNextSiblingAsync();
        var prepares = await Leaf(dividing).GetPendingMutationsForSlotsAsync([0], 1);
        Assert.Multiple(async () =>
        {
            Assert.That(prepares.Select(prepare => prepare.Key), Is.EqualTo(new[] { keys[1] }), "precondition: the prepare has stayed");
            Assert.That((await Leaf(range.NextSibling!.Value).GetRawEntryAsync(keys[1])) is not null, Is.True, "precondition: the row has gone");
            Assert.That(string.CompareOrdinal(keys[1], range.KeyRange.HighKeyExclusive) >= 0, Is.EqualTo(divisionHasEnded), "precondition");
        });

        if (deletesLater)
        {
            await Leaf(range.NextSibling!.Value).DeleteAsync(keys[1]);
            Assert.That((await Leaf(range.NextSibling!.Value).GetRawEntryAsync(keys[1]))?.IsTombstone, Is.True, "precondition: deleted on the new leaf");
        }
        var copyId = $"{id}-copy";
        await tree.SnapshotAsync(copyId, SnapshotMode.Offline).WaitAsync(Limit);
        for (var tries = 0; tries < 600 && !await tree.IsSnapshotCompleteAsync(); tries++)
        {
            await Task.Delay(50);
        }

        Assert.That(await tree.IsSnapshotCompleteAsync(), Is.True, "precondition: the snapshot has ended");
        var copy = new List<string>();
        foreach (var key in keys)
        {
            copy.Add(await _cluster.GrainFactory.GetGrain<ILattice>(copyId).GetAsync(key) is { } value ? Encoding.UTF8.GetString(value) : "absent");
        }

        foreach (var key in all.Except(keys))
        {
            Assert.That(await _cluster.GrainFactory.GetGrain<ILattice>(copyId).GetAsync(key), Is.EqualTo("old"u8.ToArray()), $"precondition: the copy has the rest, {key}");
        }

        Assert.That(Hold.IsWaiting, Is.True, "precondition: the batch is still open");
        Hold.ReleaseAll();
        await batch.WaitAsync(Limit);
        return (keys, [.. copy]);
    }

    private IBPlusLeafGrain Leaf(GrainId id) => _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(id);

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<Hold>();
        }
    }

    /// <summary>Holds calls of the armed methods, made by the given kind of grain, until all are released.</summary>
    private sealed class Hold : IOutgoingGrainCallFilter
    {
        private static readonly Lock Sync = new();
        private static readonly Dictionary<string, (Type Caller, TaskCompletionSource Reached)> Armed = [];
        private static TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private static volatile bool _hasInterrupted;

        public static bool IsWaiting => !_released.Task.IsCompleted;

        /// <summary>Whether a division fails once its rows have moved, and again whenever it is resumed.</summary>
        public static bool InterruptsDivisions { get; set; }

        public static Task Arm(string method, Type caller)
        {
            lock (Sync)
            {
                if (Armed.Count == 0)
                {
                    _released = new(TaskCreationOptions.RunContinuationsAsynchronously);
                }

                var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                Armed[method] = (caller, reached);
                return reached.Task;
            }
        }

        public static void ReleaseAll()
        {
            lock (Sync)
            {
                Armed.Clear();
                InterruptsDivisions = false;
                _hasInterrupted = false;
                _released.TrySetResult();
            }
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (InterruptsDivisions
                && context.SourceContext?.GrainInstance is BPlusLeafGrain
                && (context.MethodName == nameof(IBPlusLeafGrain.SetCheckpointOffsetHintsAsync)
                    || (_hasInterrupted && context.MethodName == nameof(IBPlusLeafGrain.InitializeSiblingAsync))))
            {
                _hasInterrupted = true;
                throw new TimeoutException("The test interrupts the division.");
            }

            Task? released = null;
            lock (Sync)
            {
                if (Armed.TryGetValue(context.MethodName, out var hold) && context.SourceContext?.GrainInstance?.GetType() == hold.Caller)
                {
                    hold.Reached.TrySetResult();
                    released = _released.Task;
                }
            }

            if (released is not null)
            {
                await released;
            }

            await context.Invoke();
        }
    }
}