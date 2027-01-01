using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Serialization;
using Orleans.Storage;
using Orleans.Timers;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6964. A replay defers a saga's commit and a range delete until every partition is
/// absorbed, and records each in the leaf's row so its checkpoint can pass it (issue #2165). A
/// snapshot taken meanwhile claims that checkpoint without holding the deferred effect, so the
/// record is the effect's only other copy until a snapshot taken after it is stored.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private const int DeferredWorkPartitions = 2;

    /// <summary>
    /// A leaf over two WAL partitions and a real snapshot store. Its row and its snapshot are
    /// copied as they are written, and every activation starts from the copies, so a crash loses
    /// exactly what was never written.
    /// </summary>
    private sealed class DeferredWorkLeaf
    {
        private static readonly ServiceProvider Serialization = new ServiceCollection().AddSerializer().BuildServiceProvider();

        private readonly Guid _key;
        internal GrainId Id => GrainId.Create("leaf", _key.ToString("N"));

        /// <summary>The leaf's own key, when others have to find it by that.</summary>
        internal Guid Key { init => _key = value; }

        /// <summary>When set, says which grains the leaf reaches, in place of <see cref="Sibling"/> and <see cref="ShardRoot"/>.</summary>
        internal Action<IGrainFactory, Func<bool>>? Connect { get; init; }
        private LeafNodeState _row = new() { TreeId = MaterialiserTreeId };
        private int _activation;

        internal DeferredWorkLeaf(LiveAdvanceRig? cuts = null)
        {
            Cuts = cuts;
            _key = cuts?.LeafId ?? Guid.NewGuid();
            if (cuts is not null)
                _row.ShardIndex = 0;
        }

        /// <summary>When set, an activation can take the log's consistent cut, and its replay reads a record at a time.</summary>
        internal LiveAdvanceRig? Cuts { get; }

        internal int MaxConcurrentReplays { get; init; } = LatticeOptions.DefaultWalMaterialiserMaxConcurrentReplays;

        /// <summary>While set, a load of the snapshot waits for it, and fails if it does.</summary>
        internal TaskCompletionSource? HoldLoad { get; set; }

        /// <summary>While set, a load has read the stored snapshot and waits for this to answer.</summary>
        internal TaskCompletionSource? HoldLoadedSnapshot { get; set; }

        /// <summary>While set, a save waits for it before anything is stored.</summary>
        internal Func<Task>? HoldSave { get; set; }
        internal ColdReplayLoopCapturingLoggerFactory Logs { get; } = new();
        internal GrowingWal[] Wal { get; init; } = [new(), new()];
        internal FakePersistentState<LeafNodeState> State { get; private set; } = null!;
        internal BPlusLeafGrain Grain { get; private set; } = null!;
        internal IGrainFactory Factory { get; private set; } = null!;
        internal IBPlusLeafGrain Sibling { get; } = CreateSibling();
        internal ILeafCursorReporter Reporter { get; } = TestLeafCursorReporter.Create();
        internal LeafSnapshotBlob? Stored { get; set; }

        /// <summary>The keys that batches have ended for here, as the leaf's sidecar keeps them.</summary>
        internal Dictionary<Guid, HashSet<string>> Witnesses { get; } = [];

        /// <summary>Those of <see cref="Witnesses"/> that say that the batch was aborted.</summary>
        internal HashSet<Guid> AbortedWitnesses { get; } = [];

        /// <summary>Those that say that they are in doubt, and when one was recorded if that is not just now.</summary>
        internal HashSet<Guid> WitnessesInDoubt { get; } = [];
        internal Dictionary<Guid, long> WitnessTimes { get; } = [];

        /// <summary>How often leaves have read them, over all activations, and how many of the first reads fail.</summary>
        internal int WitnessLoads { get; private set; }
        internal int WitnessLoadsThatFail { get; set; }

        /// <summary>While set, a write of <see cref="Witnesses"/> waits for it.</summary>
        internal TaskCompletionSource? HoldWitnesses { get; set; }

        /// <summary>When set, an opening reads the records of every key this names the leaf's shard for, whichever shard logged them.</summary>
        internal ShardMap? Map { get; set; }

        /// <summary>When set, the cluster has a silo of an older build, which is one that writes no fold note into the map.</summary>
        internal bool BesideOlderSilo { get; set; }
        internal long MaxLeafBytes { get; set; }
        internal int MaxLeafKeys { get; init; } = 128;
        internal bool AsyncSplits { get; init; } = true;
        internal TimeSpan WaitBudget { get; init; } = LatticeOptions.DefaultLeafReplayBarrierWaitBudget;
        internal int Cap { get; init; } = LatticeOptions.DefaultMaxDurableUnresolvedReplayWork;

        /// <summary>How old a tombstone has to be before the tree cleans it up.</summary>
        internal TimeSpan CleansUpAfter { get; set; } = new LatticeOptions().TombstoneGracePeriod;
        internal TimeSpan PersistInterval { get; init; } = TimeSpan.Zero;

        /// <summary>The leaf appends its own writes to <see cref="Wal"/>.</summary>
        internal bool WritesLog { get; init; }
        internal bool ReportsOffsets { get; init; } = true;
        internal DeferredWorkWriter? Writer { get; private set; }
        internal LatticeMergeMode? MergeMode { get; set; }

        /// <summary>The running leaf sees a new <see cref="MergeMode"/> too, and not only one that opens.</summary>
        internal bool LearnsMergeMode { get; init; }

        /// <summary>
        /// The id of the leaf's cluster, which the log writes into its own records. A tree declares its kind of value only for
        /// replication, and a cluster that replicates has an id. Without a declared kind it is empty, as in a single cluster.
        /// </summary>
        internal string ClusterId
        {
            get => _clusterId ?? (MergeMode is null or LatticeMergeMode.LwwRegister ? string.Empty : "here");
            set => _clusterId = value;
        }

        private string? _clusterId;

        /// <summary>When set, the shard all keys are routed to. Without a map a leaf reads only its own shard's records of a key.</summary>
        internal int? RoutedTo { get; set; }

        /// <summary>When set, how the leaf handles CRDT values.</summary>
        internal CrdtShapeRegistry? Shapes { get; init; }

        /// <summary>When set, takes every timer the leaf arms; without it the leaf cannot arm any.</summary>
        internal ConcurrentBag<SplitCompletionTimer>? Timers { get; set; }
        internal IShardRootGrain ShardRoot { get; } = Substitute.For<IShardRootGrain>();
        /// <summary>The silo's queue of leaves that opened over their limit. Without it the leaf does not wait.</summary>
        internal OpenedLeafDivisionQueue? DivisionQueue { get; init; }
        internal ITxRegistryGrain Registry { get; } = RegistryThatIsAskedForMany();

        /// <summary>A question for many batches gets what is set up for each of them.</summary>
        private static ITxRegistryGrain RegistryThatIsAskedForMany()
        {
            var registry = Substitute.For<ITxRegistryGrain>();
            registry.GetStatusManyForSettlementAsync(Arg.Any<IReadOnlyList<Guid>>()).Returns(async call =>
            {
                Dictionary<Guid, TxStatus> statuses = [];
                foreach (var batch in call.ArgAt<IReadOnlyList<Guid>>(0))
                    statuses[batch] = await registry.GetStatusForSettlementAsync(batch);
                return statuses;
            });
            return registry;
        }

        /// <summary>The leaf has no row yet: a division bears it.</summary>
        internal bool Unborn { init => _row = value ? new() : _row; }

        /// <summary>Each partition holds a record that is nothing to this leaf, so that it has read them when it is open.</summary>
        internal bool LogHasBegun
        {
            init
            {
                foreach (var wal in value ? Wal : [])
                    wal.GrowTo(1, _ => BuildTerminal(Guid.NewGuid(), committed: false));
            }
        }

        /// <summary>The leaf's store holds no row yet, so only a call that creates the leaf may write one.</summary>
        internal bool HasNoRow { get; set; }

        /// <summary>Binds the leaf as a shard does that creates its first one.</summary>
        internal async Task CreateAsync()
        {
            using var createIntent = LatticeNewLeafIntentContext.BeginScope(GrainId.Create("leaf", _key.ToString("N")));
            await Grain.SetBindingAsync(MaterialiserTreeId, 0);
        }
        /// <summary>An opening asks the real detector whether the log was trimmed past what it needs.</summary>
        internal bool DetectsTrim { get; init; }

        /// <summary>The snapshot store runs on a silo that predates the snapshot's list of unapplied records.</summary>
        internal bool StoreIsOlder { get; set; }

        /// <summary>What the store does with the next saves; <see langword="null"/> keeps them.</summary>
        internal Func<LeafSnapshotBlob, LeafSnapshotSaveOutcome>? OnSave { get; set; }

        /// <summary>Runs before each row write is stored; it is lost if this throws.</summary>
        internal Action? OnRowWrite { get; set; }

        /// <summary>Every row write faults while set.</summary>
        internal bool FailRowWrites { get; set; }

        /// <summary>When set, the clock of each activation.</summary>
        internal TimeProvider? Clock { get; set; }

        /// <summary>Whether the current activation asked to end.</summary>
        internal bool Deactivated { get; private set; }

        internal LeafNodeState Row => _row;

        private static IBPlusLeafGrain CreateSibling()
        {
            var context = Substitute.For<IGrainContext>();
            context.GrainId.Returns(GrainId.Create("leaf", Guid.NewGuid().ToString("N")));
            var sibling = Substitute.For<IBPlusLeafGrain, IGrainBase>();
            ((IGrainBase)sibling).GrainContext.Returns(context);
            return sibling;
        }

        private static T Copy<T>(T value) => Serialization.GetRequiredService<DeepCopier<T>>().Copy(value)!;

        /// <summary>
        /// The leaf's silo is gone: nothing its activation still does reaches the stores. The caller
        /// lets the activation end, so that it returns what it holds of the process's shared gates.
        /// </summary>
        internal void Crash()
        {
            _activation++;
            IsGone = true;
        }

        /// <summary>Stopped, and nobody has called it since.</summary>
        internal bool IsGone { get; private set; }

        private void ThrowIfGone(int activation)
        {
            if (activation != _activation)
                throw new IOException("the silo is gone");
        }

        /// <summary>The store refuses a row whose recorded prepares are larger than this.</summary>
        internal long RowLimit { get; init; } = long.MaxValue;

        private void WriteRow(LeafNodeState row)
        {
            if (FailRowWrites)
                throw new IOException("the row write failed");
            if (row.UnresolvedReplayWork?.Sum(entry => entry.Mutation.Value?.LongLength ?? 0) > RowLimit)
                throw new IOException("Data too large");
            _row = Copy(row);
        }

        internal void EditRow(Action<LeafNodeState> edit) => edit(_row);

        internal async Task ActivateAsync()
        {
            var activation = ++_activation;
            IsGone = false;
            State = new FakePersistentState<LeafNodeState>
            {
                State = Copy(_row),
                RecordExistsValue = !HasNoRow,
                OnWriteState = row =>
                {
                    ThrowIfGone(activation);
                    OnRowWrite?.Invoke();
                    WriteRow(row);
                    HasNoRow = false;
                    State.RecordExistsValue = true;
                },
            };

            var store = Substitute.For<ILeafSnapshotStorageGrain>();
            store.LoadAsync(Arg.Any<CancellationToken>()).Returns(async _ =>
            {
                if (HoldLoad is { } hold)
                    await hold.Task;
                var blob = Stored is null ? null : Copy(Stored);
                if (HoldLoadedSnapshot is { } answer)
                    await answer.Task;
                if (blob is not null) blob.StoreKeepsUnappliedReplayRecords = !StoreIsOlder;
                return blob;
            });
            store.SaveAsync(Arg.Any<LeafSnapshotBlob>(), Arg.Any<CancellationToken>()).Returns(async call =>
            {
                ThrowIfGone(activation);
                var blob = Copy(call.ArgAt<LeafSnapshotBlob>(0));
                if (HoldSave is { } held)
                    await held();
                if (StoreIsOlder) blob.UnappliedReplayRecords = null;
                var outcome = OnSave?.Invoke(blob) ?? LeafSnapshotSaveOutcome.Kept;
                if (outcome == LeafSnapshotSaveOutcome.Kept) Stored = blob;
                return outcome;
            });

            store.LowerClaimsAsync(Arg.Any<long[]>(), Arg.Any<CancellationToken>()).Returns(call =>
            {
                ThrowIfGone(activation);
                if (StoreIsOlder)
                    return Task.FromException(ShardBulkLoadCompletionTests.MethodUnknown());
                Stored = Stored?.WithClaimsUpTo(call.ArgAt<long[]>(0));
                return Task.CompletedTask;
            });

            var factory = Substitute.For<IGrainFactory>();
            factory.GetGrain<ILeafSnapshotStorageGrain>(Arg.Any<Guid>()).Returns(store);
            var witness = Substitute.For<ILeafTerminalWitnessGrain>();
            witness.LoadAsync().Returns(_ => ++WitnessLoads > WitnessLoadsThatFail ? [.. Witnesses.Select(of => new AppliedTerminalWitness(of.Key, [.. of.Value], WitnessTimes.GetValueOrDefault(of.Key, DateTime.UtcNow.Ticks))
            {
                IsAborted = AbortedWitnesses.Contains(of.Key), IsInDoubt = WitnessesInDoubt.Contains(of.Key),
            })] : throw new TimeoutException("the witness could not be read"));
            witness.ApplyAsync(Arg.Any<AppliedTerminalWitness[]?>(), Arg.Any<Guid[]?>()).Returns(async call =>
            {
                if (HoldWitnesses is { } hold)
                    await hold.Task;
                ThrowIfGone(activation);
                foreach (var removed in call.ArgAt<Guid[]?>(1) ?? [])
                {
                    Witnesses.Remove(removed);
                    WitnessesInDoubt.Remove(removed);
                }

                foreach (var added in call.ArgAt<AppliedTerminalWitness[]?>(0) ?? [])
                {
                    if (added.IsAborted)
                        AbortedWitnesses.Add(added.TransactionId);
                    if (added.IsInDoubt)
                        WitnessesInDoubt.Add(added.TransactionId);
                    Witnesses[added.TransactionId] = [.. Witnesses.GetValueOrDefault(added.TransactionId) ?? [], .. added.Keys];
                }
            });
            factory.GetGrain<ILeafTerminalWitnessGrain>(Arg.Any<Guid>(), Arg.Any<string?>()).Returns(witness);
            factory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(Sibling);
            factory.GetGrain<IBPlusLeafGrain>(Arg.Any<Guid>()).Returns(Sibling);
            factory.GetGrain<ITxRegistryGrain>(Arg.Any<string>()).Returns(Registry);
            Cuts?.Configure(factory);
            for (var p = 0; p < Wal.Length; p++)
            {
                factory.GetGrain<ILeafReplayCoordinatorGrain>($"{MaterialiserTreeId}/{p}").Returns(Wal[p].Coordinator);
                if (Wal[p].ServesCut || (Cuts is not null && WritesLog))
                    factory.GetGrain<IWalShardGrain>($"{MaterialiserTreeId}/{p}").Returns(Wal[p].Shard);
            }

            var services = new ServiceCollection();
            var reader = Substitute.For<ICommitLogReader>();
            services.AddSingleton(reader);
            if (DetectsTrim)
            {
                reader.GetHeadOffsetAsync(Arg.Any<string>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
                    .Returns(call => Wal[call.ArgAt<int>(1)].Coordinator.GetHeadOffsetAsync(CancellationToken.None));
                reader.GetTailOffsetAsync(Arg.Any<string>(), Arg.Any<int>(), Arg.Any<CancellationToken>())
                    .Returns(call => Wal[call.ArgAt<int>(1)].Coordinator.GetTailOffsetAsync(CancellationToken.None));
                services.AddSingleton<ILatticeFallOffLogDetector, LatticeFallOffLogDetector>();
            }
            services.AddSingleton(Reporter);
            services.AddSingleton<ILoggerFactory>(Logs);
            services.AddSingleton(Serialization.GetRequiredService<Serializer>());
            // The process-wide one would keep every leaf that crashes, with all this harness gave it, until the run ends.
            services.AddSingleton(new LeafResidentWorkingSet(1L << 30));
            var gate = Substitute.For<IRoutedIncarnationGate>();
            gate.IsOpen.Returns(_ => !BesideOlderSilo);
            gate.MayRunOlderSilo.Returns(_ => BesideOlderSilo);
            services.AddSingleton(gate);
            Cuts?.Register(services);
            if (DivisionQueue is not null)
                services.AddSingleton(DivisionQueue);
            if (WritesLog)
                services.AddSingleton<ICommitLogWriter>(Writer = Cuts is null
                    ? new DeferredWorkWriter(Wal, ReportsOffsets, MergeMode ?? LatticeMergeMode.LwwRegister) { ClusterId = ClusterId }
                    : new FencedDeferredWorkWriter(Wal, ReportsOffsets, MergeMode ?? LatticeMergeMode.LwwRegister, Cuts) { ClusterId = ClusterId });
            if (Shapes is not null)
                services.AddSingleton(Shapes);
            if (LearnsMergeMode)
                services.AddSingleton<ILatticeMergeModeResolver>(new ChangingMergeModeResolver(() => MergeMode));
            else if (MergeMode is { } mode)
                services.AddSingleton<ILatticeMergeModeResolver>(new FixedMergeModeResolver(mode));
            if (Timers is { } timers)
            {
                factory.GetGrain<IShardRootGrain>(Arg.Any<string>()).Returns(ShardRoot);
                var registry = Substitute.For<ITimerRegistry>();
                registry.RegisterGrainTimer(
                        Arg.Any<IGrainContext>(),
                        Arg.Any<Func<Func<CancellationToken, Task>, CancellationToken, Task>>(),
                        Arg.Any<Func<CancellationToken, Task>>(),
                        Arg.Any<GrainTimerCreationOptions>())
                    .Returns(ci =>
                    {
                        var timer = Substitute.For<IGrainTimer>();
                        timers.Add(new SplitCompletionTimer(
                            ci.ArgAt<Func<CancellationToken, Task>>(2), ci.ArgAt<GrainTimerCreationOptions>(3), timer));
                        return timer;
                    });
                services.AddSingleton(registry);
            }

            var context = Substitute.For<IGrainContext>();
            context.GrainId.Returns(GrainId.Create("leaf", _key.ToString("N")));
            context.ActivationServices.Returns(services.BuildServiceProvider());
            Deactivated = false;
            context.When(c => c.Deactivate(Arg.Any<DeactivationReason>(), Arg.Any<CancellationToken>())).Do(_ => Deactivated = true);

            var options = TestOptionsResolver.Create(
                baseOptions: new LatticeOptions
                {
                    WalPartitions = Wal.Length,
                    WalMaterialiserMaxConcurrentReplays = MaxConcurrentReplays,
                    WalReplaySliceBudget = Cuts is null ? LatticeOptions.DefaultWalReplaySliceBudget : 1,
                    MaterialiserCheckpointInterval = PersistInterval,
                    MaterialiserCheckpointEntries = 1_000_000,
                    LeafSnapshotReClassifyEveryNCheckpoints = 1,
                    MaxLeafBytes = MaxLeafBytes,
                    LeafReplayBarrierWaitBudget = WaitBudget,
                    MaxDurableUnresolvedReplayWork = Cap,
                    TombstoneGracePeriod = CleansUpAfter,
                    AsyncLeafSplitCompletion = AsyncSplits,
                },
                maxLeafKeys: MaxLeafKeys,
                shardCount: 1,
                factory: factory);
            if (RoutedTo is { } shard)
                factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(Arg.Any<string>())
                    .Returns(new ShardMap { Slots = [.. Enumerable.Repeat(shard, LatticeConstants.DefaultVirtualShardCount)] });
            Factory = factory;
            if (Map is not null)
                factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).GetShardMapAsync(Arg.Any<string>()).Returns(_ => Task.FromResult<ShardMap?>(Map));
            Connect?.Invoke(factory, () => activation != _activation);
            var origin = Substitute.For<ILatticeOriginClusterIdResolver>();
            origin.Resolve(Arg.Any<string>()).Returns(ClusterId);
            Grain = new BPlusLeafGrain(context, State, factory, options, TestMutationObservers.NoObservers(), origin);
            if (Clock is not null)
                Grain.MissingValueClock = Clock;
            await LeafActivationHarness.ActivateAsync(Grain, CancellationToken.None);
        }

        /// <summary>Ends the activation: cleanly, or by a crash after one more ordinary row write.</summary>
        internal async Task RestartAsync(bool cleanly)
        {
            if (cleanly)
            {
                await ((IGrainBase)Grain).OnDeactivateAsync(
                    new DeactivationReason(DeactivationReasonCode.ShuttingDown, "restart"), CancellationToken.None);
            }
            else
            {
                await Grain.SetPrevSiblingAsync(GrainId.Create("leaf", Guid.NewGuid().ToString("N")));
            }

            await ActivateAsync();
        }

        /// <summary>A saga's prepare and an unrelated row in partition 1, and its commit in partition 0.</summary>
        internal static (DeferredWorkLeaf Leaf, string Key) WithCommittedSaga(
            Guid saga, bool stampOriginal = false, int cap = LatticeOptions.DefaultMaxDurableUnresolvedReplayWork)
        {
            var key = DeferredWorkKey(1);
            var leaf = new DeferredWorkLeaf { Cap = cap };
            leaf.Wal[0].GrowTo(1, _ => BuildTerminal(saga, committed: true));
            leaf.Wal[1].GrowTo(2, o => o == 1
                ? BuildPreparedSet(saga, key, DeferredWorkValue("saga"), hlcPhysical: 100) with { PrepareStampOriginal = stampOriginal }
                : BuildCommittedSet(DeferredWorkKey(1, 1), DeferredWorkValue("other"), hlcPhysical: 110));
            return (leaf, key);
        }
    }

    private static string DeferredWorkKey(int partition, int n = 0, int partitions = DeferredWorkPartitions) => Enumerable.Range(0, 4096)
        .Select(i => $"key{i:D4}").Where(k => WalPartitionHash.Compute(k, partitions) == partition).Skip(n).First();

    private static byte[] DeferredWorkValue(string value) => Encoding.UTF8.GetBytes(value);

    [TestCase(true)]
    [TestCase(false)]
    public async Task Committed_saga_write_survives_the_restart_after_a_replay_that_deferred_its_commit(bool cleanly)
    {
        var (leaf, key) = DeferredWorkLeaf.WithCommittedSaga(Guid.NewGuid());
        await leaf.ActivateAsync();
        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("saga")), "precondition: the replay applied the commit");

        for (var restart = 0; restart < 3; restart++)
        {
            await leaf.RestartAsync(cleanly);
            Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("saga")), $"restart {restart}");
        }
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task Range_delete_survives_the_restart_after_a_replay_that_deferred_it(bool cleanly)
    {
        var (key, other) = (DeferredWorkKey(1), DeferredWorkKey(1, 1));
        var leaf = new DeferredWorkLeaf();
        leaf.Wal[0].GrowTo(1, _ => BuildDeleteRange(key, key + "\0", hlcPhysical: 300, treeId: MaterialiserTreeId));
        leaf.Wal[1].GrowTo(2, o => BuildCommittedSet(o == 1 ? key : other, DeferredWorkValue("v"), hlcPhysical: 100));
        await leaf.ActivateAsync();
        Assert.That(await leaf.Grain.GetAsync(key), Is.Null, "precondition: the replay applied the delete");

        for (var restart = 0; restart < 3; restart++)
        {
            await leaf.RestartAsync(cleanly);
            Assert.That(await leaf.Grain.GetAsync(key), Is.Null, $"restart {restart}");
            Assert.That(await leaf.Grain.GetAsync(other), Is.EqualTo(DeferredWorkValue("v")));
        }
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task Saga_write_replayed_before_its_commit_arrives_survives_the_next_restart(bool cleanly)
    {
        var saga = Guid.NewGuid();
        var (leaf, key) = DeferredWorkLeaf.WithCommittedSaga(saga);
        var commits = new GrowingWal();
        leaf.Wal[0] = commits;

        // The leaf restarts while the saga is undecided; then the commit arrives.
        await leaf.ActivateAsync();
        commits.GrowTo(1, _ => BuildTerminal(saga, committed: true));
        await leaf.Grain.ApplyTxTerminalAsync(saga, committed: true);
        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("saga")), "precondition: the commit landed");

        for (var restart = 0; restart < 3; restart++)
        {
            await leaf.RestartAsync(cleanly);
            Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("saga")), $"restart {restart}");
        }
    }

    [Test]
    public async Task Record_whose_effect_the_snapshot_holds_leaves_the_row_and_the_snapshot_names_nothing()
    {
        var (leaf, _) = DeferredWorkLeaf.WithCommittedSaga(Guid.NewGuid());
        await leaf.ActivateAsync();
        Assert.That(leaf.Stored!.UnappliedReplayRecords, Is.Not.Empty, "precondition: the mid-replay snapshot names what it lacks");
        Assert.That(leaf.Row.UnresolvedReplayWork, Is.Not.Empty, "precondition: the row still holds it");

        await leaf.RestartAsync(cleanly: true);
        await leaf.RestartAsync(cleanly: false);

        Assert.That(leaf.Stored!.UnappliedReplayRecords, Is.Not.Null.And.Empty);
        Assert.That(leaf.Row.UnresolvedReplayWork, Is.Null.Or.Empty);
    }

    /// <summary>
    /// A crash after the snapshot that holds a record's effect, before the row write that drops
    /// the record. The snapshot may also hold later changes the record must not undo: the row it
    /// would overwrite, or the gap a delete left once its tombstone was reaped.
    /// </summary>
    [TestCase("newer")]
    [TestCase("newer-migrated")]
    [TestCase("reaped")]
    public async Task Record_the_stored_snapshot_holds_is_not_applied_again(string later)
    {
        var (leaf, key) = DeferredWorkLeaf.WithCommittedSaga(Guid.NewGuid());
        await leaf.ActivateAsync();
        await ((IGrainBase)leaf.Grain).OnDeactivateAsync(
            new DeactivationReason(DeactivationReasonCode.ShuttingDown, "restart"), CancellationToken.None);
        leaf.EditRow(row => Assert.That(row.UnresolvedReplayWork, Is.Not.Empty, "precondition: the row write did not happen yet"));

        var rows = new List<LeafSnapshotRow>();
        foreach (var row in leaf.Stored!.EnumerateRows())
        {
            if (row.Key != key)
                rows.Add(row);
            else if (later != "reaped")
                rows.Add(new LeafSnapshotRow(key, new LwwValue<byte[]>
                {
                    Value = DeferredWorkValue("newer"),
                    Timestamp = new HybridLogicalClock { WallClockTicks = 500 },
                    IsMigrated = later == "newer-migrated",
                }));
        }
        leaf.Stored.Rows = rows;
        leaf.Stored.EncodedRows = null;

        await leaf.ActivateAsync();

        Assert.That(await leaf.Grain.GetAsync(key), later == "reaped" ? Is.Null : Is.EqualTo(DeferredWorkValue("newer")));
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task Saga_write_survives_when_the_store_refuses_or_fails_capture(bool refuses)
    {
        var (leaf, key) = DeferredWorkLeaf.WithCommittedSaga(Guid.NewGuid());
        // The failing store lands only the save taken mid-replay, and still reports a fault, as a
        // lost reply does. The leaf cannot tell, so it must assume the snapshot claims past the saga.
        leaf.OnSave = blob => refuses ? LeafSnapshotSaveOutcome.Declined : Land(blob);
        await leaf.ActivateAsync();

        for (var restart = 0; restart < 3; restart++)
        {
            await leaf.RestartAsync(cleanly: restart == 2);
            Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("saga")), $"restart {restart}");
        }

        LeafSnapshotSaveOutcome Land(LeafSnapshotBlob blob)
        {
            if (blob.UnappliedReplayRecords is { Length: > 0 })
                leaf.Stored = blob;
            throw new IOException("the reply was lost");
        }
    }

    public enum RowWriteAtTheCapture { Lands, Fails, LosesItsEtag, IsInFlight }

    /// <summary>
    /// The checkpoint a snapshot claims can be ahead of the leaf's row, and so can the record that
    /// let it advance. The silo then crashes: a snapshot that claims past a record nobody holds
    /// loses the record's effect, whether or not it names the record.
    /// </summary>
    [Test]
    public async Task Snapshot_does_not_claim_past_a_record_the_stored_row_does_not_hold(
        [Values] RowWriteAtTheCapture rowWrite)
    {
        var (key, other) = (DeferredWorkKey(1), DeferredWorkKey(1, 1));
        var leaf = new DeferredWorkLeaf { PersistInterval = TimeSpan.FromHours(1) };
        leaf.Wal[0].GrowTo(1, _ => BuildDeleteRange(key, key + "\0", hlcPhysical: 300, treeId: MaterialiserTreeId));
        leaf.Wal[1].GrowTo(3, o => BuildCommittedSet(o == 1 ? key : other, DeferredWorkValue("v"), hlcPhysical: 100));
        var captured = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var siloIsGone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = new List<Task>();
        leaf.Wal[1].OnRead = async () =>
        {
            Assert.That(leaf.Row.UnresolvedReplayWork, Is.Null.Or.Empty, "precondition: only the activation holds the record");
            leaf.State.ThrowOnWrite = rowWrite switch
            {
                RowWriteAtTheCapture.Fails => new IOException("the row write failed"),
                RowWriteAtTheCapture.LosesItsEtag => new InconsistentStateException("another writer won", "1", "2"),
                _ => null,
            };
            if (rowWrite == RowWriteAtTheCapture.IsInFlight)
            {
                leaf.State.BeforeWrite = () => siloIsGone.Task;
                pending.Add(leaf.Grain.SetPrevSiblingAsync(GrainId.Create("leaf", Guid.NewGuid().ToString("N"))));
            }

            pending.Add(leaf.Grain.CaptureSnapshotAsync());
            await Task.WhenAny(pending[^1], Task.Delay(TimeSpan.FromSeconds(1)));
            captured.TrySetResult();
            await siloIsGone.Task;
        };

        pending.Add(leaf.ActivateAsync());
        try
        {
            await captured.Task.WaitAsync(TimeSpan.FromSeconds(30));
            if (rowWrite == RowWriteAtTheCapture.Lands)
            {
                // An idle leaf may never write its row again, so the capture itself must reach this far.
                Assert.That(leaf.Stored!.SnapshotOffsetsByPartition![0], Is.EqualTo(leaf.Wal[0].Head - 1));
                Assert.That(leaf.Row.UnresolvedReplayWork, Has.Count.EqualTo(1));
            }
        }
        finally
        {
            // The silo crashes. Its activation ends too, or it would keep a permit of the
            // process's replay gate, and a few of these cases would use up every one.
            leaf.Crash();
            siloIsGone.SetException(new IOException("the silo is gone"));
            await Task.WhenAll(pending.ToArray()).ContinueWith(_ => { }, TaskScheduler.Default).WaitAsync(TimeSpan.FromSeconds(30));
        }
        leaf.Wal[1].OnRead = null;
        await leaf.ActivateAsync();

        Assert.That(await leaf.Grain.GetAsync(key), Is.Null, "an acknowledged range delete must not be undone");
        Assert.That(await leaf.Grain.GetAsync(other), Is.EqualTo(DeferredWorkValue("v")));
    }
    /// <summary>
    /// A prepare whose saga never ends stays recorded for good (issue #2183). It may hold a claim
    /// back only while the row lacks it, and then no longer than the next timer tick of a leaf that
    /// gets no traffic, or it would hold back the trimming of the log with it.
    /// </summary>
    [Test]
    public async Task Orphaned_prepare_holds_an_idle_leafs_claim_back_only_until_its_row_is_written()
    {
        var leaf = new DeferredWorkLeaf { PersistInterval = TimeSpan.FromHours(1), FailRowWrites = true };
        leaf.Wal[1].GrowTo(3, o => o == 1
            ? BuildPreparedSet(Guid.NewGuid(), DeferredWorkKey(1), DeferredWorkValue("orphan"), hlcPhysical: 100)
            : BuildCommittedSet(DeferredWorkKey(1, 1), DeferredWorkValue("other"), hlcPhysical: 110));
        await leaf.ActivateAsync();
        await leaf.Grain.CaptureSnapshotAsync();
        Assert.That(leaf.Row.UnresolvedReplayWork, Is.Null.Or.Empty, "precondition: no row write landed");
        Assert.That(leaf.Stored?.SnapshotOffsetsByPartition![1] ?? -1, Is.LessThan(1), "nothing but this activation holds the prepare");

        leaf.FailRowWrites = false;
        await leaf.Grain.OnCoverageLagTimerTickAsync(CancellationToken.None);

        Assert.That(leaf.Stored!.SnapshotOffsetsByPartition![1], Is.EqualTo(leaf.Wal[1].Head - 1));
        Assert.That(leaf.Stored.UnappliedReplayRecords, Has.Length.EqualTo(1), "the orphan is still undecided");
        Assert.That(leaf.Row.UnresolvedReplayWork, Has.Count.EqualTo(1));
    }
    [Test]
    public async Task Applied_records_that_wait_for_a_snapshot_take_no_ledger_slot()
    {
        var (leaf, key) = DeferredWorkLeaf.WithCommittedSaga(Guid.NewGuid(), cap: 2);
        await leaf.ActivateAsync();
        Assert.That(leaf.State.State.UnresolvedReplayWork, Has.Count.EqualTo(2), "precondition: applied records fill the cap");

        // Another deferred record arrives, past the head of its window so nothing else admits it.
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        leaf.Wal[0].GrowTo(3, o => o == 2
            ? BuildCommittedSet(DeferredWorkKey(0), DeferredWorkValue("v"), hlcPhysical: 120)
            : BuildDeleteRange(key, key + "\0", hlcPhysical: 300, treeId: MaterialiserTreeId));
        // Partition 1 has more to read, so it is read last and partition 0 has to defer.
        leaf.Wal[1].GrowTo(12, o => BuildCommittedSet(DeferredWorkKey(1, (int)o), DeferredWorkValue("v"), hlcPhysical: 130));
        var refused = await RecordMeasurementsAsync(
            LatticeMetrics.LeafDeferredTerminalsDroppedAtCap, () => leaf.Grain.DriveStarvedCheckpointAsync());

        Assert.That(refused.Where(m => Equals(m.Tags[LatticeMetrics.TagTree], MaterialiserTreeId)).Sum(m => m.Value), Is.Zero,
            "a refused record holds the checkpoint back");
        Assert.That(await leaf.Grain.GetAsync(key), Is.Null);
    }

    [Test]
    public async Task Older_snapshot_store_keeps_no_record_that_could_undo_a_newer_row()
    {
        var (leaf, key) = DeferredWorkLeaf.WithCommittedSaga(Guid.NewGuid());
        leaf.StoreIsOlder = true;
        await leaf.ActivateAsync();

        Assert.That(leaf.State.State.UnresolvedReplayWork?.Where(e => e.Mutation.Key == key), Is.Null.Or.Empty,
            "a store that drops the list cannot tell a later activation that its rows hold the effect");
    }

    [Test]
    public async Task Older_snapshot_store_does_not_let_a_kept_record_undo_a_newer_row()
    {
        var (leaf, key) = DeferredWorkLeaf.WithCommittedSaga(Guid.NewGuid(), stampOriginal: true);
        leaf.StoreIsOlder = true;
        await leaf.ActivateAsync();
        Assert.That(leaf.Row.UnresolvedReplayWork, Is.Not.Empty, "precondition: the row still holds the record");
        leaf.Stored!.EncodedRows = null;
        leaf.Stored.Rows = [new LeafSnapshotRow(key, new LwwValue<byte[]>
        {
            Value = DeferredWorkValue("newer"),
            Timestamp = new HybridLogicalClock { WallClockTicks = 500 },
            IsMigrated = true,
        })];

        await leaf.ActivateAsync();

        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("newer")));
    }

    // A rolling upgrade from v10.6.0: the leaf's silo is new, its snapshot store's may not be yet.
    [TestCase(false)]
    [TestCase(true)]
    public async Task Row_and_snapshot_v10_6_0_left_mid_replay_are_repaired(bool storeIsOlder)
    {
        var (leaf, key) = DeferredWorkLeaf.WithCommittedSaga(Guid.NewGuid(), stampOriginal: true);
        LeafNodeState? midReplayRow = null;
        LeafSnapshotBlob? midReplaySnapshot = null;
        leaf.OnSave = blob =>
        {
            if (blob.UnappliedReplayRecords is { Length: > 0 })
                (midReplayRow, midReplaySnapshot) = (leaf.Row, blob);
            return LeafSnapshotSaveOutcome.Kept;
        };
        await leaf.ActivateAsync();
        leaf.OnSave = null;

        // What v10.6.0 leaves when it stops there: the same row, and a snapshot with no list.
        leaf.EditRow(row => row.UnresolvedReplayWork = midReplayRow!.UnresolvedReplayWork);
        midReplaySnapshot!.UnappliedReplayRecords = null;
        leaf.Stored = midReplaySnapshot;
        leaf.StoreIsOlder = storeIsOlder;
        await leaf.ActivateAsync();

        for (var restart = 0; restart < 3; restart++)
        {
            await leaf.RestartAsync(cleanly: restart == 1);
            Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("saga")), $"restart {restart}");
        }
    }

    [Test]
    public async Task Projection_rebuild_keeps_the_records_the_stored_snapshot_lacks()
    {
        var (leaf, key) = DeferredWorkLeaf.WithCommittedSaga(Guid.NewGuid());
        await leaf.ActivateAsync();
        leaf.OnSave = _ => LeafSnapshotSaveOutcome.Declined;
        leaf.Wal[0].TrimThrough(1);
        leaf.Wal[1].TrimThrough(2);

        await leaf.Grain.RebuildProjectionFromWalAsync();
        await leaf.ActivateAsync();

        Assert.That(await leaf.Grain.GetAsync(key), Is.EqualTo(DeferredWorkValue("saga")));
    }

    [Test]
    public async Task Capture_does_not_divide_a_leaf_while_a_deferred_range_delete_is_unapplied()
    {
        var (deleted, big) = (DeferredWorkKey(1, 3), new string('x', 512));
        var leaf = new DeferredWorkLeaf { MaxLeafBytes = 1024 };
        var moved = new List<KeyValuePair<string, LwwValue<byte[]>>>();
        leaf.Sibling.MergeEntriesAsync(Arg.Do<Dictionary<string, LwwValue<byte[]>>>(moved.AddRange)).Returns(Task.CompletedTask);
        leaf.Wal[0].GrowTo(1, _ => BuildDeleteRange(deleted, deleted + "\0", hlcPhysical: 300, treeId: MaterialiserTreeId));
        leaf.Wal[1].GrowTo(4, o => BuildCommittedSet(DeferredWorkKey(1, (int)o - 1), DeferredWorkValue(big), hlcPhysical: 100));

        await leaf.ActivateAsync();
        await leaf.Grain.CaptureSnapshotAsync();

        Assert.That(moved.Where(row => row.Key == deleted && !row.Value.IsTombstone), Is.Empty,
            "the sibling starts past the range delete, so a live row moved to it would stay live");
        Assert.That(moved, Is.Not.Empty, "the leaf divides once the delete is applied");
    }
}