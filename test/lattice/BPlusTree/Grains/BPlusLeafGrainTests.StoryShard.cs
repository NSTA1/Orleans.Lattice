using System.Reflection;
using Castle.DynamicProxy;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>A reference to a grain of a <see cref="StoryShard"/>: it finds the activation of the moment, as a silo does.</summary>
    private sealed class StoryReference(IGrainContext context, Func<MethodInfo, object?[], object?> call) : IInterceptor
    {
        private static readonly ProxyGenerator Proxies = new();

        internal static T To<T>(GrainId id, Func<MethodInfo, object?[], object?> call) where T : class
        {
            var context = Substitute.For<IGrainContext>();
            context.GrainId.Returns(id);
            return To<T>(context, call);
        }

        internal static T To<T>(IGrainContext context, Func<MethodInfo, object?[], object?> call) where T : class =>
            (T)Proxies.CreateInterfaceProxyWithoutTarget(typeof(T), [typeof(IGrainBase)], new StoryReference(context, call));

        public void Intercept(IInvocation invocation) =>
            invocation.ReturnValue = invocation.Method.Name == "get_GrainContext" ? context : call(invocation.Method, invocation.Arguments);
    }

    /// <summary>An atomic batch, with what each of its keys is to hold.</summary>
    private sealed record StoryBatch(int Number)
    {
        internal Guid Id { get; } = Guid.NewGuid();
        internal Dictionary<string, byte[]> Values { get; } = [];
        internal Dictionary<string, (byte[] Delta, LatticeMergeMode Kind)> Changes { get; } = [];
        internal Dictionary<string, long> Amounts { get; } = [];
        internal Dictionary<string, string> Plain { get; } = [];
        internal HashSet<string> Deletes { get; } = [];
        internal Dictionary<string, HybridLogicalClock>? Stamps { get; set; }
        internal bool Committed { get; set; }

        /// <summary>Whether its end says nothing but how it ended, as that of another cluster's batch.</summary>
        internal bool IsEndSilent { get; set; }
    }

    /// <summary>
    /// A shard as a silo runs it, without a silo: the real shard root, parent nodes and leaves, one log, and a snapshot store
    /// for each leaf. A leaf is born when somebody first calls it. Everything is lost with an activation except
    /// what was stored. A stopped activation takes no call and reaches nobody: one that went on in memory would finish what
    /// the stop was to interrupt, and hide the fault.
    /// </summary>
    private sealed class StoryShard
    {
        private static readonly ServiceProvider Serialization = new ServiceCollection().AddSerializer().BuildServiceProvider();
        private static readonly string[] Questions = ["Get", "Route", "Count", "Is", "Has", "Try", "Survey"];

        private readonly Dictionary<GrainId, IBPlusLeafGrain> _leafReferences = [];
        private readonly Dictionary<GrainId, IBPlusInternalGrain> _nodeReferences = [];
        private readonly Dictionary<GrainId, BPlusInternalGrain> _nodes = [];
        private readonly Dictionary<GrainId, Task> _openings = [];
        private readonly Dictionary<string, ILeafCacheGrain> _caches = [];
        private readonly int _maxLeafKeys;
        private readonly int _index;
        private LatticeMergeMode? _declared;
        internal LatticeMergeMode? Declared => _declared;
        private ShardRootState _rootRow = new();
        private readonly IShardRootGrain _rootReference;
        private int _callsUntilCut = -1;
        private Action? _onCut;

        internal GrowingWal[] Wal { get; } = [new(), new()];
        internal Dictionary<GrainId, DeferredWorkLeaf> Leaves { get; } = [];

        /// <summary>By leaf and partition, how far the leaf lets the log be trimmed.</summary>
        internal Dictionary<GrainId, long[]> Pins { get; } = [];
        internal ShardRootGrain Root { get; private set; } = null!;

        /// <summary>The stopped leaves that no call opens.</summary>
        internal HashSet<DeferredWorkLeaf> Down { get; } = [];

        /// <summary>Whether a silo of v10.6.0 may run, as the shard root sees it.</summary>
        internal bool MayRunOlderSilo { get; init; }

        /// <summary>What every write of the shard root's row fails with, if it does.</summary>
        internal Exception? RootRowFault { get; set; }

        /// <summary>Answers a call of a leaf in its place, or returns <see langword="null"/>.</summary>
        internal Func<GrainId, DeferredWorkLeaf, MethodInfo, object?[], object?>? InPlaceOfLeaf { get; set; }

        /// <summary>Whether the shard root leaves the calls of leaves unanswered.</summary>
        internal bool IsRootSilent { get; set; }

        /// <summary>Whether the registry leaves the questions of leaves unanswered.</summary>
        internal bool IsRegistrySilent { get; set; }

        /// <summary>Runs before the registry answers a leaf, with the name of the question.</summary>
        internal Action<string>? OnRegistryAsked { get; set; }

        /// <summary>Whether the end of a batch says what the batch had changed. That of a v10.6.0 coordinator does not.</summary>
        internal bool EndsBringChanges { get; set; } = true;

        /// <summary>The id of the cluster if the tree declares nothing.</summary>
        internal string ClusterId { get; init; } = string.Empty;

        /// <summary>The name of the tree, if the shard is one of a copy. Its batches are on record under that name.</summary>
        internal string? CopyOf { get; init; }
        internal int NodeCount => _nodes.Count;

        /// <summary>How many snapshots were stored while an entry waited for one that had left the leaf's row.</summary>
        internal int BrokenLedgers { get; private set; }

        /// <summary>The shard root's own writer, for the ends of batches.</summary>
        internal DeferredWorkWriter Terminals { get; }

        /// <summary>Runs once a leaf has taken rows of a division, and before the one that sent them hears of it.</summary>
        internal Func<Task>? OnHandedOver { get; set; }

        /// <summary>By name, how often leaves, parents and caches have been called.</summary>
        internal Dictionary<string, int> Calls { get; } = [];

        /// <summary>Whether the armed cut has struck.</summary>
        internal bool WasCut { get; private set; }

        /// <summary>What was decided about batches, and what of it is forgotten once <see cref="Clock"/> has gone on.</summary>
        internal TxRegistryGrain Registry { get; private set; }
        private readonly TxRegistryGrain _otherRegistry;
        internal ManualTimeProvider Clock { get; } = new(DateTimeOffset.UtcNow);
        internal Func<LeafSnapshotSaveOutcome> OnSave { get; init; } = static () => LeafSnapshotSaveOutcome.Kept;
        internal Func<TimeSpan> RowInterval { get; init; } = static () => TimeSpan.Zero;
        internal int Cap { get; init; } = LatticeOptions.DefaultMaxDurableUnresolvedReplayWork;

        /// <summary>When set, leaves can arm timers, and divide beside a write or not as this says.</summary>
        internal bool? AsyncSplits { get; init; }

        /// <param name="maxLeafKeys">How many keys a leaf holds before it divides.</param>
        /// <param name="declared">The kind of value the tree is declared to hold, if it is. Only a cluster that replicates declares one, so it has a name then.</param>
        /// <param name="index">The number of the shard. The one that a move copies to has another than the source, and a leaf tells another shard's records by it. A resized copy has the same.</param>
        internal StoryShard(int maxLeafKeys, LatticeMergeMode? declared = null, int index = 0)
        {
            _index = index;
            _maxLeafKeys = maxLeafKeys;
            _declared = declared;
            _rootReference = StoryReference.To<IShardRootGrain>(GrainId.Create("shard", $"{MaterialiserTreeId}/{_index}"), (method, args) =>
                IsRootSilent ? Failed(method.ReturnType) : method.Invoke(Root, BindingFlags.DoNotWrapExceptions, null, args, null));
            Terminals = new(Wal, reportsOffsets: true, declared ?? LatticeMergeMode.LwwRegister);
            (Registry, _otherRegistry) = (NewRegistry(), NewRegistry());

            TxRegistryGrain NewRegistry()
            {
                var context = Substitute.For<IGrainContext>();
                context.GrainId.Returns(GrainId.Create("tx-registry", MaterialiserTreeId));
                var options = Substitute.For<IOptionsMonitor<LatticeOptions>>();
                options.Get(Arg.Any<string>()).Returns(new LatticeOptions { WalPartitions = Wal.Length });
                return new(context, Substitute.For<IGrainFactory>(), options, NullLogger<TxRegistryGrain>.Instance, new FakePersistentState<TxRegistryState>()) { TimeProvider = Clock };
            }
        }

        /// <summary>The shard this one is copied to: by a resize it is one of the tree "copy", and by a move the shard with the index 1.</summary>
        private StoryShard? _other;

        /// <summary>Both ask one registry about batches from then on, as in a cluster.</summary>
        internal void CopiesTo(StoryShard other)
        {
            _other = other;
            other.Registry = Registry;
        }

        /// <summary>What a sender of an older build does not say beside a copied row.</summary>
        internal string[] NotesLeftOut { get; set; } = [];

        /// <summary>Nor does a row say anything itself, as one that comes from a leaf of v10.6.0.</summary>
        internal bool GetsSilentRows { get; set; }

        /// <summary>The same for a sweep that is under way.</summary>
        internal string[] LeftOutOfSweep { get; set; } = [];

        /// <summary>Whether the end of a committed batch brings its values. That of another cluster's batch never does.</summary>
        internal bool EndsBringValues { get; set; } = true;

        /// <summary>Called with the name of each call from outside, before it is made.</summary>
        internal Action<string>? BeforeCall { get; set; }

        /// <summary>What a caller does once the end of a batch has been told from outside, before the one who told it goes on.</summary>
        internal Func<Task>? AfterEnd { get; set; }

        /// <summary>For a coordinator that works on this shard and on the one it is copied to.</summary>
        internal IGrainFactory ForCoordinator()
        {
            var factory = Substitute.For<IGrainFactory>();
            Connect(factory);
            return factory;
        }

        /// <summary>This shard's root as another shard or a coordinator calls it: it gets copies of the arguments.</summary>
        internal IShardRootGrain FromOutside() => StoryReference.To<IShardRootGrain>(GrainId.Create("shard", "copy/0"), (method, args) =>
        {
            var copier = Serialization.GetRequiredService<DeepCopier>();
            foreach (var note in NotesLeftOut.Concat(LeftOutOfSweep))
                RequestContext.Remove(note);
            BeforeCall?.Invoke(method.Name);
            var answer = method.Invoke(Root, BindingFlags.DoNotWrapExceptions, null, [.. args.Select(arg => arg is null or string or ValueType ? arg
                : arg is Dictionary<string, LwwValue<byte[]>> rows && GetsSilentRows ? copier.Copy(rows.ToDictionary(static row => row.Key, static row => row.Value with { VectorClock = null }))
                : copier.Copy(arg))], null);
            return answer is Task<WalRecord?> end && method.Name == nameof(IShardRootGrain.AppendTxTerminalAsync) && AfterEnd is { } next ? ThenAsync(end, next) : answer;

            static async Task<WalRecord?> ThenAsync(Task<WalRecord?> end, Func<Task> next)
            {
                var record = await end;
                RequestContext.Clear();
                await next();
                return record;
            }
        });

        /// <summary>The tree declares a kind of value while its log is kept. The leaves hear of it when they open.</summary>
        internal async Task DeclareAsync(LatticeMergeMode kind)
        {
            _declared = kind;
            foreach (var leaf in Leaves.Values.ToArray())
            {
                leaf.MergeMode = kind;
                leaf.Crash();
                await ReopenAsync(leaf);
            }
        }

        private static T Copy<T>(T value) => Serialization.GetRequiredService<DeepCopier<T>>().Copy(value)!;

        /// <summary>The next <paramref name="calls"/> changing calls and row writes go through, and the one after that fails.</summary>
        internal void Cut(int calls, Action? onCut)
        {
            (_callsUntilCut, _onCut, WasCut) = (calls, onCut, false);
        }

        internal void Heal() => (_callsUntilCut, _onCut) = (-1, null);

        private bool Strikes()
        {
            if (_callsUntilCut < 0 || _callsUntilCut-- > 0)
                return false;
            WasCut = true;
            _onCut?.Invoke();
            return true;
        }

        internal async Task OpenRootAsync()
        {
            var state = new FakePersistentState<ShardRootState> { State = Copy(_rootRow) };
            state.OnWriteState = row =>
            {
                if (Strikes())
                    throw new IOException("the shard root's row was not stored");
                if (RootRowFault is { } fault)
                    throw fault;
                _rootRow = Copy(row);
            };
            var context = Substitute.For<IGrainContext>();
            context.GrainId.Returns(GrainId.Create("shard", $"{MaterialiserTreeId}/{_index}"));
            var services = new ServiceCollection()
                .AddSingleton<ICommitLogWriter>(Terminals)
                .AddSingleton(Serialization.GetRequiredService<DeepCopier>());
            if (_declared is { } declared)
                services.AddSingleton<ILatticeMergeModeResolver>(new FixedMergeModeResolver(declared));
            if (MayRunOlderSilo)
            {
                var gate = Substitute.For<IRoutedIncarnationGate>();
                gate.MayRunOlderSilo.Returns(true);
                services.AddSingleton(gate);
            }

            context.ActivationServices.Returns(services.BuildServiceProvider());
            var factory = Substitute.For<IGrainFactory>();
            var options = TestOptionsResolver.Create(new LatticeOptions { WalPartitions = Wal.Length }, _maxLeafKeys, maxInternalChildren: 4, shardCount: 1, factory: factory);
            Connect(factory);
            Root = new ShardRootGrain(context, state, factory, options, NullLogger<ShardRootGrain>.Instance, TestMutationObservers.NoObservers());
            await ((IGrainBase)Root).OnActivateAsync(CancellationToken.None);
        }

        /// <summary>A stopped activation (<paramref name="isGone"/>) reaches nobody any more.</summary>
        private void Connect(IGrainFactory factory, Func<bool>? isGone = null)
        {
            var registry = isGone is null ? Registry
                : StoryReference.To<ITxRegistryGrain>(GrainId.Create("tx-registry", MaterialiserTreeId), (method, args) =>
                {
                    OnRegistryAsked?.Invoke(method.Name);
                    return IsRegistrySilent ? Failed(method.ReturnType) : method.Invoke(Registry, BindingFlags.DoNotWrapExceptions, null, args, null);
                });
            factory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(call => From(LeafReference(call.ArgAt<GrainId>(0))));
            factory.GetGrain<IBPlusLeafGrain>(Arg.Any<Guid>()).Returns(call => From(LeafReference(GrainId.Create("leaf", call.ArgAt<Guid>(0).ToString("N")))));
            factory.GetGrain<IBPlusInternalGrain>(Arg.Any<GrainId>()).Returns(call => From(NodeReference(call.ArgAt<GrainId>(0))));
            factory.GetGrain<IBPlusInternalGrain>(Arg.Any<Guid>()).Returns(call => From(NodeReference(GrainId.Create("node", call.ArgAt<Guid>(0).ToString("N")))));
            factory.GetGrain<IShardRootGrain>(Arg.Any<string>()).Returns(call =>
                _other is { } other && (call.ArgAt<string>(0).StartsWith("copy/", StringComparison.Ordinal) || call.ArgAt<string>(0).EndsWith("/1", StringComparison.Ordinal))
                    ? other.FromOutside() : From(_rootReference));
            factory.GetGrain<ITxRegistryGrain>(Arg.Any<string>()).Returns(call =>
                CopyOf is null || TxRegistryRouting.TreeIdFromKey(call.ArgAt<string>(0)) == CopyOf ? registry : _otherRegistry);
            if (CopyOf is not null)
            {
                var trees = factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
                var entry = trees.GetEntryAsync(MaterialiserTreeId).Result! with { DerivedFrom = CopyOf };
                trees.GetEntryAsync(Arg.Any<string>()).Returns(entry);
            }

            factory.GetGrain<ILeafCacheGrain>(Arg.Any<string>()).Returns(call => CacheReference(call.ArgAt<string>(0)));

            T From<T>(T called) where T : class => isGone is null ? called
                : StoryReference.To<T>(((IGrainBase)called).GrainContext, (method, args) =>
                    isGone() ? Failed(method.ReturnType) : method.Invoke(called, BindingFlags.DoNotWrapExceptions, null, args, null));
        }

        /// <summary>
        /// What reads go through. It outlives its leaf, as on another silo. Every read asks the leaf: for a moment after an answer a
        /// cache gives its own, and a leaf that was stopped in that moment would not open at all, however often it is read.
        /// </summary>
        private ILeafCacheGrain CacheReference(string leaf)
        {
            if (_caches.TryGetValue(leaf, out var known))
                return known;
            var context = Substitute.For<IGrainContext>();
            context.GrainId.Returns(GrainId.Create("cache", leaf));
            var monitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
            monitor.Get(Arg.Any<string>()).Returns(new LatticeOptions { WalPartitions = Wal.Length, CacheTtl = TimeSpan.Zero });
            var factory = Substitute.For<IGrainFactory>();
            var options = TestOptionsResolver.Create(new LatticeOptions { WalPartitions = Wal.Length }, _maxLeafKeys, maxInternalChildren: 4, shardCount: 1, factory: factory);
            Connect(factory);
            var (cache, opening) = Open();
            return _caches[leaf] = StoryReference.To<ILeafCacheGrain>(context.GrainId, (method, args) =>
            {
                if (opening.IsFaulted)
                    (cache, opening) = Open();
                var stopped = Leaves.Values.FirstOrDefault(known => known.IsGone && known.Id.ToString() == leaf);
                var answer = Call(method, args, () => cache, opening);
                return stopped is null || answer is not Task || method.ReturnType == typeof(Task) ? answer
                    : typeof(StoryShard).GetMethod(nameof(AnswerOfAnOpenLeafAsync), BindingFlags.NonPublic | BindingFlags.Static)!
                        .MakeGenericMethod(method.ReturnType.GetGenericArguments()).Invoke(null, [answer, stopped, method.Name]);
            });

            (LeafCacheGrain Cache, Task Opening) Open()
            {
                var grain = new LeafCacheGrain(context, factory, monitor, options, TestOriginClusterIdResolver.Default()) { Clock = new ClockThatRunsOn() };
                return (grain, ((IGrainBase)grain).OnActivateAsync(CancellationToken.None));
            }
        }

        private IBPlusLeafGrain LeafReference(GrainId id) => _leafReferences.TryGetValue(id, out var known) ? known
            : _leafReferences[id] = StoryReference.To<IBPlusLeafGrain>(id, (method, args) =>
            {
                var leaf = LeafOf(id);
                if (Down.Contains(leaf))
                    return Failed(method.ReturnType);
                if (leaf.IsGone || _openings[id].IsFaulted)
                    _openings[id] = leaf.ActivateAsync();
                if (InPlaceOfLeaf?.Invoke(id, leaf, method, args) is { } answer)
                {
                    Calls[method.Name] = Calls.GetValueOrDefault(method.Name) + 1;
                    return answer;
                }

                return Call(method, args, () => leaf.Grain, _openings[id]);
            });

        private IBPlusInternalGrain NodeReference(GrainId id) => _nodeReferences.TryGetValue(id, out var known) ? known
            : _nodeReferences[id] = StoryReference.To<IBPlusInternalGrain>(id, (method, args) => Call(method, args, () => NodeOf(id), Task.CompletedTask));

        private object? Call(MethodInfo method, object?[] args, Func<object> grain, Task opening)
        {
            Calls[method.Name] = Calls.GetValueOrDefault(method.Name) + 1;
            var changes = !Questions.Any(method.Name.StartsWith);
            if (changes && Strikes())
                return Failed(method.ReturnType);
            var copier = Serialization.GetRequiredService<DeepCopier>();
            object?[] copies = [.. args.Select(arg => arg is null or string or ValueType ? arg : copier.Copy(arg))];
            if (method.Name == nameof(IBPlusLeafGrain.MergeEntriesAsync) && OnHandedOver is { } next)
                return OnceOpenAsync(opening, async () =>
                {
                    await (Task)Go()!;
                    await next();
                });
            if (opening.IsCompletedSuccessfully)
                return Go();
            var answer = method.ReturnType;
            return answer == typeof(Task) ? OnceOpenAsync(opening, () => (Task)Go()!)
                : typeof(StoryShard).GetMethod(nameof(AnswerOnceOpenAsync), BindingFlags.NonPublic | BindingFlags.Static)!
                    .MakeGenericMethod(answer.GetGenericArguments()).Invoke(null, [opening, (Func<object?>)Go]);

            object? Go() => method.Invoke(grain(), BindingFlags.DoNotWrapExceptions, null, copies, null);
        }

        private static async Task OnceOpenAsync(Task opening, Func<Task> call)
        {
            await opening;
            await call();
        }

        private static async Task<T> AnswerOnceOpenAsync<T>(Task opening, Func<object?> call)
        {
            await opening;
            return await (Task<T>)call()!;
        }

        private static async Task<T> AnswerOfAnOpenLeafAsync<T>(Task<T> read, DeferredWorkLeaf stopped, string name)
        {
            var answer = await read;
            Assert.That(stopped.IsGone, Is.False, $"{name} was answered for a leaf that was stopped, and the leaf did not open");
            return answer;
        }

        /// <summary>A minute passes whenever somebody looks.</summary>
        private sealed class ClockThatRunsOn : TimeProvider
        {
            private long _looks;

            public override long GetTimestamp() => Interlocked.Increment(ref _looks) * 60 * TimestampFrequency;
        }

        private static object Failed(Type answer)
        {
            var lost = new IOException("the silo that was called is gone");
            return answer == typeof(Task)
                ? Task.FromException(lost)
                : typeof(Task).GetMethods().Single(static m => m is { Name: nameof(Task.FromException), IsGenericMethod: true })
                    .MakeGenericMethod(answer.GetGenericArguments()).Invoke(null, [lost])!;
        }

        private BPlusInternalGrain NodeOf(GrainId id)
        {
            if (_nodes.TryGetValue(id, out var known))
                return known;
            var context = Substitute.For<IGrainContext>();
            context.GrainId.Returns(id);
            var factory = Substitute.For<IGrainFactory>();
            var options = TestOptionsResolver.Create(new LatticeOptions { WalPartitions = Wal.Length }, _maxLeafKeys, maxInternalChildren: 4, shardCount: 1, factory: factory);
            Connect(factory);
            var state = new FakePersistentState<InternalNodeState> { RecordExistsValue = false };
            state.OnWriteState = _ => state.RecordExistsValue = true;
            return _nodes[id] = new BPlusInternalGrain(context, state, factory, options);
        }

        internal DeferredWorkLeaf LeafOf(GrainId id)
        {
            if (Leaves.TryGetValue(id, out var known))
                return known;
            var leaf = new DeferredWorkLeaf
            {
                Key = id.GetGuidKey(),
                Wal = Wal,
                Clock = Clock,
                Unborn = true,
                WritesLog = true,
                DetectsTrim = true,
                MaxLeafKeys = _maxLeafKeys,
                MergeMode = _declared,
                Cap = Cap,
                PersistInterval = RowInterval(),
                Connect = Connect,
                HasNoRow = true,
                Timers = AsyncSplits is null ? null : [],
                AsyncSplits = AsyncSplits ?? true,
                ClusterId = _declared is null ? ClusterId : "here",
            };
            Leaves[id] = leaf;
            leaf.OnSave = _ =>
            {
                // Told from two counts, a leaf would not name in the snapshot what it lacks (issue #6964).
                if (leaf.Grain.AppliedReplayWorkOutsideLedgerForTest.Any())
                    BrokenLedgers++;
                return OnSave();
            };
            leaf.OnRowWrite = () =>
            {
                if (Strikes())
                    throw new IOException("the leaf's row was not stored");
            };
            // The leaf pins the log at its birth, once its row is stored. A call that does not reach it pins nothing.
            leaf.Reporter.SeedDurableMaterialiserBlockManyAsync(Arg.Any<string>(), Arg.Any<IReadOnlyList<MaterialiserPinReport>>(), Arg.Any<CancellationToken>())
                .Returns(call =>
                {
                    RaisePins(id, [.. call.ArgAt<IReadOnlyList<MaterialiserPinReport>>(1).Select(static report => report.CheckpointOffset)]);
                    return Task.FromResult(true);
                });
            leaf.Reporter.FlushDurableMaterialiserFrontierAsync(Arg.Any<string>(), Arg.Any<IReadOnlyList<MaterialiserPinReport>>(), Arg.Any<CancellationToken>())
                .Returns(call =>
                {
                    RaisePins(id, [.. call.ArgAt<IReadOnlyList<MaterialiserPinReport>>(1).Select(static report => report.CheckpointOffset)]);
                    return Task.FromResult(true);
                });
            _openings[id] = leaf.ActivateAsync();
            return leaf;
        }

        /// <summary>Opens a stopped leaf without a call that asks for it.</summary>
        internal Task ReopenAsync(DeferredWorkLeaf leaf) =>
            _openings[Leaves.Single(known => known.Value == leaf).Key] = leaf.ActivateAsync();

        private void RaisePins(GrainId leaf, long[] offsets)
        {
            var pins = Pins.TryGetValue(leaf, out var known) ? known : Pins[leaf] = [.. Wal.Select(static _ => -1L)];
            for (var p = 0; p < offsets.Length; p++)
                pins[p] = Math.Max(pins[p], offsets[p]);
        }

        /// <summary>Prepares the batch as the coordinator does. Returns whether it may commit.</summary>
        internal async Task<bool> PrepareAsync(StoryBatch batch)
        {
            using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
            LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/{_index}");
            LatticeTransactionContext.Set(batch.Id);
            Dictionary<string, HybridLogicalClock?>? stamps;
            try
            {
                var at = 0;
                using var prepared = LatticePreparedContext.BeginScope();
                using var atomic = LatticeAtomicBatchContext.With(
                    (batch.Values.Count, 0),
                    batch.Values.Keys.ToDictionary(static key => key, _ => at++),
                    batch.Changes.Count == 0 ? null : batch.Changes.ToDictionary(static c => c.Key, static c => c.Value.Delta),
                    batch.Deletes.Count == 0 ? null : batch.Deletes);
                using var kinds = LatticeStagedKindContext.With(batch.Changes.Count == 0 ? null : batch.Changes.ToDictionary(static c => c.Key, static c => c.Value.Kind));
                stamps = await Root.SetManyPreparedAsync([.. batch.Values]);
            }
            finally
            {
                LatticeTransactionContext.Set(Guid.Empty);
            }

            // Without a whole report the coordinator reads the stamps back, and a batch without them never commits.
            foreach (var exhaustive in new[] { false, true })
            {
                if (stamps is null || batch.Values.Keys.Except(stamps.Keys).Any())
                    stamps = await Root.GetOriginalPrepareStampsAsync(batch.Id, exhaustive);
            }

            if (stamps is null || batch.Values.Keys.Except(stamps.Keys).Any())
                return false;
            batch.Stamps = stamps.Where(static s => s.Value is not null).ToDictionary(static s => s.Key, static s => s.Value!.Value);
            return true;
        }

        internal Task DecideAsync(StoryBatch batch, bool committed)
        {
            batch.Committed = committed;
            return committed ? Registry.MarkCommittedAsync(batch.Id) : Registry.MarkAbortedAsync(batch.Id);
        }

        /// <summary>
        /// Tells the shard how the batch ended. The coordinator logs that after it, and then the decision may be forgotten. Returns what it logs.
        /// A shard that divides onto <paramref name="movedTo"/> does not pass the end of a committed batch on: the coordinator tells that shard too, after this one,
        /// and without the values of the keys that this one has a newer row for.
        /// </summary>
        internal async Task<WalRecord?> EndAsync(StoryBatch batch, bool logs, StoryShard? movedTo = null)
        {
            using var stamps = LatticeOriginalPrepareStampContext.With(batch is { Committed: true, IsEndSilent: false } ? batch.Stamps : null);
            using var changes = LatticeTerminalChangeContext.With(EndsBringChanges && batch.Committed && batch.Changes.Count > 0 ? new(batch.Changes) : null);
            using var deletes = LatticeTerminalDeleteContext.With(batch is { Committed: true, IsEndSilent: false, Deletes.Count: > 0 } ? batch.Deletes.ToDictionary(static key => key, static _ => true) : null);
            WalRecord? end, movedEnd = null;
            if (movedTo is null)
            {
                end = await Root.AppendTxTerminalAsync(batch.Id, batch.Committed, batch is { Committed: true, IsEndSilent: false } && EndsBringValues ? batch.Values : null, CancellationToken.None, inlineWalAppend: false);
            }
            else if (!EndsBringValues)
            {
                end = await Root.AppendTxTerminalAsync(batch.Id, batch.Committed, null, CancellationToken.None, inlineWalAppend: false);
                movedEnd = await movedTo.Root.AppendTxTerminalAsync(batch.Id, batch.Committed, null, CancellationToken.None, inlineWalAppend: false);
            }
            else
            {
                var answer = await Root.AppendTxTerminalAsync(batch.Id, batch.Values, 64);
                end = answer.Terminal;
                var values = batch.Values.Where(value => answer.ReplacedKeys?.Contains(value.Key) != true).ToDictionary(StringComparer.Ordinal);
                using var replaced = LatticeTerminalReplacedContext.With([.. batch.Values.Keys.Except(values.Keys)]);
                movedEnd = (await movedTo.Root.AppendTxTerminalAsync(batch.Id, values, 64)).Terminal;
            }

            if (!logs)
                return end;
            if (end is { } record)
                await Terminals.AppendAsync(record);
            if (movedEnd is { } moved)
                await movedTo!.Terminals.AppendAsync(moved);
            await Registry.ForgetAsync(batch.Id);
            return end;
        }

        internal async Task DeleteRangeAsync(string from, string to)
        {
            var stamp = HybridLogicalClock.Zero;
            for (var start = from; start is not null;)
            {
                var page = await Root.GetRangeClockBoundedAsync(start, to);
                stamp = page.MaxClock > stamp ? page.MaxClock : stamp;
                start = page.ResumeFromInclusive;
            }

            for (var start = from; start is not null;)
            {
                ShardRangeDeletePage page;
                using (LatticeHlcOverrideContext.With(HybridLogicalClock.Tick(stamp)))
                using (LatticeFreshStampContext.Begin())
                    page = await Root.DeleteRangeBoundedAsync(start, to);
                foreach (var key in page.NewerCrdtKeys ?? [])
                    await Root.DeleteAsync(key);
                start = page.ResumeFromInclusive;
            }
        }

        /// <summary>Trims each partition, or one alone, as far as every leaf allows.</summary>
        internal string Trim(int? only = null)
        {
            for (var p = only ?? 0; p <= (only ?? Wal.Length - 1); p++)
            {
                var allowed = Leaves.Keys.Min(leaf => Pins.TryGetValue(leaf, out var pins) ? pins[p] : -1L);
                if (allowed > (Wal[p].TrimWatermark ?? -1))
                    Wal[p].TrimThrough(Math.Min(allowed, Wal[p].NewestOffset));
            }

            return string.Join(',', Wal.Select(static wal => wal.TrimWatermark?.ToString() ?? "-"));
        }
    }
}
