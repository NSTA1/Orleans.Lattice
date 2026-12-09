using System.Collections.Concurrent;
using Microsoft.Coyote.Runtime;
using Microsoft.Coyote.Specifications;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing.Coyote;
using Orleans.Lattice.Tests.BPlusTree.Grains;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice.Tests.BPlusTree.Coyote;

/// <summary>
/// Drives the real <see cref="WalMaterialiserPinGrain"/> under the interleaved turn model its
/// <c>[AlwaysInterleave]</c> report and seed methods run in (issue #6554), against the fenced
/// retirement of <c>spec/wal/WalPinRetirement.tla</c>.
/// <para>
/// Every grain call and every continuation runs on a <see cref="ManualTaskScheduler"/> whose
/// queue the model drains one task at a time in an order Coyote chooses, so each await in the
/// grain is a point at which any other queued call may run, as it may on an activation whose
/// interleaving methods are suspended. Every storage write waits on a gate the model releases
/// - as a success or, at most once per run, as a failure - so seeds, reports, a retirement
/// token, a fenced removal and in-flight group-commit writes overlap in every order the
/// exploration reaches.
/// </para>
/// <para>
/// The model asserts the three properties the atomic <c>Seed</c> step of the specification
/// gives the refinement (<c>spec/wal/PinRetirementRefinement.md</c>):
/// <list type="bullet">
/// <item>(a) a pin seeded or merged after the retirement token was taken is never removed;</item>
/// <item>(b) a seed never returns before its pin is durable;</item>
/// <item>(c) no merge is lost across a failed write: once quiescent, the durable pins equal the
/// in-memory pins.</item>
/// </list>
/// </para>
/// </summary>
internal sealed class WalMaterialiserPinGrainInterleavingModel(bool bucketed, int actions) : ICoyoteModel
{
    private const string Tree = "tree-6554";
    private const string Retired = "leaf-retired";
    private const int Buckets = 8;

    /// <inheritdoc />
    public void Run(ICoyoteRuntime runtime)
    {
        var scheduler = new ManualTaskScheduler();
        var gates = new Queue<TaskCompletionSource>();
        var failNext = false;
        var legacy = new FakePersistentState<WalMaterialiserPinState>();
        Dictionary<string, HybridLogicalClock> legacyDurable = new(StringComparer.Ordinal);
        GatedSlotStore? store = null;

        if (bucketed)
        {
            store = new GatedSlotStore(() => Gate(gates), () =>
            {
                var fail = failNext;
                failNext = false;
                return fail;
            });
        }
        else
        {
            legacy.BeforeWrite = () => Gate(gates);
            legacy.OnWriteState = state => legacyDurable = new Dictionary<string, HybridLogicalClock>(state.Pins, StringComparer.Ordinal);
        }

        Dictionary<string, HybridLogicalClock> Durable() =>
            store is null ? legacyDurable : store.DurablePins();

        var grain = CreateGrain(legacy, bucketed ? Buckets : 1, store);
        var setup = Start(scheduler, async () =>
        {
            await LeafActivationHarness.ActivateAsync(grain, CancellationToken.None);
            await grain.SeedManyAsync(new[] { new MaterialiserPinReport(Retired, HybridLogicalClock.Zero, -1) });
        });
        Quiesce(runtime, scheduler, gates);
        Specification.Assert(setup.IsCompletedSuccessfully, "setup: the retired consumer's seed must land ({0}, {1})", setup.Status, setup.Exception);
        Specification.Assert(Durable().ContainsKey(Retired), "setup: the retired consumer's seed must be durable");

        var tokenCall = Start(scheduler, () => grain.GetRetirementTokenAsync());
        scheduler.Pump(runtime);
        var token = tokenCall.Result;

        long clock = 0;
        var retiredMergedAfterToken = false;
        var failureInjected = false;
        Task<bool>? removal = null;
        var calls = new List<Task>();
        var freshSeeds = 0;

        for (var step = 0; step < actions; step++)
        {
            switch (runtime.RandomInteger(7))
            {
                case 0:
                    retiredMergedAfterToken = true;
                    calls.Add(Report(scheduler, grain, Retired, ++clock));
                    break;
                case 1:
                    retiredMergedAfterToken = true;
                    calls.Add(Seed(scheduler, grain, Retired, ++clock, Durable));
                    break;
                case 2:
                    calls.Add(Report(scheduler, grain, "leaf-reported", ++clock));
                    break;
                case 3:
                    calls.Add(Seed(scheduler, grain, $"leaf-seeded-{freshSeeds++}", ++clock, Durable));
                    break;
                case 4:
                    removal ??= Start(scheduler, () => grain.RemoveIfUnmergedSinceAsync(Retired, token));
                    break;
                case 5:
                    if (gates.Count > 0)
                    {
                        if (!failureInjected && runtime.RandomBoolean())
                        {
                            failureInjected = true;
                            if (store is null)
                            {
                                legacy.ThrowOnWrite = new InvalidOperationException("injected pin write failure");
                            }
                            else
                            {
                                failNext = true;
                            }
                        }

                        gates.Dequeue().SetResult();
                    }

                    break;
                default:
                    scheduler.RunOne(runtime);
                    break;
            }
        }

        Quiesce(runtime, scheduler, gates);

        // One more report makes whatever a failed write left dirty durable.
        var final = Report(scheduler, grain, "leaf-reported", ++clock);
        Quiesce(runtime, scheduler, gates);
        Specification.Assert(final.IsCompletedSuccessfully, "the final report must complete once the store recovers");
        Specification.Assert(calls.TrueForAll(c => c.IsCompleted), "every interleaved call must complete once the store's writes are released");
        Specification.Assert(removal is null || removal.IsCompleted, "the fenced removal must complete once the store's writes are released");

        var pinsCall = Start(scheduler, () => grain.GetPinsAsync());
        Quiesce(runtime, scheduler, gates);
        var pins = pinsCall.Result;
        var durable = Durable();

        if (retiredMergedAfterToken)
        {
            Specification.Assert(
                pins.ContainsKey(Retired),
                "(a) the retired consumer was merged after the token was taken, yet the fenced removal erased its pin (removal returned {0})",
                removal is { IsCompletedSuccessfully: true } r ? r.Result : null);
            Specification.Assert(
                durable.ContainsKey(Retired),
                "(a) the retired consumer was merged after the token was taken, yet its durable pin was erased");
        }

        Specification.Assert(
            durable.Count == pins.Count && pins.All(p => durable.TryGetValue(p.Key, out var d) && d == p.Value),
            "(c) a merge was lost: the durable pins [{0}] differ from the in-memory pins [{1}] at quiescence",
            string.Join(",", durable.OrderBy(p => p.Key).Select(p => $"{p.Key}={p.Value.WallClockTicks}")),
            string.Join(",", pins.OrderBy(p => p.Key).Select(p => $"{p.Key}={p.Value.WallClockTicks}")));
    }

    private static Task Gate(Queue<TaskCompletionSource> gates)
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        gates.Enqueue(gate);
        return gate.Task;
    }

    private static Task Report(ManualTaskScheduler scheduler, WalMaterialiserPinGrain grain, string consumerId, long ticks) =>
        Start(scheduler, () => grain.ReportAsync(consumerId, new HybridLogicalClock { WallClockTicks = ticks }));

    /// <summary>
    /// Starts a seed and asserts, at the instant it completes successfully, that its consumer
    /// has a durable pin (b). The specification's <c>seeded</c> is an entry's presence: a seed
    /// merges by monotone max, so a seed into an entry already further on changes nothing a
    /// read can see and need not wait for that entry's newer value to land.
    /// </summary>
    private static Task Seed(
        ManualTaskScheduler scheduler,
        WalMaterialiserPinGrain grain,
        string consumerId,
        long ticks,
        Func<Dictionary<string, HybridLogicalClock>> durable)
    {
        var frontier = new HybridLogicalClock { WallClockTicks = ticks };
        var seed = Start(scheduler, () => grain.SeedManyAsync(new[] { new MaterialiserPinReport(consumerId, frontier, -1) }));
        seed.ContinueWith(
            completed =>
            {
                if (completed.IsCompletedSuccessfully)
                {
                    Specification.Assert(
                        durable().ContainsKey(consumerId),
                        "(b) the seed of {0} at {1} returned before its pin was durable",
                        consumerId,
                        ticks);
                }
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        return seed;
    }

    private static Task Start(ManualTaskScheduler scheduler, Func<Task> body) =>
        Task.Factory.StartNew(body, CancellationToken.None, TaskCreationOptions.None, scheduler).Unwrap();

    private static Task<T> Start<T>(ManualTaskScheduler scheduler, Func<Task<T>> body) =>
        Task.Factory.StartNew(body, CancellationToken.None, TaskCreationOptions.None, scheduler).Unwrap();

    /// <summary>Releases every gated write as a success and drains the queue until neither remains.</summary>
    private static void Quiesce(ICoyoteRuntime runtime, ManualTaskScheduler scheduler, Queue<TaskCompletionSource> gates)
    {
        while (true)
        {
            scheduler.Pump(runtime);
            if (gates.Count == 0)
            {
                return;
            }

            gates.Dequeue().SetResult();
        }
    }

    private static WalMaterialiserPinGrain CreateGrain(
        FakePersistentState<WalMaterialiserPinState> legacy,
        int buckets,
        IGrainStorage? pinStorage)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("wal-materialiser-pin", Tree));
        var options = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        options.Get(Arg.Any<string>()).Returns(new LatticeOptions
        {
            WalMaterialiserPinBuckets = buckets,
            WalMaterialiserPinFlushIntervalMs = 0,
            WalSaturationMaterialiserPinLatencyThreshold = null,
        });
        return new WalMaterialiserPinGrain(context, legacy, options, logger: null, pinStorage: pinStorage);
    }

    /// <summary>
    /// A <see cref="TaskScheduler"/> that runs nothing on its own: the model runs its queued
    /// tasks one at a time, choosing which through Coyote, so every await is an interleaving
    /// point the exploration controls.
    /// </summary>
    private sealed class ManualTaskScheduler : TaskScheduler
    {
        private readonly List<Task> _queue = new();

        public void RunOne(ICoyoteRuntime runtime)
        {
            if (_queue.Count == 0)
            {
                return;
            }

            var index = runtime.RandomInteger(_queue.Count);
            var task = _queue[index];
            _queue.RemoveAt(index);

            // Coyote installs a synchronization context on the test thread; an await captures
            // it ahead of the current scheduler, so clear it while a queued task runs to keep
            // every continuation on this queue.
            var context = SynchronizationContext.Current;
            SynchronizationContext.SetSynchronizationContext(null);
            try
            {
                TryExecuteTask(task);
            }
            finally
            {
                SynchronizationContext.SetSynchronizationContext(context);
            }
        }

        public void Pump(ICoyoteRuntime runtime)
        {
            while (_queue.Count > 0)
            {
                RunOne(runtime);
            }
        }

        protected override void QueueTask(Task task) => _queue.Add(task);

        protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;

        protected override IEnumerable<Task> GetScheduledTasks() => _queue.ToArray();
    }

    /// <summary>
    /// A bucket store whose every write snapshots its slot, then waits on a gate the model
    /// releases, then lands the snapshot or fails.
    /// </summary>
    private sealed class GatedSlotStore(Func<Task> gate, Func<bool> failThisWrite) : IGrainStorage
    {
        private readonly ConcurrentDictionary<string, WalMaterialiserPinState> _slots = new(StringComparer.Ordinal);

        public Dictionary<string, HybridLogicalClock> DurablePins()
        {
            var pins = new Dictionary<string, HybridLogicalClock>(StringComparer.Ordinal);
            foreach (var slot in _slots.Values)
            {
                foreach (var (id, frontier) in slot.Pins)
                {
                    pins[id] = frontier;
                }
            }

            return pins;
        }

        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            grainState.State = (T)(object)(_slots.TryGetValue(stateName, out var state) ? Clone(state) : new WalMaterialiserPinState());
            grainState.RecordExists = _slots.ContainsKey(stateName);
            return Task.CompletedTask;
        }

        public async Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            var copy = Clone((WalMaterialiserPinState)(object)grainState.State!);
            await gate();
            if (failThisWrite())
            {
                throw new InvalidOperationException("injected pin slot write failure");
            }

            _slots[stateName] = copy;
            grainState.RecordExists = true;
        }

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            _slots.TryRemove(stateName, out _);
            return Task.CompletedTask;
        }

        private static WalMaterialiserPinState Clone(WalMaterialiserPinState state) => new()
        {
            Pins = new Dictionary<string, HybridLogicalClock>(state.Pins, StringComparer.Ordinal),
            Offsets = new Dictionary<string, long>(state.Offsets, StringComparer.Ordinal),
            OverrideHolds = new HashSet<string>(state.OverrideHolds ?? new HashSet<string>(), StringComparer.Ordinal),
            PersistedBucketCount = state.PersistedBucketCount,
        };
    }
}
