using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.BPlusTree.PublicApiContract;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// A silo lost while its shard root drives a leaf division the write that made it
/// due no longer carries (issue #5847). Everything the drive keeps in memory - the
/// shard root's registry and its hold on serial turns, the leaf's outstanding
/// request and its watchdog - dies with the silo; only the grain state and the WAL,
/// which here outlive it, survive. A fresh cluster must read back every
/// acknowledged write, and a division that had started must complete and link with
/// no further write.
/// </summary>
/// <remarks>
/// The division is held at one of three points before the silo is killed: the
/// shard root's request that the donor divide, before it reaches the donor (nothing
/// persisted); after the rows have moved to the sibling but before the donor's span
/// narrows (an interrupted division); and once the division is complete, while its
/// parent is seeding the new sibling (an unlinked division). The triggering write is
/// acknowledged in every case before the silo dies.
/// </remarks>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class LeafDivisionSiloLossIntegrationTests
{
    private const int MaxLeafKeys = 4;

    private const string CompanionKey = "a-companion";

    private static readonly TimeSpan HoldReachedTimeout = TimeSpan.FromSeconds(20);

    private static readonly TimeSpan AcknowledgedBudget = TimeSpan.FromSeconds(5);

    private static readonly TimeSpan ConvergenceTimeout = TimeSpan.FromSeconds(60);

    /// <summary>
    /// How soon a division that had started must link on the new cluster with no
    /// write. The donor's activation requests it of the shard root at once (about a
    /// second here); without that request an interrupted division waits about a
    /// minute for the next path that completes it.
    /// </summary>
    private static readonly TimeSpan LinkWithoutWriteBound = TimeSpan.FromSeconds(20);

    private static readonly InMemoryWalStorageProvider SharedWal = new();

    /// <summary>Where the division is held when the silo is lost.</summary>
    public enum LossPoint
    {
        /// <summary>The shard root's request that the donor divide, not yet delivered.</summary>
        BeforeDivision,

        /// <summary>The sibling born, and no row copied yet.</summary>
        BeforeCopy,

        /// <summary>Rows moved to the sibling, the donor's span not yet narrowed.</summary>
        RowsMoved,

        /// <summary>The division complete, its parent seeding the new sibling.</summary>
        BeforeLink,

        /// <summary>The donor narrowed in memory, and nothing it writes after that persisted.</summary>
        BeforeNarrowPersisted,
    }

    [OneTimeSetUp]
    public void OneTimeSetUp() => ProcessScopeMemoryGrainStorage.Reset();

    [OneTimeTearDown]
    public void OneTimeTearDown() => ProcessScopeMemoryGrainStorage.Reset();

    [TearDown]
    public void TearDown()
    {
        DivisionHold.Disarm();
        CompanionHold.Disarm();
    }

    private static string Key(int i) => $"k{i:D3}";

    private static byte[] Value(int i) => Encoding.UTF8.GetBytes($"v{i}");

    /// <param name="point">Where the division is held when the silo is lost.</param>
    /// <param name="laterDivision">
    /// <see langword="false"/> for the shard's first division, which links by promoting
    /// its leaf root (a promotion the shard root persists and resumes on activation);
    /// <see langword="true"/> for a later one, which links into an existing internal
    /// parent and has only the donor's durable obligation to resume it.
    /// </param>
    [TestCase(LossPoint.BeforeDivision, false)]
    [TestCase(LossPoint.RowsMoved, false)]
    [TestCase(LossPoint.BeforeLink, false)]
    [TestCase(LossPoint.BeforeDivision, true)]
    [TestCase(LossPoint.RowsMoved, true)]
    [TestCase(LossPoint.BeforeLink, true)]
    public async Task A_silo_lost_while_its_shard_root_drives_a_division_loses_no_acknowledged_write(LossPoint point, bool laterDivision)
    {
        var treeName = $"division-loss-{point}-{(laterDivision ? "later" : "first")}-{Guid.NewGuid():N}".ToLowerInvariant();
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var (acknowledged, leavesBefore) = await AcknowledgeWithDivisionHeldThenKillAsync(treeName, point, laterDivision);
        var killedAt = clock.Elapsed;

        var second = await DeployAsync();
        try
        {
            var lattice = second.Client.GetGrain<ILattice>(treeName);
            var shard = second.Client.GetGrain<IShardRootGrain>($"{treeName}/0");

            // Reads only: they activate the donor and its new sibling, and the
            // shard root, on a cluster that holds nothing of the lost drive.
            for (var i = 0; i < acknowledged; i++)
            {
                Assert.That(await lattice.GetAsync(Key(i)), Is.EqualTo(Value(i)),
                    $"{Key(i)} was acknowledged before the silo was lost ({point})");
            }

            if (point == LossPoint.BeforeDivision)
            {
                // Nothing of the division was persisted: the donor is merely over
                // capacity, a soft bound, and its next write divides it.
                await lattice.SetAsync(Key(acknowledged), Value(acknowledged));
                acknowledged++;
            }

            var linkWaitFrom = clock.Elapsed;
            // A division that had started completes and links with no further
            // write, and promptly: the donor's activation requests it of the shard
            // root.
            await TestPoll.UntilAsync(
                async () => (await ChainAsync(second, shard)).Count > leavesBefore
                    && (await LeafChainTiling.FindBreaksAsync(second.Client, shard)).Count == 0
                    && (await OrphansAsync(shard)).Count == 0,
                $"the {(laterDivision ? "later" : "first")} division interrupted at {point} to link on the new cluster with no write",
                timeout: point == LossPoint.BeforeDivision ? ConvergenceTimeout : LinkWithoutWriteBound);

            TestContext.Out.WriteLine(
                $"{point}, {(laterDivision ? "later" : "first")} division: silo killed at {killedAt.TotalSeconds:0.0} s, "
                + $"new cluster read back by {linkWaitFrom.TotalSeconds:0.0} s, linked by {clock.Elapsed.TotalSeconds:0.0} s");
            var orphans = await OrphansAsync(shard);
            var breaks = await LeafChainTiling.FindBreaksAsync(second.Client, shard);
            var lost = new List<string>();
            for (var i = 0; i < acknowledged; i++)
            {
                if (!(await lattice.GetAsync(Key(i)) ?? []).SequenceEqual(Value(i)))
                {
                    lost.Add(Key(i));
                }
            }

            Assert.Multiple(() =>
            {
                Assert.That(orphans, Is.Empty, "no leaf may be spliced into the chain but unreachable by descent");
                Assert.That(breaks, Is.Empty, "the leaf chain must tile the keyspace and agree with routing");
                Assert.That(lost, Is.Empty, "every acknowledged write must read back");
            });
        }
        finally
        {
            await second.StopAllSilosAsync();
            await second.DisposeAsync();
        }
    }

    /// <summary>
    /// A donor narrows in memory before the narrowed range is persisted, and from then on it
    /// forwards a write of a moved key to the sibling. A donor lost before that persist
    /// restarts on the whole range, resumes the division and sends its rows again. It must
    /// not bring back a value older than the forwarded write (issue #6951): it replays the
    /// sibling's record from the shared log.
    /// </summary>
    [Test]
    public async Task A_write_forwarded_before_the_narrowed_range_is_persisted_survives_the_donors_loss()
    {
        var treeName = $"division-loss-forwarded-{Guid.NewGuid():N}";
        var newer = Encoding.UTF8.GetBytes("newer");
        var index = 0;
        var (acknowledged, leavesBefore) = await AcknowledgeWithDivisionHeldThenKillAsync(
            treeName, LossPoint.BeforeNarrowPersisted, laterDivision: true,
            async (lattice, written) =>
            {
                index = written - 1;
                await lattice.SetAsync(Key(index), newer).WaitAsync(AcknowledgedBudget);
            });

        var second = await DeployAsync();
        try
        {
            var lattice = second.Client.GetGrain<ILattice>(treeName);
            var shard = second.Client.GetGrain<IShardRootGrain>($"{treeName}/0");
            Assert.That(await lattice.GetAsync(Key(index)), Is.EqualTo(newer), "read as soon as the donor is back");
            await TestPoll.UntilAsync(
                async () => (await ChainAsync(second, shard)).Count > leavesBefore
                    && (await LeafChainTiling.FindBreaksAsync(second.Client, shard)).Count == 0,
                "the interrupted division to link",
                timeout: ConvergenceTimeout);
            for (var i = 0; i < acknowledged; i++)
            {
                Assert.That(await lattice.GetAsync(Key(i)), Is.EqualTo(i == index ? newer : Value(i)), $"{Key(i)}, once the division is linked");
            }
        }
        finally
        {
            await second.StopAllSilosAsync();
            await second.DisposeAsync();
        }
    }

    /// <summary>
    /// The sibling is told at its birth which batches have ended, before any row comes. A donor lost right then reads the
    /// batch from the log again and must keep what it brought: a counter that only this batch has written (issue #7047).
    /// </summary>
    [Test]
    public async Task A_counter_that_a_batch_has_created_survives_the_donors_loss_before_the_copy()
    {
        var treeName = $"division-loss-counter-{Guid.NewGuid():N}";
        const string counter = "kz";
        var (_, leavesBefore) = await AcknowledgeWithDivisionHeldThenKillAsync(
            treeName, LossPoint.BeforeCopy, laterDivision: true,
            beforeFilling: async grains =>
            {
                var change = await grains.GetGrain<ILattice>(treeName).GCounter(counter).StageIncrementAsync("batch", 3);
                await grains.BeginAtomicWrite($"add-{Guid.NewGuid():N}").ForTree(treeName).Set(change).CommitAsync();
            });

        var second = await DeployAsync();
        try
        {
            var lattice = second.Client.GetGrain<ILattice>(treeName);
            var shard = second.Client.GetGrain<IShardRootGrain>($"{treeName}/0");
            Assert.That(await lattice.GCounter(counter).ValueAsync(), Is.EqualTo(3), "read as soon as the donor is back");
            await TestPoll.UntilAsync(
                async () => (await ChainAsync(second, shard)).Count > leavesBefore
                    && (await LeafChainTiling.FindBreaksAsync(second.Client, shard)).Count == 0,
                "the interrupted division to link",
                timeout: ConvergenceTimeout);
            Assert.That(await lattice.GCounter(counter).ValueAsync(), Is.EqualTo(3), "once the division is linked");
        }
        finally
        {
            await second.StopAllSilosAsync();
            await second.DisposeAsync();
        }
    }

    /// <summary>
    /// Fills a one-shard tree's rightmost leaf to capacity - after one division has
    /// linked, for a later division - holds a companion write in flight so the shard
    /// root takes the next division off its write, holds that division at
    /// <paramref name="point"/>, waits for the triggering write's acknowledgement,
    /// and kills the silo. Returns how many keys were acknowledged and how many
    /// leaves the chain held before the held division.
    /// </summary>
    private static async Task<(int Acknowledged, int LeavesBefore)> AcknowledgeWithDivisionHeldThenKillAsync(
        string treeName, LossPoint point, bool laterDivision, Func<ILattice, int, Task>? beforeLoss = null, Func<IGrainFactory, Task>? beforeFilling = null)
    {
        var first = await DeployAsync();
        try
        {
            await first.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(
                treeName, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = MaxLeafKeys });
            var lattice = first.Client.GetGrain<ILattice>(treeName);
            var shard = first.Client.GetGrain<IShardRootGrain>($"{treeName}/0");
            var written = 0;
            for (; written < MaxLeafKeys; written++)
            {
                await lattice.SetAsync(Key(written), Value(written));
            }

            if (laterDivision)
            {
                // A lone writer divides inline; then fill the new rightmost leaf.
                await lattice.SetAsync(Key(written), Value(written));
                written++;
                await TestPoll.UntilAsync(
                    async () => (await ChainAsync(first, shard)).Count >= 2
                        && (await LeafChainTiling.FindBreaksAsync(first.Client, shard)).Count == 0,
                    "the first division to link",
                    timeout: ConvergenceTimeout);
                if (beforeFilling is not null)
                {
                    await beforeFilling(first.GrainFactory);
                }

                while ((await first.Client.GetGrain<IBPlusLeafGrain>((await ChainAsync(first, shard))[^1]).GetKeysAsync()).Count < MaxLeafKeys)
                {
                    await lattice.SetAsync(Key(written), Value(written));
                    written++;
                }
            }

            var chain = await ChainAsync(first, shard);
            var donor = chain[^1];

            CompanionHold.Arm();
            _ = lattice.SetAsync(CompanionKey, Encoding.UTF8.GetBytes("companion"));
            Assert.That(await Task.WhenAny(CompanionHold.Entered, Task.Delay(HoldReachedTimeout)) == CompanionHold.Entered, Is.True,
                "precondition: the companion write never reached the shard root's leaf call, so the triggering write would divide inline");

            DivisionHold.Arm(point, donor);
            var trigger = lattice.SetAsync(Key(written), Value(written));
            Assert.That(await Task.WhenAny(DivisionHold.Entered, Task.Delay(HoldReachedTimeout)) == DivisionHold.Entered, Is.True,
                $"precondition: the division never reached the held call at {point}; the fixture exercised nothing");
            Assert.That(await Task.WhenAny(trigger, Task.Delay(AcknowledgedBudget)) == trigger, Is.True,
                "precondition: the triggering write must be acknowledged while the shard root's drive of its division is held");
            await trigger;
            if (beforeLoss is not null)
            {
                await beforeLoss(lattice, written);
            }

            // Lost with the drive still held: nothing in memory survives. The held calls
            // fault rather than proceed, and so does any retry of them, so the durable
            // state stays exactly at the loss point while the silo stops.
            DivisionHold.Fail();
            CompanionHold.Fail();
            await first.KillSiloAsync(first.Primary ?? throw new InvalidOperationException("The cluster has no primary silo."));
            return (written + 1, chain.Count);
        }
        finally
        {
            DivisionHold.Disarm();
            CompanionHold.Disarm();
            await first.DisposeAsync();
        }
    }

    private static async Task<List<GrainId>> ChainAsync(TestCluster cluster, IShardRootGrain shard)
    {
        var chain = new List<GrainId>();
        for (var cursor = await shard.GetLeftmostLeafIdAsync(); cursor is { } id;)
        {
            chain.Add(id);
            cursor = await cluster.Client.GetGrain<IBPlusLeafGrain>(id).GetNextSiblingAsync();
        }

        return chain;
    }

    private static async Task<List<string>> OrphansAsync(IShardRootGrain shard)
    {
        var orphans = new List<string>();
        string? resume = null;
        do
        {
            var page = await shard.SurveyOrphanedLeavesAsync(resume);
            orphans.AddRange(page.Findings.Select(f => f.ToString() ?? string.Empty));
            resume = page.ResumeFromInclusive;
        }
        while (resume is not null);

        return orphans;
    }

    private static async Task<TestCluster> DeployAsync()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        var cluster = builder.Build();
        await cluster.DeployAsync();
        await cluster.WaitForAppendFenceGateAsync();
        return cluster;
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) =>
                silo.Services.AddKeyedSingleton<Orleans.Storage.IGrainStorage>(
                    name,
                    (_, _) => new NarrowPersistHoldingStorage(new ProcessScopeMemoryGrainStorage())));
            siloBuilder.AddWalStorage(_ => SharedWal);
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.Services.AddSingleton<IOutgoingGrainCallFilter, DivisionHoldFilter>();
            siloBuilder.Services.AddSingleton<IOutgoingGrainCallFilter, CompanionHoldFilter>();
        }
    }

    /// <summary>
    /// The one division call a case holds. Static because the TestingHost silo runs
    /// in-process; disarmed after every test so it cannot leak into the next cluster.
    /// </summary>
    private static class DivisionHold
    {
        private static int _armed;
        private static int _failing;
        private static LossPoint _point;
        private static GrainId _donor;
        private static TaskCompletionSource _entered = NewSignal();
        private static TaskCompletionSource _release = NewSignal();

        internal static Task Entered => _entered.Task;

        private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static void Arm(LossPoint point, GrainId donor)
        {
            _point = point;
            _donor = donor;
            _entered = NewSignal();
            _release = NewSignal();
            Volatile.Write(ref _armed, 1);
        }

        internal static void Disarm()
        {
            Volatile.Write(ref _armed, 0);
            Volatile.Write(ref _failing, 0);
            _release.TrySetResult();
        }

        /// <summary>Faults the held call, and every later call it would match, until disarmed.</summary>
        internal static void Fail()
        {
            Volatile.Write(ref _failing, 1);
            _release.TrySetException(new InvalidOperationException("The silo is being lost."));
        }

        internal static bool Failing(IOutgoingGrainCallContext context)
            => Volatile.Read(ref _failing) == 1 && Matches(context);

        internal static bool TryClaim(IOutgoingGrainCallContext context)
            => Volatile.Read(ref _armed) == 1 && Matches(context) && Interlocked.CompareExchange(ref _armed, 0, 1) == 1;

        private static bool Matches(IOutgoingGrainCallContext context)
        {
            if (context.InterfaceMethod is not { } method
                || method.DeclaringType != typeof(IBPlusLeafGrain))
            {
                return false;
            }

            return _point switch
            {
                LossPoint.BeforeDivision => method.Name == nameof(IBPlusLeafGrain.CompleteRequestedDivisionAsync)
                    && context.TargetId == _donor,
                LossPoint.BeforeCopy => method.Name == nameof(IBPlusLeafGrain.MergeEntriesAsync)
                    && context.SourceId == _donor,
                LossPoint.RowsMoved => method.Name == nameof(IBPlusLeafGrain.SetCheckpointOffsetHintsAsync)
                    && context.SourceId == _donor,
                LossPoint.BeforeLink => method.Name == nameof(IBPlusLeafGrain.SetParentAndGetChildDigestSnapshotAsync)
                    && context.TargetId != _donor,
                _ => false,
            };
        }

        internal static Task HoldAsync()
        {
            _entered.TrySetResult();
            return _release.Task;
        }

        /// <summary>
        /// Holds every write of the donor's row from the first that carries the narrowed
        /// range, until the silo is lost.
        /// </summary>
        internal static Task HoldNarrowedAsync(GrainId grainId, object? state)
        {
            if (_point != LossPoint.BeforeNarrowPersisted
                || grainId != _donor
                || (Volatile.Read(ref _armed) == 0 && Volatile.Read(ref _failing) == 0)
                || state is not LeafNodeState { SplitInFlight: false, UnlinkedSplitSiblingId: not null })
            {
                return Task.CompletedTask;
            }

            return HoldAsync();
        }
    }

    /// <summary>Passes each write through <see cref="DivisionHold.HoldNarrowedAsync"/>.</summary>
    private sealed class NarrowPersistHoldingStorage(ProcessScopeMemoryGrainStorage inner) : Orleans.Storage.IGrainStorage
    {
        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            inner.ReadStateAsync(stateName, grainId, grainState);

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            inner.ClearStateAsync(stateName, grainId, grainState);

        public async Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            await DivisionHold.HoldNarrowedAsync(grainId, grainState.State);
            await inner.WriteStateAsync(stateName, grainId, grainState);
        }
    }

    /// <summary>
    /// Holds the companion write at the shard root's call to its leaf, where the
    /// shard root already counts it as a write in flight.
    /// </summary>
    private static class CompanionHold
    {
        private static int _armed;
        private static TaskCompletionSource _entered = NewSignal();
        private static TaskCompletionSource _release = NewSignal();

        internal static Task Entered => _entered.Task;

        private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static void Arm()
        {
            _entered = NewSignal();
            _release = NewSignal();
            Volatile.Write(ref _armed, 1);
        }

        internal static void Disarm()
        {
            Volatile.Write(ref _armed, 0);
            _release.TrySetResult();
        }

        internal static void Fail() => _release.TrySetException(new InvalidOperationException("The silo is being lost."));

        internal static bool TryClaim(IOutgoingGrainCallContext context)
            => Volatile.Read(ref _armed) == 1
                && context.InterfaceMethod is { } method
                && method.DeclaringType == typeof(IBPlusLeafGrain)
                && method.Name.StartsWith("Set", StringComparison.Ordinal)
                && context.Request.GetArgumentCount() > 0
                && context.Request.GetArgument(0) is string key
                && key == CompanionKey
                && Interlocked.CompareExchange(ref _armed, 0, 1) == 1;

        internal static Task HoldAsync()
        {
            _entered.TrySetResult();
            return _release.Task;
        }
    }

    private sealed class DivisionHoldFilter : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            ArgumentNullException.ThrowIfNull(context);
            if (DivisionHold.Failing(context))
            {
                throw new InvalidOperationException("The silo is being lost.");
            }

            if (DivisionHold.TryClaim(context))
            {
                await DivisionHold.HoldAsync();
            }

            await context.Invoke();
        }
    }

    private sealed class CompanionHoldFilter : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            ArgumentNullException.ThrowIfNull(context);
            if (CompanionHold.TryClaim(context))
            {
                await CompanionHold.HoldAsync();
            }

            await context.Invoke();
        }
    }
}
