using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Key-addressed operations on keys a leaf division moves, issued while that
/// division is held part-way through (issue #5847).
/// <para>
/// Asynchronous completion takes a division off the point write that made it due
/// only under concurrent load, when the shard root has another write in flight;
/// every asynchronous case a point write triggers therefore holds a companion write
/// in flight on the shard root while the triggering write runs, and
/// <see cref="A_lone_writer_divides_inline_with_asynchronous_completion_on"/> pins
/// that without one the write still carries its division. A batch write's division
/// is taken even from a lone writer once
/// <see cref="LatticeOptions.AsyncBatchLeafSplitCompletion"/> is on, as it is here (issue
/// #6942), so the batch-triggered cases run with no companion.
/// </para>
/// <para>
/// A division hands the upper half of the donor's rows to a new sibling and
/// drops them from the donor batch by batch, then narrows the donor's span, and
/// only then does the separator that routes those keys to the sibling reach a
/// parent. Until it does, routing still sends every moved key to the donor,
/// which no longer holds it. Inline, the shard root's write turn carrying the
/// division and its link held every serial operation off for that whole time.
/// Asynchronous completion takes the division off the triggering write, so the
/// shard root must hold serial operations off the pending division instead
/// (<c>ShardRootGrain.LeafDivision.cs</c>), except the by-key reads, which the leaf
/// answers correctly while it divides (issue #6958). Otherwise an acknowledged key
/// reads as absent in that window - these fixtures pin that none does.
/// </para>
/// <para>
/// <b>The windows.</b> Each case holds the division at one outgoing call:
/// <see cref="SplitReadWindow.Transfer"/> after every row has moved
/// and been dropped from the donor but before its span narrows (the sibling's
/// checkpoint hints); <see cref="SplitReadWindow.Link"/> while the separator is
/// being installed (the parent seeding the new sibling as its child); and,
/// asynchronous only, <see cref="SplitReadWindow.DivisionCall"/> with the shard
/// root's request that the donor divide held before it reaches the donor. Each
/// runs for the shard's first division, which links by promoting a leaf root,
/// and for a later one, which links into an existing internal parent.
/// </para>
/// <para>
/// <b>What is asserted.</b> Values, not timing. An operation that waits for the
/// window to close is correct; one that reports an acknowledged key absent,
/// omits it from a batch, or decides a conditional write against an absent row
/// is the defect. How many operations were served while the division was still
/// held is written to the test output and quoted in every failure, so a run in
/// which every operation merely waited is distinguishable from one that
/// exercised the window.
/// </para>
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed partial class LeafSplitPointReadWindowIntegrationTests
{
    private const int MaxLeafKeys = 4;

    /// <summary>How long an operation may take before it is treated as waiting for the window to close.</summary>
    private static readonly TimeSpan InWindowBudget = TimeSpan.FromSeconds(3);

    private static readonly TimeSpan HoldReachedTimeout = TimeSpan.FromSeconds(20);

    private TestCluster _cluster = null!;

    /// <summary>Where a case holds the division.</summary>
    public enum SplitReadWindow
    {
        /// <summary>Rows moved and dropped from the donor; its span not yet narrowed.</summary>
        Transfer,

        /// <summary>The division complete; its parent seeding the new sibling.</summary>
        Link,

        /// <summary>The shard root's request that the donor divide, held before it reaches the donor (asynchronous only).</summary>
        DivisionCall,
    }

    /// <summary>Which of the shard's divisions is held.</summary>
    public enum Division
    {
        /// <summary>The shard's first division, linked by promoting its leaf root.</summary>
        First,

        /// <summary>A later division, linked into an existing internal parent.</summary>
        Later,
    }

    /// <summary>A division held at its window, and the tree it divides.</summary>
    private sealed record HeldDivision(
        ILattice Lattice,
        IShardRootGrain Shard,
        int TriggerIndex,
        Task Trigger,
        Task? Companion,
        int LeavesBefore,
        bool AsyncCompletion,
        GrainId Donor)
    {
        /// <summary>Keys whose writes were acknowledged before the operations under test.</summary>
        public int AcknowledgedCount => AsyncCompletion ? TriggerIndex + 1 : TriggerIndex;
    }

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
        await _cluster.WaitForAppendFenceGateAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        ReadWindowHold.Disarm();
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void ReleaseHold()
    {
        ReadWindowHold.Disarm();
        CompanionWriteHold.Disarm();
        ForwardReadHold.Disarm();
        TopologyHold.Disarm();
        OldLeaves.Disarm();
        ConditionalWriteArrival.Disarm();
        AppendHold.Disarm();
        ForwardedReply.Disarm();
    }

    private static readonly string[] Purposes = [
        "read", "conditional", "raw", "range", "range-middle", "crdt-overfill", "crdt-Counter", "crdt-Set", "crdt-CounterBatch", "crdt-late-Counter", "crdt-late-Set", "crdt-late-CounterBatch", "crdt-lost-Counter", "crdt-lost-Set", "crdt-lost-CounterBatch",
        "direct", "deleted", "cas-get-or-set", "cas-create-only", "cas-expected-version", "resize", "resize-old-leaf", "resize-old-leaf-stuck", "split-old-leaf"];

    private static string TreeName(string purpose, SplitReadWindow window, Division division, bool asyncCompletion, bool batchTrigger = false)
        => $"split-window-{purpose}-{window}-{division}-{(asyncCompletion ? "async" : "inline")}{(batchTrigger ? "-batch" : "")}".ToLowerInvariant();

    /// <summary>
    /// The key of the companion write an asynchronous case holds in flight. It
    /// sorts below every <see cref="Key"/>, so it never lands in a moved half.
    /// </summary>
    private const string CompanionKey = "a-companion";

    private static string Key(int i) => $"k{i:D3}";

    private static byte[] Value(int i) => Encoding.UTF8.GetBytes($"v{i}");

    [TestCase(SplitReadWindow.Transfer, Division.First, false)]
    [TestCase(SplitReadWindow.Transfer, Division.First, true)]
    [TestCase(SplitReadWindow.Transfer, Division.Later, false)]
    [TestCase(SplitReadWindow.Transfer, Division.Later, true)]
    [TestCase(SplitReadWindow.Link, Division.First, false)]
    [TestCase(SplitReadWindow.Link, Division.First, true)]
    [TestCase(SplitReadWindow.Link, Division.Later, false)]
    [TestCase(SplitReadWindow.Link, Division.Later, true)]
    [TestCase(SplitReadWindow.DivisionCall, Division.First, true)]
    [TestCase(SplitReadWindow.DivisionCall, Division.Later, true)]
    [TestCase(SplitReadWindow.Transfer, Division.First, false, true)]
    [TestCase(SplitReadWindow.Transfer, Division.Later, false, true)]
    [TestCase(SplitReadWindow.Link, Division.First, false, true)]
    [TestCase(SplitReadWindow.Link, Division.Later, false, true)]
    [TestCase(SplitReadWindow.Transfer, Division.First, true, true)]
    [TestCase(SplitReadWindow.Transfer, Division.Later, true, true)]
    [TestCase(SplitReadWindow.Link, Division.First, true, true)]
    [TestCase(SplitReadWindow.Link, Division.Later, true, true)]
    [TestCase(SplitReadWindow.DivisionCall, Division.First, true, true)]
    [TestCase(SplitReadWindow.DivisionCall, Division.Later, true, true)]
    public async Task Point_reads_while_a_division_is_held_return_every_acknowledged_value(
        SplitReadWindow window, Division division, bool asyncCompletion, bool batchTrigger = false)
    {
        var held = await HoldDivisionAsync("read", window, division, asyncCompletion, batchTrigger);
        var lattice = held.Lattice;

        var acknowledged = Enumerable.Range(0, held.AcknowledgedCount).ToList();
        var points = acknowledged.Select(i => (Index: i, Read: lattice.GetAsync(Key(i)))).ToList();
        var exists = acknowledged.Select(i => (Index: i, Read: lattice.ExistsAsync(Key(i)))).ToList();
        var batch = lattice.GetManyAsync(acknowledged.Select(Key).ToList());

        var all = points.Select(p => (Task)p.Read).Concat(exists.Select(e => (Task)e.Read)).Append(batch).ToArray();
        var observed = await ReleaseAfterObservingAsync(held, all, window, division);

        var batchResult = await batch;
        Assert.Multiple(() =>
        {
            foreach (var (index, read) in points)
            {
                Assert.That(read.Result, Is.EqualTo(Value(index)),
                    $"GetAsync({Key(index)}) must return its acknowledged value; {observed}");
            }

            foreach (var (index, read) in exists)
            {
                Assert.That(read.Result, Is.True, $"ExistsAsync({Key(index)}) must report an acknowledged key; {observed}");
            }

            foreach (var index in acknowledged)
            {
                Assert.That(batchResult.TryGetValue(Key(index), out var value) ? value : null, Is.EqualTo(Value(index)),
                    $"GetManyAsync must return {Key(index)}; {observed}");
            }
        });

        await AssertLinksAndReadsAsync(held, observed);
    }

    /// <summary>
    /// The conditional writes decide against the row a key holds: a moved key's
    /// row is on the sibling, and an answer taken from the donor's absent row would
    /// overwrite a live value (<c>GetOrSet</c>) or refuse a correct version check.
    /// Operates on the two highest keys, which every division here moves.
    /// </summary>
    [TestCase(SplitReadWindow.Transfer, Division.First, false)]
    [TestCase(SplitReadWindow.Transfer, Division.First, true)]
    [TestCase(SplitReadWindow.Transfer, Division.Later, true)]
    [TestCase(SplitReadWindow.Link, Division.Later, false)]
    [TestCase(SplitReadWindow.Link, Division.Later, true)]
    [TestCase(SplitReadWindow.DivisionCall, Division.First, true)]
    [TestCase(SplitReadWindow.DivisionCall, Division.Later, true)]
    [TestCase(SplitReadWindow.Transfer, Division.Later, true, true)]
    [TestCase(SplitReadWindow.Link, Division.Later, true, true)]
    [TestCase(SplitReadWindow.DivisionCall, Division.First, true, true)]
    public async Task Conditional_writes_while_a_division_is_held_decide_against_the_moved_value(
        SplitReadWindow window, Division division, bool asyncCompletion, bool batchTrigger = false)
    {
        var held = await HoldDivisionAsync("conditional", window, division, asyncCompletion, batchTrigger);
        var lattice = held.Lattice;

        // The two highest acknowledged keys: always in the moved upper half.
        var getOrSetIndex = held.AcknowledgedCount - 1;
        var casIndex = held.AcknowledgedCount - 2;
        var versioned = lattice.GetWithVersionAsync(Key(casIndex));
        var getOrSet = lattice.GetOrSetAsync(Key(getOrSetIndex), Encoding.UTF8.GetBytes("must-not-overwrite"));
        var createOnly = lattice.SetIfVersionAsync(Key(casIndex), Encoding.UTF8.GetBytes("must-not-create"), HybridLogicalClock.Zero);

        var all = new Task[] { versioned, getOrSet, createOnly };
        var observed = await ReleaseAfterObservingAsync(held, all, window, division);

        var version = (await versioned).Version;
        Assert.Multiple(() =>
        {
            Assert.That(versioned.Result.Value, Is.EqualTo(Value(casIndex)),
                $"GetWithVersionAsync({Key(casIndex)}) must return its acknowledged value; {observed}");
            Assert.That(version, Is.Not.EqualTo(HybridLogicalClock.Zero),
                $"GetWithVersionAsync({Key(casIndex)}) must report the row's version; {observed}");
            Assert.That(getOrSet.Result, Is.EqualTo(Value(getOrSetIndex)),
                $"GetOrSetAsync({Key(getOrSetIndex)}) must return the existing value, not write; {observed}");
            Assert.That(createOnly.Result, Is.False,
                $"SetIfVersionAsync({Key(casIndex)}, Zero) must refuse: the key exists; {observed}");
        });

        // A version check against the observed version still succeeds.
        Assert.That(await lattice.SetIfVersionAsync(Key(casIndex), Encoding.UTF8.GetBytes("cas"), version), Is.True,
            $"SetIfVersionAsync({Key(casIndex)}) with its observed version must succeed; {observed}");
        Assert.That(await lattice.GetAsync(Key(getOrSetIndex)), Is.EqualTo(Value(getOrSetIndex)),
            $"GetOrSetAsync must not have overwritten {Key(getOrSetIndex)}; {observed}");
        Assert.That(await lattice.GetAsync(Key(casIndex)), Is.EqualTo(Encoding.UTF8.GetBytes("cas")));
    }

    /// <summary>
    /// Creates a single-shard tree, fills the leaf that will divide to capacity,
    /// arms the hold for <paramref name="window"/>, and issues the write that tips
    /// it over. Returns once the division has reached the held call.
    /// </summary>
    private async Task<HeldDivision> HoldDivisionAsync(
        string purpose, SplitReadWindow window, Division division, bool asyncCompletion, bool batchTrigger = false,
        Func<ILattice, IShardRootGrain, int, Task>? beforeTrigger = null)
    {
        var treeName = TreeName(purpose, window, division, asyncCompletion, batchTrigger);
        var registry = _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        // One log partition: right after another division a leaf reads the log first in a partition it knows no
        // position of (issue #7042), and the triggering write would then not be the one that divides it.
        await registry.RegisterAsync(treeName, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = MaxLeafKeys, WalPartitions = 1 });
        var lattice = _cluster.Client.GetGrain<ILattice>(treeName);
        var shard = _cluster.Client.GetGrain<IShardRootGrain>($"{treeName}/0");

        // Fill the only leaf to capacity. For a later division, first let one
        // division link, then fill the rightmost leaf to capacity: its split is
        // linked into the internal root rather than by promoting a leaf root.
        var written = 0;
        for (; written < MaxLeafKeys; written++)
        {
            await lattice.SetAsync(Key(written), Value(written));
        }

        if (division == Division.Later)
        {
            await lattice.SetAsync(Key(written), Value(written));
            written++;
            await AwaitLinkedAsync(shard, minimumLeaves: 2, "the first division to link");
            while ((await RightmostLeafAsync(shard)).Rows < MaxLeafKeys)
            {
                await lattice.SetAsync(Key(written), Value(written));
                written++;
            }
        }

        var donor = (await RightmostLeafAsync(shard)).Id;
        var leavesBefore = (await ChainAsync(shard)).Count;

        var triggerIndex = written;
        ReadWindowHold.Arm(window, donor);
        if (beforeTrigger is not null)
        {
            await beforeTrigger(lattice, shard, triggerIndex);
        }

        // Asynchronous completion defers a point write's division only while the shard
        // root has another write in flight, so hold one there for the triggering write.
        // A lone batch write's is deferred, so it runs with no companion.
        Task? companion = null;
        if (asyncCompletion && !batchTrigger)
        {
            CompanionWriteHold.Arm();
            companion = lattice.SetAsync(CompanionKey, Encoding.UTF8.GetBytes("companion"));
            var companionHeld = await Task.WhenAny(CompanionWriteHold.Entered, Task.Delay(HoldReachedTimeout)) == CompanionWriteHold.Entered;
            Assert.That(companionHeld, Is.True,
                "precondition: the companion write never reached the shard root's leaf call, so the triggering write would run alone");
        }

        // The write that tips the donor over capacity. Inline it carries the
        // division, so it cannot finish while the division is held;
        // asynchronously it is acknowledged first and the donor divides on a
        // turn of its own.
        var trigger = batchTrigger
            ? lattice.SetManyAsync([new(Key(triggerIndex), Value(triggerIndex))])
            : lattice.SetAsync(Key(triggerIndex), Value(triggerIndex));

        var reached = await Task.WhenAny(ReadWindowHold.Entered, Task.Delay(HoldReachedTimeout)) == ReadWindowHold.Entered;
        Assert.That(reached, Is.True,
            $"precondition: the division never reached the held call for window {window}; the fixture exercised nothing");

        if (asyncCompletion)
        {
            Assert.That(await Task.WhenAny(trigger, Task.Delay(InWindowBudget)) == trigger, Is.True,
                "asynchronous completion: the triggering write must be acknowledged while its division is held");
            await trigger;

            // Released, not awaited: on a single-leaf tree the companion lands on
            // the donor, where a write waits out a division in flight.
            CompanionWriteHold.Release();
        }
        else
        {
            Assert.That(trigger.IsCompleted, Is.False,
                "inline: the triggering write carries the division, so it cannot complete while the division is held");
        }

        return new HeldDivision(lattice, shard, triggerIndex, trigger, companion, leavesBefore, asyncCompletion, donor);
    }

    [TestCase(SplitReadWindow.Transfer, Division.First, false)]
    [TestCase(SplitReadWindow.Transfer, Division.Later, false)]
    [TestCase(SplitReadWindow.Link, Division.First, false)]
    [TestCase(SplitReadWindow.Link, Division.Later, false)]
    public async Task Raw_reads_at_the_donor_while_a_batchs_division_is_held_return_every_row(
        SplitReadWindow window, Division division, bool asyncCompletion)
    {
        var held = await HoldDivisionAsync("raw", window, division, asyncCompletion, batchTrigger: true);
        var donor = _cluster.Client.GetGrain<IBPlusLeafGrain>(held.Donor);
        var keys = Enumerable.Range(held.TriggerIndex - 1, 2).Select(Key).Append("k999").ToList();

        var single = await donor.GetRawEntryAsync(keys[1]).WaitAsync(InWindowBudget);
        var raw = await donor.GetRawEntriesAsync(keys).WaitAsync(InWindowBudget);
        var visible = await donor.GetVisibleRawEntriesAsync(keys).WaitAsync(InWindowBudget);
        var stillHeld = !ReadWindowHold.Released;
        ReadWindowHold.Release();

        Assert.Multiple(() =>
        {
            Assert.That(stillHeld, Is.True, "the reads must not wait for the division");
            Assert.That(single?.Value, Is.EqualTo(Value(held.TriggerIndex)));
            foreach (var rows in new[] { raw, visible })
            {
                Assert.That(rows.Select(r => r?.Value), Is.EqualTo(new[] { Value(held.TriggerIndex - 1), Value(held.TriggerIndex), null }));
            }
        });
        await AssertLinksAndReadsAsync(held, $"window {window}, {division} division");
    }

    /// <summary>
    /// The adaptive half of issue #5847: with asynchronous completion on but no
    /// other write in flight on the shard root, the write that tips the leaf over
    /// capacity still carries its division, exactly as it always has. Red if the
    /// shard root took every division off its write.
    /// </summary>
    [Test]
    public async Task A_lone_writer_divides_inline_with_asynchronous_completion_on()
    {
        const string TreeName = "split-window-lone-writer";
        var registry = _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(TreeName, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = MaxLeafKeys });
        var lattice = _cluster.Client.GetGrain<ILattice>(TreeName);
        var shard = _cluster.Client.GetGrain<IShardRootGrain>($"{TreeName}/0");
        for (var i = 0; i < MaxLeafKeys; i++)
        {
            await lattice.SetAsync(Key(i), Value(i));
        }

        ReadWindowHold.Arm(SplitReadWindow.Transfer, (await RightmostLeafAsync(shard)).Id);
        var trigger = lattice.SetAsync(Key(MaxLeafKeys), Value(MaxLeafKeys));
        var reached = await Task.WhenAny(ReadWindowHold.Entered, Task.Delay(HoldReachedTimeout)) == ReadWindowHold.Entered;
        Assert.That(reached, Is.True, "precondition: the division never reached the held transfer");
        await Task.Delay(TimeSpan.FromMilliseconds(200));

        Assert.That(trigger.IsCompleted, Is.False,
            "a lone writer's division stays on its write: the write cannot complete while the division is held");

        ReadWindowHold.Release();
        await trigger;
        await AwaitLinkedAsync(shard, minimumLeaves: 2, "the lone writer's division to link");
    }

    /// <summary>
    /// Gives <paramref name="operations"/> a bounded chance to complete while the
    /// division is still held, then releases it and waits for them all. Returns
    /// the description quoted in every assertion.
    /// </summary>
    private static async Task<string> ReleaseAfterObservingAsync(
        HeldDivision held, Task[] operations, SplitReadWindow window, Division division)
    {
        await Task.WhenAny(Task.WhenAll(operations), Task.Delay(InWindowBudget));
        var servedInWindow = operations.Count(t => t.IsCompleted);
        var stillHeld = !ReadWindowHold.Released;

        ReadWindowHold.Release();
        await held.Trigger;
        if (held.Companion is { } companion)
        {
            await companion;
        }

        await Task.WhenAll(operations);

        var observed = $"window {window}, {division} division, {(held.AsyncCompletion ? "asynchronous" : "inline")}: "
            + $"{servedInWindow} of {operations.Length} operations served while the division was held (held={stillHeld})";
        TestContext.Progress.WriteLine(observed);
        return observed;
    }

    /// <summary>Once released, the division links with no further write and every key reads back.</summary>
    private async Task AssertLinksAndReadsAsync(HeldDivision held, string observed)
    {
        await AwaitLinkedAsync(held.Shard, held.LeavesBefore + 1, $"the held division to link; {observed}");
        for (var i = 0; i <= held.TriggerIndex; i++)
        {
            Assert.That(await held.Lattice.GetAsync(Key(i)), Is.EqualTo(Value(i)), $"after the link, {Key(i)}");
        }
    }

    private async Task<List<GrainId>> ChainAsync(IShardRootGrain shard)
    {
        var chain = new List<GrainId>();
        for (var cursor = await shard.GetLeftmostLeafIdAsync(); cursor is { } id;)
        {
            chain.Add(id);
            cursor = await _cluster.Client.GetGrain<IBPlusLeafGrain>(id).GetNextSiblingAsync();
        }

        return chain;
    }

    private async Task<(GrainId Id, int Rows)> RightmostLeafAsync(IShardRootGrain shard)
    {
        var rightmost = (await ChainAsync(shard))[^1];
        var keys = await _cluster.Client.GetGrain<IBPlusLeafGrain>(rightmost).GetKeysAsync();
        return (rightmost, keys.Count);
    }

    private Task AwaitLinkedAsync(IShardRootGrain shard, int minimumLeaves, string because)
        => TestPoll.UntilAsync(
            async () => (await ChainAsync(shard)).Count >= minimumLeaves
                && (await LeafChainTiling.FindBreaksAsync(_cluster.Client, shard)).Count == 0,
            because,
            timeout: TimeSpan.FromSeconds(30));

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.ConfigureLattice(o => o.AsyncBatchLeafSplitCompletion = true);
            foreach (var purpose in Purposes)
            {
                foreach (var window in Enum.GetValues<SplitReadWindow>())
                {
                    foreach (var division in Enum.GetValues<Division>())
                    {
                        foreach (var batchTrigger in new[] { false, true })
                        {
                            siloBuilder.ConfigureLattice(
                                TreeName(purpose, window, division, asyncCompletion: false, batchTrigger),
                                o => o.AsyncLeafSplitCompletion = false);
                        }
                    }
                }
            }

            siloBuilder.Services.AddSingleton<IOutgoingGrainCallFilter, ReadWindowHoldFilter>();
            siloBuilder.Services.AddSingleton<IOutgoingGrainCallFilter, CompanionWriteHoldFilter>();
            siloBuilder.Services.AddSingleton<IOutgoingGrainCallFilter, WriteCarrierFilter>();
            siloBuilder.Services.AddSingleton<IOutgoingGrainCallFilter, CrdtCallFilter>();
            siloBuilder.Services.AddSingleton<IIncomingGrainCallFilter, ConditionalWriteArrivalFilter>();
        }
    }

    /// <summary>
    /// The single call a case holds. Static because the TestingHost silo runs
    /// in-process; disarmed (and released) after every test so it cannot leak.
    /// </summary>
    private static class ReadWindowHold
    {
        private static int _armed;
        private static SplitReadWindow _window;
        private static GrainId _donor;
        private static TaskCompletionSource _entered = NewSignal();
        private static TaskCompletionSource _release = NewSignal();

        internal static Task Entered => _entered.Task;

        internal static bool Released => _release.Task.IsCompleted;

        private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static void Arm(SplitReadWindow window, GrainId donor)
        {
            _window = window;
            _donor = donor;
            _entered = NewSignal();
            _release = NewSignal();
            Volatile.Write(ref _armed, 1);
        }

        internal static void Release() => _release.TrySetResult();

        internal static void Disarm()
        {
            Volatile.Write(ref _armed, 0);
            _release.TrySetResult();
        }

        internal static bool TryClaim(IOutgoingGrainCallContext context)
        {
            if (Volatile.Read(ref _armed) == 0 || context.InterfaceMethod is not { } method)
            {
                return false;
            }

            var matches = _window switch
            {
                SplitReadWindow.Transfer => method.DeclaringType == typeof(IBPlusLeafGrain)
                    && method.Name == nameof(IBPlusLeafGrain.SetCheckpointOffsetHintsAsync)
                    && context.SourceId == _donor,
                SplitReadWindow.Link => method.DeclaringType == typeof(IBPlusLeafGrain)
                    && method.Name == nameof(IBPlusLeafGrain.SetParentAndGetChildDigestSnapshotAsync)
                    && context.TargetId != _donor,
                SplitReadWindow.DivisionCall => method.DeclaringType == typeof(IBPlusLeafGrain)
                    && method.Name == nameof(IBPlusLeafGrain.CompleteRequestedDivisionAsync)
                    && context.TargetId == _donor,
                _ => false,
            };

            return matches && Interlocked.CompareExchange(ref _armed, 0, 1) == 1;
        }

        internal static Task HoldAsync()
        {
            _entered.TrySetResult();
            return _release.Task;
        }
    }

    /// <summary>
    /// Holds the companion write at the shard root's call to its leaf, where the
    /// shard root already counts it as a write in flight.
    /// </summary>
    private static class CompanionWriteHold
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

        internal static void Release() => _release.TrySetResult();

        internal static void Disarm()
        {
            Volatile.Write(ref _armed, 0);
            _release.TrySetResult();
        }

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

    private sealed class CompanionWriteHoldFilter : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            ArgumentNullException.ThrowIfNull(context);
            if (CompanionWriteHold.TryClaim(context))
            {
                await CompanionWriteHold.HoldAsync();
            }

            await context.Invoke();
        }
    }

    private sealed class ReadWindowHoldFilter : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            ArgumentNullException.ThrowIfNull(context);
            if (ReadWindowHold.TryClaim(context))
            {
                await ReadWindowHold.HoldAsync();
            }

            await context.Invoke();
        }
    }
}
