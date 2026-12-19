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
/// A division hands the upper half of the donor's rows to a new sibling and
/// drops them from the donor batch by batch, then narrows the donor's span, and
/// only then does the separator that routes those keys to the sibling reach a
/// parent. Until it does, routing still sends every moved key to the donor,
/// which no longer holds it. Inline, the root turn carrying the division and its
/// link held reads off the moved range for that whole time. Asynchronous
/// completion takes both off the triggering write, so an acknowledged key is
/// readable in that window, and the donor must move the operation right to the
/// leaf that now holds the key - these fixtures pin that it does.
/// </para>
/// <para>
/// <b>The windows.</b> Each case holds the dividing leaf (or the parent linking
/// it) at one outgoing call, so no grain a forwarded operation needs is
/// occupied: <see cref="SplitReadWindow.Transfer"/> after every row has moved
/// and been dropped from the donor but before its span narrows (the sibling's
/// checkpoint hints); <see cref="SplitReadWindow.Link"/> while the separator is
/// being installed (the parent seeding the new sibling as its child); and,
/// asynchronous only, <see cref="SplitReadWindow.DonorLinkCall"/> with the
/// division complete and the donor's link call to the shard root held. Each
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
public sealed class LeafSplitPointReadWindowIntegrationTests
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

        /// <summary>The division complete; the donor's own link call to the shard root held (asynchronous only).</summary>
        DonorLinkCall,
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
        int LeavesBefore,
        bool AsyncCompletion)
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
    public void ReleaseHold() => ReadWindowHold.Disarm();

    private static readonly string[] Purposes = ["read", "conditional"];

    private static string TreeName(string purpose, SplitReadWindow window, Division division, bool asyncCompletion)
        => $"split-window-{purpose}-{window}-{division}-{(asyncCompletion ? "async" : "inline")}".ToLowerInvariant();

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
    [TestCase(SplitReadWindow.DonorLinkCall, Division.First, true)]
    [TestCase(SplitReadWindow.DonorLinkCall, Division.Later, true)]
    public async Task Point_reads_while_a_division_is_held_return_every_acknowledged_value(
        SplitReadWindow window, Division division, bool asyncCompletion)
    {
        var held = await HoldDivisionAsync("read", window, division, asyncCompletion);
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
    [TestCase(SplitReadWindow.DonorLinkCall, Division.First, true)]
    [TestCase(SplitReadWindow.DonorLinkCall, Division.Later, true)]
    public async Task Conditional_writes_while_a_division_is_held_decide_against_the_moved_value(
        SplitReadWindow window, Division division, bool asyncCompletion)
    {
        var held = await HoldDivisionAsync("conditional", window, division, asyncCompletion);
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
        string purpose, SplitReadWindow window, Division division, bool asyncCompletion)
    {
        var treeName = TreeName(purpose, window, division, asyncCompletion);
        var registry = _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(treeName, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = MaxLeafKeys });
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
        ReadWindowHold.Arm(window, donor);

        // The write that tips the donor over capacity. Inline it carries the
        // division, so it cannot finish while the division is held;
        // asynchronously it is acknowledged first and the donor divides on a
        // turn of its own.
        var triggerIndex = written;
        var trigger = lattice.SetAsync(Key(triggerIndex), Value(triggerIndex));

        var reached = await Task.WhenAny(ReadWindowHold.Entered, Task.Delay(HoldReachedTimeout)) == ReadWindowHold.Entered;
        Assert.That(reached, Is.True,
            $"precondition: the division never reached the held call for window {window}; the fixture exercised nothing");

        if (asyncCompletion)
        {
            Assert.That(await Task.WhenAny(trigger, Task.Delay(InWindowBudget)) == trigger, Is.True,
                "asynchronous completion: the triggering write must be acknowledged while its division is held");
            await trigger;
        }
        else
        {
            Assert.That(trigger.IsCompleted, Is.False,
                "inline: the triggering write carries the division, so it cannot complete while the division is held");
        }

        return new HeldDivision(lattice, shard, triggerIndex, trigger, leavesBefore, asyncCompletion);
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
            foreach (var purpose in Purposes)
            {
                foreach (var window in Enum.GetValues<SplitReadWindow>())
                {
                    foreach (var division in Enum.GetValues<Division>())
                    {
                        siloBuilder.ConfigureLattice(
                            TreeName(purpose, window, division, asyncCompletion: false),
                            o => o.AsyncLeafSplitCompletion = false);
                    }
                }
            }

            siloBuilder.Services.AddSingleton<IOutgoingGrainCallFilter, ReadWindowHoldFilter>();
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
                SplitReadWindow.DonorLinkCall => method.DeclaringType == typeof(IShardRootGrain)
                    && method.Name == nameof(IShardRootGrain.LinkLeafSplitFromDonorAsync)
                    && context.SourceId == _donor,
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
