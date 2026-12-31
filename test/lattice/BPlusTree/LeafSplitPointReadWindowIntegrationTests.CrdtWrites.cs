using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #6965: typed CRDT writes beside a batch write's inline division. Each folds a delta
/// into the row it finds, so it has to reach the leaf that holds the key's full state.
/// </summary>
public sealed partial class LeafSplitPointReadWindowIntegrationTests
{
    /// <summary>How the CRDT write under test is made.</summary>
    public enum CrdtWrite
    {
        /// <summary>One grow-only counter increment.</summary>
        Counter,

        /// <summary>One observed-remove set add.</summary>
        Set,

        /// <summary>A batch of counter deltas over keys on both sides of the split.</summary>
        CounterBatch,
    }

    private static readonly byte[] First = Encoding.UTF8.GetBytes("first");
    private static readonly byte[] Second = Encoding.UTF8.GetBytes("second");

    [Test]
    public async Task A_CRDT_write_beside_a_held_division_keeps_the_moved_state(
        [Values(SplitReadWindow.Transfer, SplitReadWindow.Link)] SplitReadWindow window,
        [Values] Division division,
        [Values] CrdtWrite write)
    {
        var key = "";
        var held = await HoldDivisionAsync(
            $"crdt-{write}", window, division, asyncCompletion: false, batchTrigger: true,
            async (lattice, _, index) => await SeedCrdtAsync(lattice, key = Key(index - 1), write));

        var second = WriteCrdtAsync(held.Lattice, key, write);
        await Task.WhenAny(second, Task.Delay(500));
        ReadWindowHold.Release();
        await second.WaitAsync(HoldReachedTimeout);
        await held.Trigger;
        await AwaitLinkedAsync(held.Shard, held.LeavesBefore + 1, "the held division to link");

        await AssertCrdtAsync(held.Lattice, key, write);
        await _cluster.Client.GetGrain<IManagementGrain>(0).ForceActivationCollection(TimeSpan.Zero);
        await AssertCrdtAsync(held.Lattice, key, write);
    }

    /// <summary>
    /// A division waits for the writes admitted before it, not for one admitted while it
    /// waits. That one reads the full state, and is still being appended when its key moves:
    /// its row is taken first, and then the leaf's range narrows.
    /// </summary>
    [TestCase(CrdtWrite.Counter, true)]
    [TestCase(CrdtWrite.Set, true)]
    [TestCase(CrdtWrite.Counter, false)]
    [TestCase(CrdtWrite.Set, false)]
    public async Task A_CRDT_write_still_being_appended_when_its_key_moves_is_not_stranded(CrdtWrite write, bool afterNarrow)
    {
        var tree = TreeName($"crdt-late-{write}", SplitReadWindow.Transfer, afterNarrow ? Division.Later : Division.First, asyncCompletion: false, batchTrigger: true);
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(tree, new Orleans.Lattice.BPlusTree.State.TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = MaxLeafKeys });
        var lattice = _cluster.Client.GetGrain<ILattice>(tree);
        var shard = _cluster.Client.GetGrain<IShardRootGrain>($"{tree}/0");
        for (var i = 0; i < MaxLeafKeys - 1; i++)
        {
            await lattice.SetAsync(Key(i), Value(i));
        }

        var key = Key(MaxLeafKeys - 1);
        await SeedCrdtAsync(lattice, key, write);

        var donor = (await shard.GetLeftmostLeafIdAsync())!.Value;

        // A write already being appended keeps the division waiting.
        AppendHold.Arm(Key(0));
        var earlier = lattice.SetManyAsync([new(Key(0), Rewritten)]);
        await AppendHold.EnteredAsync(Key(0)).WaitAsync(HoldReachedTimeout);
        AppendHold.Arm(Key(MaxLeafKeys));
        AppendHold.Release(Key(MaxLeafKeys));
        var trigger = lattice.SetManyAsync([new(Key(MaxLeafKeys), Value(MaxLeafKeys))]);
        await AppendHold.DoneAsync(Key(MaxLeafKeys)).WaitAsync(HoldReachedTimeout);
        await Task.Delay(500);
        Assert.That(trigger.IsCompleted, Is.False, "precondition: the division is waiting for the earlier write");

        AppendHold.Arm(key);
        var late = WriteCrdtAsync(lattice, key, write);
        await AppendHold.EnteredAsync(key).WaitAsync(HoldReachedTimeout);
        ReadWindowHold.Arm(SplitReadWindow.Transfer, donor);
        ForwardedReply.Watch(donor, lose: false);
        AppendHold.Release(Key(0));
        await earlier;

        // The row has been taken, and the leaf narrows as soon as this call returns. It
        // cannot be asked whether it has: the CRDT write holds its turn.
        await ReadWindowHold.Entered.WaitAsync(HoldReachedTimeout);
        if (afterNarrow)
        {
            ReadWindowHold.Release();
            await Task.Delay(1000);
        }

        Assert.That(late.IsCompleted, Is.False, "precondition: the CRDT write is still being appended");
        AppendHold.Release(key);
        await late.WaitAsync(HoldReachedTimeout);
        ReadWindowHold.Release();
        await trigger.WaitAsync(HoldReachedTimeout);
        await AwaitLinkedAsync(shard, 2, "the division to link");

        await AssertCrdtAsync(lattice, key, write);
        Assert.That(ForwardedReply.Seen, Is.True, "the change goes to the leaf that has the row, before the range narrows too (#7047)");
        foreach (var id in await ChainAsync(shard))
        {
            var leaf = _cluster.Client.GetGrain<IBPlusLeafGrain>(id);
            Assert.That((await leaf.GetChildDigestSnapshotAsync()).Hash,
                Is.EqualTo((await leaf.GetProjectionDigestForRangeAsync(null, null)).Hash),
                "the digest a leaf maintains must match the rows it holds");
        }
    }

    /// <summary>
    /// The leaf that holds the state applied the forwarded delta, but its answer was lost.
    /// Applying it again must change nothing. The shard root retries a single write; a batch
    /// fails, and its caller retries it.
    /// </summary>
    [TestCase(CrdtWrite.Counter)]
    [TestCase(CrdtWrite.Set)]
    [TestCase(CrdtWrite.CounterBatch)]
    public async Task A_forwarded_CRDT_write_whose_reply_is_lost_counts_once(CrdtWrite write)
    {
        var key = "";
        var held = await HoldDivisionAsync(
            $"crdt-lost-{write}", SplitReadWindow.Transfer, Division.Later, asyncCompletion: false, batchTrigger: true,
            async (lattice, _, index) => await SeedCrdtAsync(lattice, key = Key(index - 1), write));

        ForwardedReply.Watch(held.Donor, lose: true);
        var second = WriteCrdtAsync(held.Lattice, key, write);
        await ForwardedReply.DonorCalled.WaitAsync(HoldReachedTimeout);
        await Task.Delay(500);
        ReadWindowHold.Release();
        if (write == CrdtWrite.CounterBatch)
        {
            Assert.That(async () => await second.WaitAsync(HoldReachedTimeout), Throws.TypeOf<TimeoutException>().With.Message.Contains("reply was lost"));
            second = WriteCrdtAsync(held.Lattice, key, write);
        }

        await second.WaitAsync(HoldReachedTimeout);
        await held.Trigger;

        Assert.That(ForwardedReply.Seen, Is.True, "precondition: a forwarded delta was applied and its reply lost");
        await AssertCrdtAsync(held.Lattice, key, write);
    }

    /// <summary>
    /// CRDT writes that fill a leaf again while a batch write divides it take turns with
    /// that division, and leave the chain tiled with every value in place.
    /// </summary>
    [Test]
    public async Task CRDT_writes_that_overfill_a_dividing_leaf_leave_the_chain_tiled()
    {
        var held = await HoldDivisionAsync(
            "crdt-overfill", SplitReadWindow.Transfer, Division.Later, asyncCompletion: false, batchTrigger: true);
        var keys = Enumerable.Range(0, 24).Select(i => $"k002-{i:D2}").ToList();
        var writes = keys.ConvertAll(k => held.Lattice.GCounter(k).IncrementAsync("a", 1));
        await Task.Delay(500);
        ReadWindowHold.Release();
        await Task.WhenAll(writes).WaitAsync(TimeSpan.FromSeconds(60));
        await held.Trigger;

        await AwaitLinkedAsync(held.Shard, held.LeavesBefore + 2, "every division to link");
        foreach (var key in keys)
        {
            Assert.That(await held.Lattice.GCounter(key).ValueAsync(), Is.EqualTo(1), key);
        }
    }

    private static async Task SeedCrdtAsync(ILattice lattice, string key, CrdtWrite write)
    {
        // A plain row the filling left here gives way to the CRDT one, so the leaf stays full.
        await lattice.DeleteAsync(key);
        await (write == CrdtWrite.Set
            ? lattice.OrSet(key).AddAsync(First, "a")
            : lattice.GCounter(key).IncrementAsync("a", 5));
    }

    private static Task WriteCrdtAsync(ILattice lattice, string key, CrdtWrite write)
    {
        if (write == CrdtWrite.Set)
        {
            return lattice.OrSet(key).AddAsync(Second, "b");
        }

        if (write == CrdtWrite.Counter)
        {
            return lattice.GCounter(key).IncrementAsync("b", 1);
        }

        var delta = JsonLatticeSerializer<GCounterDelta>.Default.Serialize(new GCounterDelta { Increments = new() { ["b"] = 1 } });
        return lattice.ApplyCrdtDeltaManyAsync([new("a-counter", delta), new(key, delta)], LatticeMergeMode.GCounter);
    }

    private static async Task AssertCrdtAsync(ILattice lattice, string key, CrdtWrite write)
    {
        if (write == CrdtWrite.Set)
        {
            var set = await lattice.OrSet(key).GetAsync();
            Assert.That(set.Elements().Select(Encoding.UTF8.GetString), Is.EquivalentTo(new[] { "first", "second" }));
            return;
        }

        Assert.That(await lattice.GCounter(key).ValueAsync(), Is.EqualTo(6), "5 and then 1 were acknowledged");
        if (write == CrdtWrite.CounterBatch)
        {
            Assert.That(await lattice.GCounter("a-counter").ValueAsync(), Is.EqualTo(1), "the key that stayed");
        }
    }

    /// <summary>
    /// Holds the next log append of each chosen key. Only the next one: a division appends
    /// the same key again when it copies the row to the new leaf.
    /// </summary>
    private static class AppendHold
    {
        private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, (TaskCompletionSource Entered, TaskCompletionSource Release, TaskCompletionSource Done)> Holds = new();

        internal static void Arm(string key) => Holds[key] = (NewSignal(), NewSignal(), NewSignal());

        internal static Task EnteredAsync(string key) => Holds[key].Entered.Task;

        /// <summary>Completes once the log has answered the append of <paramref name="key"/>.</summary>
        internal static Task DoneAsync(string key) => Holds[key].Done.Task;

        internal static void Release(string key) => Holds[key].Release.TrySetResult();

        internal static void Disarm()
        {
            foreach (var hold in Holds.Values)
            {
                hold.Release.TrySetResult();
            }

            Holds.Clear();
        }

        private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static async Task InvokeAsync(IOutgoingGrainCallContext context)
        {
            var held = Holds.IsEmpty ? [] : KeysOf(context).Where(Holds.ContainsKey).Select(k => Holds[k]).Where(h => h.Entered.TrySetResult()).ToList();
            foreach (var hold in held)
            {
                await hold.Release.Task;
            }

            await context.Invoke();
            held.ForEach(h => h.Done.TrySetResult());
        }

        private static string[] KeysOf(IOutgoingGrainCallContext context)
        {
            if (context.InterfaceMethod is not { } method
                || method.DeclaringType != typeof(IWalShardGrain)
                || !method.Name.StartsWith("Append", StringComparison.Ordinal))
            {
                return [];
            }

            IEnumerable<WalRecord> records = context.Request.GetArgument(0) switch
            {
                WalRecord record => [record],
                IEnumerable<WalRecord> batch => batch,
                WalMergedAppendPart[] parts => parts.SelectMany(p => p.Entries),
                _ => [],
            };
            return [.. records.Select(r => r.Key).OfType<string>()];
        }
    }

    /// <summary>Watches for the first CRDT delta one leaf forwards to another, and can lose its reply.</summary>
    private static class ForwardedReply
    {
        private static GrainId _donor;
        private static bool _lose;
        private static int _seen;

        internal static bool Seen => Volatile.Read(ref _seen) == 1;

        /// <summary>Done once a delta is on its way to the watched leaf.</summary>
        internal static Task DonorCalled => _donorCalled.Task;

        private static TaskCompletionSource _donorCalled = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static void Watch(GrainId donor, bool lose)
        {
            Volatile.Write(ref _seen, 0);
            _donorCalled = new(TaskCreationOptions.RunContinuationsAsynchronously);
            _lose = lose;
            _donor = donor;
        }

        internal static void Disarm() => _donor = default;

        internal static void ObserveCall(IOutgoingGrainCallContext context)
        {
            if (context.TargetId == _donor && context.InterfaceMethod is { } method && method.Name.StartsWith("ApplyCrdtDelta", StringComparison.Ordinal))
                _donorCalled.TrySetResult();
        }

        internal static void Observe(IOutgoingGrainCallContext context)
        {
            if (context.SourceId == _donor
                && context.InterfaceMethod is { } method
                && method.DeclaringType == typeof(IBPlusLeafGrain)
                && method.Name.StartsWith("ApplyCrdtDelta", StringComparison.Ordinal)
                && Interlocked.Exchange(ref _seen, 1) == 0
                && _lose)
            {
                throw new TimeoutException("The reply was lost.");
            }
        }
    }

    private sealed class CrdtCallFilter : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            ArgumentNullException.ThrowIfNull(context);
            ForwardedReply.ObserveCall(context);
            await AppendHold.InvokeAsync(context);
            ForwardedReply.Observe(context);
        }
    }
}
