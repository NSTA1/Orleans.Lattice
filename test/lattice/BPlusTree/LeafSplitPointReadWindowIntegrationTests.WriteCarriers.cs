using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Testing;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #6959: an acknowledged write reaches the copy a resize or a split is building,
/// even when a leaf division moves its row between the write and the read that carries it.
/// <para>
/// A shard root reads back the rows it stored to mirror them to a resize's destination
/// and to forward them to a split's target. A division can move a row off its leaf before
/// that read arrives and before a parent routes to where it went. Reported absent, the row
/// was skipped. For a resize whose snapshot had already passed the key nothing else carried
/// it, so the swap lost the write.
/// </para>
/// </summary>
public sealed partial class LeafSplitPointReadWindowIntegrationTests
{
    /// <summary>Which write reads its row back while the division is held.</summary>
    public enum MirroredWrite
    {
        /// <summary>A batch write whose own division is deferred.</summary>
        OwnBatch,

        /// <summary>A point write whose own division is deferred.</summary>
        OwnPoint,

        /// <summary>A batch write whose row another batch write's inline division moves.</summary>
        OtherBatch,
    }

    private static readonly byte[] Rewritten = Encoding.UTF8.GetBytes("rewritten");

    [TestCase(MirroredWrite.OwnBatch, Division.First)]
    [TestCase(MirroredWrite.OwnBatch, Division.Later)]
    [TestCase(MirroredWrite.OwnPoint, Division.First)]
    [TestCase(MirroredWrite.OwnPoint, Division.Later)]
    [TestCase(MirroredWrite.OtherBatch, Division.First)]
    [TestCase(MirroredWrite.OtherBatch, Division.Later)]
    public async Task A_write_whose_row_a_division_moves_during_a_resize_survives_the_swap(MirroredWrite write, Division division)
    {
        Task? other = null;
        var held = await HoldDivisionAsync(
            "resize", SplitReadWindow.Transfer, division,
            asyncCompletion: write != MirroredWrite.OtherBatch, batchTrigger: write != MirroredWrite.OwnPoint,
            async (lattice, _, index) =>
            {
                await HoldResizeBeforeItsSwapAsync(lattice);
                ForwardReadHold.Arm();
                if (write == MirroredWrite.OtherBatch)
                {
                    other = await StartRewriteAsync(entries => lattice.SetManyAsync(entries), index - 1);
                }
            });
        Assert.That(ForwardReadHold.Held, Is.True, "precondition: the mirror's read waited for the row to have moved");
        if (other is not null)
        {
            await other.WaitAsync(InWindowBudget);
        }

        var stillHeld = !ReadWindowHold.Released;
        await CompleteResizeAsync(held);

        Assert.That(stillHeld, Is.True, "the write must be acknowledged without waiting for the division");
        await AssertReadsAsync(held, other is null ? null : held.TriggerIndex - 1);
    }

    /// <summary>
    /// During a rolling upgrade the leaf can be one that reports a moved row absent. The
    /// shard root then looks the row up again until the division links, or fails the write.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task A_mirror_whose_leaf_reports_a_moved_row_absent_waits_for_the_link_or_fails_the_write(bool linksInTime)
    {
        Task? write = null;
        var held = await HoldDivisionAsync(
            linksInTime ? "resize-old-leaf" : "resize-old-leaf-stuck", SplitReadWindow.Transfer, Division.Later,
            asyncCompletion: false, batchTrigger: true,
            async (lattice, shard, index) =>
            {
                await HoldResizeBeforeItsSwapAsync(lattice);
                await OldLeaves.ArmAsync(shard);
                ForwardReadHold.Arm();

                // At the shard root, since the public tree retries a failed write once.
                write = await StartRewriteAsync(shard.SetManyAsync, index - 1);
            });
        await TestPoll.UntilAsync(() => Task.FromResult(OldLeaves.Answered > 1), "the mirror to look the row up again");
        Assert.That(write!.IsCompleted, Is.False, "the write must not be acknowledged while its row is not mirrored");

        if (!linksInTime)
        {
            Assert.That(async () => await write.WaitAsync(HoldReachedTimeout),
                Throws.InvalidOperationException.With.Message.Contains("resize destination"));
            return;
        }

        ReadWindowHold.Release();
        await write.WaitAsync(HoldReachedTimeout);
        await CompleteResizeAsync(held);
        await AssertReadsAsync(held, held.TriggerIndex - 1);
    }

    /// <summary>
    /// The adaptive split's forward may miss: the drain that runs once the source refuses
    /// the slot carries the row. This pins why that forward does not fail the write.
    /// </summary>
    [Test]
    public async Task A_split_drains_a_row_its_write_could_not_forward()
    {
        Task? write = null;
        Task? split = null;
        var held = await HoldDivisionAsync(
            "split-old-leaf", SplitReadWindow.Transfer, Division.Later, asyncCompletion: false, batchTrigger: true,
            async (lattice, shard, index) =>
            {
                await shard.ReopenLeavesAsync(_cluster.GrainFactory);
                TopologyHold.Arm(nameof(IShardRootGrain.SealMovedSlotsAndEnterRejectAsync));
                var coordinator = _cluster.Client.GetGrain<ITreeShardSplitGrain>(shard.GetPrimaryKeyString());
                await coordinator.SplitAsync(0);
                split = coordinator.RunSplitPassAsync();
                await TopologyHold.Entered.WaitAsync(HoldReachedTimeout);
                await OldLeaves.ArmAsync(shard);
                ForwardReadHold.Arm();
                write = await StartRewriteAsync(entries => lattice.SetManyAsync(entries), index - 2, index - 1);
            });
        await write!.WaitAsync(InWindowBudget);
        Assert.That(OldLeaves.Answered, Is.GreaterThan(0), "precondition: the forward's read reported a moved row absent");

        ReadWindowHold.Release();
        await held.Trigger;
        TopologyHold.Disarm();
        await split!.WaitAsync(TimeSpan.FromSeconds(60));

        await AssertReadsAsync(held, held.TriggerIndex - 2, held.TriggerIndex - 1);
    }

    /// <summary>
    /// Starts a resize and holds it with its snapshot drained and its swap still to come,
    /// so from here only the mirror carries a write to the resized copy.
    /// </summary>
    private static async Task HoldResizeBeforeItsSwapAsync(ILattice lattice)
    {
        TopologyHold.Arm(nameof(IShardRootGrain.EnterRejectingAsync));
        await lattice.ResizeAsync(64, 64);
        await TopologyHold.Entered.WaitAsync(HoldReachedTimeout);
    }

    /// <summary>
    /// Starts a batch write that overwrites rows the leaf already holds, and returns it
    /// once it has stored them and is waiting to read one back.
    /// </summary>
    private static async Task<Task> StartRewriteAsync(
        Func<List<KeyValuePair<string, byte[]>>, Task> setMany, params int[] indices)
    {
        var write = setMany([.. indices.Select(i => new KeyValuePair<string, byte[]>(Key(i), Rewritten))]);
        await TestPoll.UntilAsync(() => Task.FromResult(ForwardReadHold.Held), "the rewrite to read its row back");
        return write;
    }

    private async Task CompleteResizeAsync(HeldDivision held)
    {
        ReadWindowHold.Release();
        await held.Trigger;
        if (held.Companion is { } companion)
        {
            await companion;
        }

        TopologyHold.Disarm();
        await TestPoll.UntilAsync(() => held.Lattice.IsResizeCompleteAsync(), "the resize to complete", timeout: TimeSpan.FromSeconds(60));
        var registry = _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        var tree = held.Lattice.GetPrimaryKeyString();
        Assert.That(await registry.ResolveAsync(tree), Is.Not.EqualTo(tree), "precondition: reads now go to the resized copy");
    }

    private static async Task AssertReadsAsync(HeldDivision held, params int?[] rewritten)
    {
        for (var i = 0; i <= held.TriggerIndex; i++)
        {
            Assert.That(await held.Lattice.GetAsync(Key(i)), Is.EqualTo(rewritten.Contains(i) ? Rewritten : Value(i)),
                $"{Key(i)} was acknowledged, so it must read back from the copy that now owns it");
        }
    }

    /// <summary>
    /// Holds a shard root's read-back of a row it wrote until the division has reached
    /// its own hold, so the read arrives after the row has moved.
    /// </summary>
    private static class ForwardReadHold
    {
        private static int _armed;
        private static int _held;

        internal static bool Held => Volatile.Read(ref _held) == 1;

        internal static void Arm()
        {
            Volatile.Write(ref _held, 0);
            Volatile.Write(ref _armed, 1);
        }

        internal static void Disarm() => Volatile.Write(ref _armed, 0);

        internal static bool TryClaim(IOutgoingGrainCallContext context)
            => Volatile.Read(ref _armed) == 1
                && context.InterfaceMethod is { } method
                && method.DeclaringType == typeof(IBPlusLeafGrain)
                && method.Name == nameof(IBPlusLeafGrain.GetRawEntryAsync)
                && Interlocked.CompareExchange(ref _armed, 0, 1) == 1;

        internal static async Task HoldAsync()
        {
            Volatile.Write(ref _held, 1);
            await ReadWindowHold.Entered;
        }
    }

    /// <summary>Holds a resize or split coordinator at the first call it makes to one shard root method.</summary>
    private static class TopologyHold
    {
        private static string? _method;
        private static TaskCompletionSource _entered = NewSignal();
        private static TaskCompletionSource _release = NewSignal();

        internal static Task Entered => _entered.Task;

        private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static void Arm(string method)
        {
            _entered = NewSignal();
            _release = NewSignal();
            Volatile.Write(ref _method, method);
        }

        internal static void Disarm()
        {
            Volatile.Write(ref _method, null);
            _release.TrySetResult();
        }

        internal static Task WaitAsync(IOutgoingGrainCallContext context)
        {
            if (Volatile.Read(ref _method) is not { } method || context.InterfaceMethod?.Name != method)
            {
                return Task.CompletedTask;
            }

            _entered.TrySetResult();
            return _release.Task;
        }
    }

    /// <summary>
    /// Makes leaves behave as they did before issue #6959: a raw read a leaf passes on for
    /// a row it has moved is answered as a miss.
    /// </summary>
    private static class OldLeaves
    {
        private static GrainType? _leafType;
        private static int _answered;

        internal static int Answered => Volatile.Read(ref _answered);

        internal static async Task ArmAsync(IShardRootGrain shard)
        {
            Volatile.Write(ref _answered, 0);
            _leafType = (await shard.GetLeftmostLeafIdAsync())!.Value.Type;
        }

        internal static void Disarm() => _leafType = null;

        internal static bool TryAnswer(IOutgoingGrainCallContext context)
        {
            if (_leafType is not { } leafType
                || context.SourceId?.Type != leafType
                || context.InterfaceMethod?.Name != nameof(IBPlusLeafGrain.GetRawEntryAsync))
            {
                return false;
            }

            Interlocked.Increment(ref _answered);
            context.Result = null;
            return true;
        }
    }

    private sealed class WriteCarrierFilter : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            ArgumentNullException.ThrowIfNull(context);
            if (OldLeaves.TryAnswer(context))
            {
                return;
            }

            if (ForwardReadHold.TryClaim(context))
            {
                await ForwardReadHold.HoldAsync();
            }

            await TopologyHold.WaitAsync(context);
            await context.Invoke();
        }
    }
}
