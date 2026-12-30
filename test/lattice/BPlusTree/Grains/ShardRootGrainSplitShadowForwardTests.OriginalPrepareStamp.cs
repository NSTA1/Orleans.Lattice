using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #4522: a split's live shadow-forward of a saga prepare carries the
/// local prepare's original stamp P when the local leaf marked it, so the
/// destination buckets the prepare AT P and marks it; it never carries the
/// prepared route, and it carries nothing for an unmarked prepare.
/// </summary>
public partial class ShardRootGrainSplitShadowForwardTests
{
    private static readonly HybridLogicalClock ForwardedP = new() { WallClockTicks = 638_000_000_000_000_000, Counter = 9 };

    private sealed record ForwardCapture(bool Forwarded, bool CarriedStamp, HybridLogicalClock Stamp, string? Route, byte[]? Delta = null, BatchValueOrder? Order = null);

    private static async Task<ForwardCapture> PreparedForwardAsync(
        bool localPrepareMarked, bool delete = false, LatticeMergeMode mode = LatticeMergeMode.LwwRegister, byte[]? delta = null, BatchValueOrder? order = null)
    {
        var h = CreateHarness(NewSplit(ShardSplitPhase.BeginShadowWrite));
        var txid = Guid.NewGuid();
        h.Leaf.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>()).Returns(new List<PendingMutationSnapshot>
        {
            new()
            {
                TransactionId = txid, Key = "k", Value = [1, 2], Timestamp = ForwardedP,
                StampIsOriginal = localPrepareMarked, Mode = mode, Delta = delta, ValueOrder = order,
            },
        });

        var forwarded = false;
        var carried = false;
        HybridLogicalClock stamp = default;
        string? route = null;
        BatchValueOrder? forwardedOrder = null;
        byte[]? forwardedDelta = null;
        void Capture()
        {
            forwarded = true;
            forwardedOrder = LatticeValueOrderContext.Of("k");
            forwardedDelta = LatticeDeltaContext.Current;
            carried = LatticeOriginalPrepareStampContext.TryGetStamp("k", out stamp);
            route = LatticeOriginalPrepareStampContext.PreparedRoute;
        }

        h.ShadowTarget.SetAsync("k", Arg.Any<byte[]>()).Returns(_ => { Capture(); return Task.CompletedTask; });
        h.ShadowTarget.DeleteAsync("k").Returns(_ => { Capture(); return Task.FromResult(true); });

        LatticeTransactionContext.Set(txid);
        try
        {
            using (LatticePreparedContext.BeginScope())
            {
                LatticeOriginalPrepareStampContext.StampPreparedRoute($"{TreeId}/{SourceShardIndex}");
                try
                {
                    if (delete)
                        await h.Grain.DeleteAsync("k");
                    else
                        await h.Grain.SetAsync("k", [1, 2]);
                }
                finally
                {
                    Orleans.Runtime.RequestContext.Remove(LatticeEventConstants.PreparedRouteRequestContextKey);
                }
            }
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }

        return new ForwardCapture(forwarded, carried, stamp, route, forwardedDelta, forwardedOrder);
    }

    [Test]
    public async Task A_prepared_shadow_forward_carries_the_local_prepares_original_stamp_and_no_route()
    {
        var capture = await PreparedForwardAsync(localPrepareMarked: true);

        Assert.That(capture.Forwarded, Is.True);
        Assert.That(capture.CarriedStamp, Is.True);
        Assert.That(capture.Stamp, Is.EqualTo(ForwardedP));
        Assert.That(capture.Route, Is.Null, "a forward must never be classifiable as an original prepare by route");
    }

    [Test]
    public async Task A_prepared_shadow_forward_of_an_unmarked_prepare_carries_no_stamp()
    {
        var capture = await PreparedForwardAsync(localPrepareMarked: false);

        Assert.That(capture.Forwarded, Is.True);
        Assert.That(capture.CarriedStamp, Is.False);
    }

    /// <summary>
    /// Issue #7129: a batch names its CRDT changes per key, and the destination's write of a single key does
    /// not look there, so the forward hands the key's change on by itself.
    /// </summary>
    [Test]
    public async Task A_prepared_shadow_forward_carries_the_local_prepares_crdt_delta([Values] bool localPrepareMarked)
    {
        var capture = await PreparedForwardAsync(localPrepareMarked, mode: LatticeMergeMode.GCounter, delta: [7]);

        Assert.That(capture.Forwarded, Is.True);
        Assert.That(capture.Delta, Is.EqualTo(new byte[] { 7 }));
        Assert.That(LatticeDeltaContext.Current, Is.Null, "it names this key's change only");
    }

    /// <summary>Issue #7131: both shards log the prepare, and both records say by which order its value counts.</summary>
    [Test]
    public async Task A_prepared_shadow_forward_says_the_order_of_a_value_that_the_local_prepare_says([Values] bool localPrepareMarked)
    {
        var capture = await PreparedForwardAsync(localPrepareMarked, order: BatchValueOrder.ByPrepares);

        Assert.That(capture.Forwarded, Is.True);
        Assert.That(capture.Order, Is.EqualTo(BatchValueOrder.ByPrepares));
    }

    [Test]
    public async Task A_prepared_delete_shadow_forward_carries_the_local_prepares_original_stamp()
    {
        var capture = await PreparedForwardAsync(localPrepareMarked: true, delete: true);

        Assert.That(capture.Forwarded, Is.True);
        Assert.That(capture.CarriedStamp, Is.True);
        Assert.That(capture.Stamp, Is.EqualTo(ForwardedP));
    }

    // ---- Issue #4545: the shadow marker carries the marked P

    private static async Task<ForwardCapture> PreparedForwardMarkerAsync(
        bool localPrepareMarked, bool delete = false, LatticeMergeMode mode = LatticeMergeMode.LwwRegister, byte[]? delta = null)
    {
        var h = CreateHarness(NewSplit(ShardSplitPhase.BeginShadowWrite));
        var txid = Guid.NewGuid();
        h.Leaf.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>()).Returns(new List<PendingMutationSnapshot>
        {
            new()
            {
                TransactionId = txid, Key = "k", Value = [1, 2], Timestamp = ForwardedP,
                StampIsOriginal = localPrepareMarked, Mode = mode, Delta = delta,
            },
        });

        var marked = false;
        var carried = false;
        HybridLogicalClock stamp = default;
        string? route = null;
        h.ShadowTarget.MarkSagaShadowAsync(txid, Arg.Any<IReadOnlyList<string>>()).Returns(_ =>
        {
            marked = true;
            carried = LatticeOriginalPrepareStampContext.TryGetStamp("k", out stamp);
            route = LatticeOriginalPrepareStampContext.PreparedRoute;
            return Task.CompletedTask;
        });

        LatticeTransactionContext.Set(txid);
        try
        {
            using (LatticePreparedContext.BeginScope())
            {
                LatticeOriginalPrepareStampContext.StampPreparedRoute($"{TreeId}/{SourceShardIndex}");
                try
                {
                    if (delete)
                        await h.Grain.DeleteAsync("k");
                    else
                        await h.Grain.SetAsync("k", [1, 2]);
                }
                finally
                {
                    Orleans.Runtime.RequestContext.Remove(LatticeEventConstants.PreparedRouteRequestContextKey);
                }
            }
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }

        return new ForwardCapture(marked, carried, stamp, route);
    }

    [Test]
    public async Task A_prepared_shadow_forwards_marker_carries_the_local_prepares_marked_stamp_and_no_route(
        [Values] bool delete)
    {
        var capture = await PreparedForwardMarkerAsync(localPrepareMarked: true, delete: delete);

        Assert.That(capture.Forwarded, Is.True, "the forward installs the destination-side marker");
        Assert.That(capture.CarriedStamp, Is.True);
        Assert.That(capture.Stamp, Is.EqualTo(ForwardedP));
        Assert.That(capture.Route, Is.Null);
    }

    [Test]
    public async Task A_prepared_shadow_forwards_marker_for_an_unmarked_prepare_carries_no_stamp()
    {
        var capture = await PreparedForwardMarkerAsync(localPrepareMarked: false);

        Assert.That(capture.Forwarded, Is.True);
        Assert.That(capture.CarriedStamp, Is.False);
    }

    [Test]
    public async Task A_prepared_shadow_forwards_marker_for_a_crdt_delta_carries_no_stamp()
    {
        var capture = await PreparedForwardMarkerAsync(
            localPrepareMarked: true, mode: LatticeMergeMode.GCounter, delta: [1]);

        Assert.That(capture.Forwarded, Is.True);
        Assert.That(capture.CarriedStamp, Is.False,
            "a delta folds at its terminal's stamp, so a row at or above P does not show the delta was applied");
    }

    /// <summary>
    /// Issue #4545: when the local prepare this forward follows is not on the
    /// leaf the key routes to - a leaf split moved the key after the prepare
    /// landed, leaving the bucket on the donor - its marking is unknown. Sending
    /// the prepare and its marker unstamped could pair an unstamped marker with
    /// a marked bucket the split sweep delivers for the same key, which the
    /// destination could never release after the terminal. The forward fails
    /// with stale routing instead, so the caller prepares again on the right
    /// leaf, and nothing reaches the destination.
    /// </summary>
    [Test]
    public async Task A_prepared_shadow_forward_whose_local_prepare_cannot_be_found_fails_and_sends_nothing(
        [Values] bool delete)
    {
        var h = CreateHarness(NewSplit(ShardSplitPhase.BeginShadowWrite));
        h.Leaf.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>())
            .Returns(new List<PendingMutationSnapshot>());
        var txid = Guid.NewGuid();

        LatticeTransactionContext.Set(txid);
        try
        {
            using (LatticePreparedContext.BeginScope())
            {
                Assert.That(
                    async () =>
                    {
                        if (delete)
                            await h.Grain.DeleteAsync("k");
                        else
                            await h.Grain.SetAsync("k", [1, 2]);
                    },
                    Throws.InstanceOf<StaleShardRoutingException>());
            }
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }

        await h.ShadowTarget.DidNotReceive().SetAsync(Arg.Any<string>(), Arg.Any<byte[]>());
        await h.ShadowTarget.DidNotReceive().DeleteAsync(Arg.Any<string>());
        await h.ShadowTarget.DidNotReceive().MarkSagaShadowAsync(Arg.Any<Guid>(), Arg.Any<IReadOnlyList<string>>());
    }
}