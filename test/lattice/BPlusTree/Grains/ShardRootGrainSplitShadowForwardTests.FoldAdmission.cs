using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6987: a fold's survivor takes the fold's saga prepares into slots it has sealed, and
/// no other call; the donor names the fold on each prepare it forwards.
/// </summary>
public partial class ShardRootGrainSplitShadowForwardTests
{
    /// <summary>The calls by which a saga prepare reaches a shard.</summary>
    public enum PrepareCall { Set, SetWithExpiry, Delete }

    private static Task CallAsync(IShardRootGrain shard, PrepareCall call) => call switch
    {
        PrepareCall.Set => shard.SetAsync("k", [1, 2]),
        PrepareCall.SetWithExpiry => shard.SetAsync("k", [1, 2], DateTime.UtcNow.AddDays(1).Ticks),
        _ => shard.DeleteAsync("k"),
    };

    private static async Task PrepareOnAsync(
        IShardRootGrain shard, PrepareCall call, string? fold, bool prepared = true, bool forwarded = true, bool inTransaction = true, bool stamped = true)
    {
        LatticeTransactionContext.Set(inTransaction ? Guid.NewGuid() : Guid.Empty);
        try
        {
            using var preparedScope = prepared ? LatticePreparedContext.BeginScope() : null;
            using var forwardedScope = forwarded ? LatticeForwardedPrepareContext.BeginScope(TreeId) : null;
            using var foldScope = LatticeFoldOperationContext.With(fold);
            using var stampScope = LatticeOriginalPrepareStampContext.With(stamped ? new() { ["k"] = ForwardedP } : null);
            await CallAsync(shard, call);
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }
    }

    private static bool IsWrite(NSubstitute.Core.ICall call) =>
        call.GetMethodInfo().Name is nameof(IShardRootGrain.SetAsync) or nameof(IShardRootGrain.DeleteAsync)
            or nameof(IBPlusLeafGrain.DeleteTrackedAsync) or nameof(IShardRootGrain.MergeManyAsync);

    private static int WritesOf(object substitute) => substitute.ReceivedCalls().Count(IsWrite);

    /// <summary>A survivor that gave every slot to the target shard and has admitted "fold-1" for them.</summary>
    private static Harness CreateSealedSurvivor()
    {
        var h = CreateHarness();
        for (var slot = 0; slot < VirtualShardCount; slot++)
            h.State.State.MovedAwaySlots[slot] = TargetShardIndex;
        h.State.State.MovedAwayVirtualShardCount = VirtualShardCount;
        h.State.State.FoldAdmission = new FoldAdmission
        {
            OperationId = "fold-1",
            Slots = Enumerable.Range(0, VirtualShardCount).ToArray(),
            VirtualShardCount = VirtualShardCount,
        };
        return h;
    }

    [Test]
    public async Task A_sealed_survivor_takes_and_keeps_a_prepare_of_the_fold_it_admitted([Values] PrepareCall call)
    {
        var h = CreateSealedSurvivor();

        await PrepareOnAsync(h.Grain, call, "fold-1");

        Assert.That(WritesOf(h.Leaf), Is.EqualTo(1));
        Assert.That(WritesOf(h.ShadowTarget), Is.Zero, "the slot's owner is the donor that sent it");
    }

    [TestCase(null, true, true, true, true)]
    [TestCase("fold-2", true, true, true, true)]
    [TestCase("fold-1", false, true, true, true)]
    [TestCase("fold-1", true, false, true, true)]
    [TestCase("fold-1", true, true, false, true)]
    [TestCase("fold-1", true, true, true, false)]
    public void A_sealed_survivor_refuses_any_other_prepare_or_write(string? fold, bool prepared, bool forwarded, bool inTransaction, bool stamped)
    {
        var h = CreateSealedSurvivor();

        foreach (var call in Enum.GetValues<PrepareCall>())
        {
            Assert.ThrowsAsync<StaleShardRoutingException>(
                () => PrepareOnAsync(h.Grain, call, fold, prepared, forwarded, inTransaction, stamped));
        }

        Assert.That(WritesOf(h.Leaf), Is.Zero);
    }

    [TestCase(false)]
    [TestCase(true)]
    public void A_sealed_survivor_refuses_a_prepare_for_a_slot_outside_the_admission(bool otherVirtualShardCount)
    {
        var h = CreateSealedSurvivor();
        var slot = ShardMap.GetVirtualSlot("k", VirtualShardCount);
        var admission = h.State.State.FoldAdmission!;
        h.State.State.FoldAdmission = otherVirtualShardCount
            ? admission with { VirtualShardCount = 2 * VirtualShardCount }
            : admission with { Slots = admission.Slots.Where(s => s != slot).ToArray() };

        Assert.ThrowsAsync<StaleShardRoutingException>(() => PrepareOnAsync(h.Grain, PrepareCall.Set, "fold-1"));
        Assert.That(WritesOf(h.Leaf), Is.Zero);
    }

    [TestCase(null)]
    [TestCase("fold-2")]
    public async Task A_prepare_whose_admission_ended_while_it_was_stored_goes_on_to_the_owner_without_a_name(string? admittedSince)
    {
        var h = CreateSealedSurvivor();
        var admission = h.State.State.FoldAdmission!;
        h.Leaf.When(l => l.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>())).Do(_ =>
            h.State.State.FoldAdmission = admittedSince is null ? null : admission with { OperationId = admittedSince });
        var names = new List<string?>();
        h.ShadowTarget.When(s => s.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>()))
            .Do(_ => names.Add(LatticeFoldOperationContext.Current));

        await PrepareOnAsync(h.Grain, PrepareCall.Set, "fold-1");

        Assert.That(names, Is.EqualTo(new string?[] { null }));
    }

    [Test]
    public async Task A_donor_names_its_own_fold_on_a_forwarded_prepare_and_on_nothing_else(
        [Values] PrepareCall call, [Values("fold-1", null)] string? own, [Values("fold-0", null)] string? received)
    {
        var h = CreateHarness(NewSplit() with { OperationId = own });
        var forwards = new List<string?>();
        var others = new List<string?>();
        h.ShadowTarget.When(s => s.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>())).Do(_ => forwards.Add(LatticeFoldOperationContext.Current));
        h.ShadowTarget.When(s => s.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>(), Arg.Any<long>())).Do(_ => forwards.Add(LatticeFoldOperationContext.Current));
        h.ShadowTarget.When(s => s.DeleteAsync(Arg.Any<string>())).Do(_ => forwards.Add(LatticeFoldOperationContext.Current));
        h.ShadowTarget.When(s => s.MarkSagaShadowAsync(Arg.Any<Guid>(), Arg.Any<IReadOnlyList<string>>())).Do(_ => others.Add(LatticeFoldOperationContext.Current));

        await PrepareOnAsync(h.Grain, call, received, forwarded: false);

        Assert.That(forwards, Is.EqualTo(new[] { own }));
        Assert.That(others, Is.EqualTo(new string?[] { null }));
        Assert.That(LatticeFoldOperationContext.Current, Is.Null);
    }

    [Test]
    public async Task BeginSplitAsync_saves_the_folds_name_and_replaces_one_that_is_missing()
    {
        var h = CreateHarness();

        // Opened by a coordinator on an earlier version, or saved by a donor on one.
        await h.Grain.BeginSplitAsync(TargetShardIndex, [1, 2], VirtualShardCount);
        Assert.That(h.State.State.SplitInProgress!.OperationId, Is.Null);

        using (LatticeFoldOperationContext.With("fold-1"))
        {
            h.State.ThrowOnWrite = new IOException("shard state write failed");
            Assert.ThrowsAsync<IOException>(() => h.Grain.BeginSplitAsync(TargetShardIndex, [1, 2], VirtualShardCount));
            Assert.That(h.State.State.SplitInProgress!.OperationId, Is.Null, "a repeat has to write again");

            await h.Grain.BeginSplitAsync(TargetShardIndex, [1, 2], VirtualShardCount);
        }

        Assert.That(h.State.State.SplitInProgress!.OperationId, Is.EqualTo("fold-1"));
        var writes = h.State.WriteCount;
        await h.Grain.BeginSplitAsync(TargetShardIndex, [1, 2], VirtualShardCount);
        Assert.That(h.State.State.SplitInProgress!.OperationId, Is.EqualTo("fold-1"), "a call without a name keeps it");
        Assert.That(h.State.WriteCount, Is.EqualTo(writes));
    }

    [Test]
    public async Task BeginSplitAsync_saves_the_folds_name_in_the_write_that_opens_the_record()
    {
        var h = CreateHarness();

        using (LatticeFoldOperationContext.With("fold-1"))
            await h.Grain.BeginSplitAsync(TargetShardIndex, [1, 2], VirtualShardCount);

        Assert.That(h.State.State.SplitInProgress!.OperationId, Is.EqualTo("fold-1"));
        Assert.That(h.State.WriteCount, Is.EqualTo(1));
    }
}
