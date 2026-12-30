using NSubstitute;
using Orleans.Lattice;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Regression tests for the saga prepare/terminal shadow-forward path
/// during a shard split. The split-shadow path
/// (<c>ShardRootGrain.ForwardLocalWriteToShadowIfNeededAsync</c>) is
/// distinct from the resize-shadow path
/// (<c>ShardRootGrain.ForwardShadowAsync</c> over
/// <see cref="ShardRootState.ShadowForward"/>) - the former targets a
/// peer shard within the same physical tree during an in-flight
/// <see cref="ShardRootState.SplitInProgress"/>, while the latter
/// targets a destination tree during an online resize.
/// <para>
/// Pre-fix bugs (Failure 2 of PR #197 chaos suite):
/// </para>
/// <list type="number">
/// <item><description>The split-shadow forward of a saga prepare-phase
/// write went via <c>target.MergeManyAsync(...)</c>, which lands the
/// value directly in the destination leaf's visible
/// <c>Entries</c> - bypassing <c>BPlusLeafGrain.CommitSetAsync</c>'s
/// prepared-context branch that would otherwise bucket the value into
/// the destination leaf's <c>_pendingTx[txid]</c>. The destination
/// leaf surfaces the prepared value to readers immediately
/// (post-saga visibility before commit) and never receives the saga's
/// terminal mark via the per-shard fan-out, breaking strict atomic
/// reader isolation across the migrating slot.</description></item>
/// <item><description>The terminal-mark shadow-forward at
/// <c>AppendTxTerminalAsync</c> only invoked
/// <c>ForwardShadowAsync</c> (resize-shadow), so during a shard
/// split the destination shard's affected-leaves bucket was never
/// drained - its <c>_pendingTx[txid]</c> orphaned forever once
/// <c>AtomicWriteGrain</c> called
/// <c>ITxRegistryGrain.ForgetAsync</c>.</description></item>
/// </list>
/// </summary>
[TestFixture]
public partial class ShardRootGrainSplitShadowForwardTests
{
    private const string TreeId = "split-tree";
    private const int SourceShardIndex = 0;
    private const int TargetShardIndex = 1;
    private const int VirtualShardCount = 16;

    private sealed class Harness
    {
        public required ShardRootGrain Grain { get; init; }
        public required IBPlusLeafGrain Leaf { get; init; }
        public required IShardRootGrain ShadowTarget { get; init; }
        public required FakePersistentState<ShardRootState> State { get; init; }
        public required IGrainFactory Factory { get; init; }
    }

    private static Harness CreateHarness(ShardSplitInProgress? splitInProgress = null, params IMutationObserver[] observers)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("shard", $"{TreeId}/{SourceShardIndex}"));

        var state = new FakePersistentState<ShardRootState>();
        state.State.RootNodeId = GrainId.Create("leaf", "test-leaf");
        state.State.RootIsLeaf = true;
        state.State.SplitInProgress = splitInProgress;

        var factory = Substitute.For<IGrainFactory>();
        var optionsResolver = TestOptionsResolver.Create(
            baseOptions: new LatticeOptions(),
            shardCount: 2,
            factory: factory);

        var leaf = LeafSubstituteCombinedCalls.CreateComposed();
        leaf.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>()).Returns(Task.FromResult<SplitResult?>(null));
        leaf.GetNextSiblingAsync().Returns(Task.FromResult<GrainId?>(null));
        // The committed row a forward reads back.
        var hlc = new HybridLogicalClock { WallClockTicks = DateTimeOffset.UtcNow.UtcTicks, Counter = 0 };
        leaf.GetRawEntryAsync(Arg.Any<string>())
            .Returns(Task.FromResult<LwwEntry?>(new LwwEntry("k", LwwValue<byte[]>.Create([1, 2], hlc))));
        StubLocalPrepareLookup(leaf);
        factory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(leaf);

        var cache = Substitute.For<ILeafCacheGrain>();
        factory.GetGrain<ILeafCacheGrain>(Arg.Any<string>()).Returns(cache);

        var shadowTarget = Substitute.For<IShardRootGrain>();
        shadowTarget.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>()).Returns(Task.CompletedTask);
        shadowTarget.DeleteAsync(Arg.Any<string>()).Returns(Task.FromResult(true));
        shadowTarget.MarkSagaShadowAsync(Arg.Any<Guid>(), Arg.Any<IReadOnlyList<string>>()).Returns(Task.CompletedTask);
        shadowTarget.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>()).Returns(Task.CompletedTask);
        shadowTarget.AppendTxTerminalAsync(Arg.Any<Guid>(), Arg.Any<bool>(), Arg.Any<IReadOnlyDictionary<string, byte[]>?>(), Arg.Any<CancellationToken>(), Arg.Any<bool>())
            .Returns(Task.FromResult<WalRecord?>(null));
        factory.GetGrain<IShardRootGrain>(Arg.Any<string>()).Returns(shadowTarget);

        var grain = new ShardRootGrain(
            context,
            state,
            factory,
            optionsResolver,
            Microsoft.Extensions.Logging.Abstractions.NullLogger<ShardRootGrain>.Instance,
            TestMutationObservers.With(observers));

        return new Harness
        {
            Grain = grain,
            Leaf = leaf,
            ShadowTarget = shadowTarget,
            State = state,
            Factory = factory,
        };
    }

    /// <summary>
    /// Makes the stub source leaf answer the shard root's pending-mutation lookup
    /// the way a real leaf does right after a local prepare: with an unmarked
    /// snapshot of the key it just prepared under the ambient saga (issue #4545:
    /// a forward whose local prepare cannot be found fails instead of going out
    /// unstamped). A test that stubs the lookup itself overrides this.
    /// </summary>
    private static void StubLocalPrepareLookup(IBPlusLeafGrain leaf)
    {
        string? lastKey = null;
        leaf.When(l => l.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>())).Do(c => lastKey = c.ArgAt<string>(0));
        leaf.When(l => l.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>(), Arg.Any<long>())).Do(c => lastKey = c.ArgAt<string>(0));
        leaf.When(l => l.DeleteAsync(Arg.Any<string>())).Do(c => lastKey = c.ArgAt<string>(0));
        leaf.When(l => l.DeleteTrackedAsync(Arg.Any<string>())).Do(c => lastKey = c.ArgAt<string>(0));
        leaf.GetPendingMutationsForSlotsAsync(Arg.Any<int[]>(), Arg.Any<int>()).Returns(_ =>
            lastKey is null || LatticeTransactionContext.Current == Guid.Empty
                ? new List<PendingMutationSnapshot>()
                : new List<PendingMutationSnapshot>
                {
                    new() { TransactionId = LatticeTransactionContext.Current, Key = lastKey, StampIsOriginal = false },
                });
    }

    private static ShardSplitInProgress NewSplit(ShardSplitPhase phase = ShardSplitPhase.BeginShadowWrite)
    {
        // Choose moved-slots that cover every 16 virtual slots so any test
        // key forwards regardless of its hash. The split coordinator in
        // production uses contiguous slot ranges - a "cover-all" set is
        // a faithful test fixture.
        var moved = Enumerable.Range(0, VirtualShardCount).ToArray();
        return new ShardSplitInProgress
        {
            Phase = phase,
            ShadowTargetShardIndex = TargetShardIndex,
            MovedSlots = moved,
            VirtualShardCount = VirtualShardCount,
        };
    }

    // ============================================================================
    // Fix 2 - prepared shadow-forward routes via SetAsync (preserves pending-tx)
    // ============================================================================

    [Test]
    public async Task SetAsync_under_prepared_context_forwards_split_shadow_via_SetAsync()
    {
        // Saga prepare-phase write hits source.SetAsync during a shard
        // split's BeginShadowWrite phase. The shadow-forward must route
        // via target.SetAsync so the destination leaf preserves
        // prepared semantics (buckets into _pendingTx[txid]) and
        // registers as an affected leaf for the saga.
        var h = CreateHarness(NewSplit(ShardSplitPhase.BeginShadowWrite));

        var txid = Guid.NewGuid();
        LatticeTransactionContext.Set(txid);
        try
        {
            using (LatticePreparedContext.BeginScope())
            {
                await h.Grain.SetAsync("k", [1, 2]);
            }
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }

        // The forward must use SetAsync on the destination, NOT MergeManyAsync.
        await h.ShadowTarget.Received().SetAsync("k", Arg.Any<byte[]>());
        await h.ShadowTarget.DidNotReceive().MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>());
    }

    [Test]
    public async Task SetAsync_under_prepared_context_installs_destination_shadow_marker()
    {
        // Regression for the mid-saga reshard atomic-visibility torn read
        // (ReshardTopologyTests round=N: split (pre=k, post=m)). A saga
        // prepare-phase write to a moved slot during an active split must
        // install a destination-side shadow marker for the key, mirroring
        // TreeShardSplitGrain.RetroactiveSweepPreparedMutationsAsync. The
        // sweep installs the marker only for sagas in flight at split-begin;
        // a saga that prepares later (during Drain/Swap, after the sweep
        // walked its leaf) must get the marker via this live shadow-forward.
        //
        // Without the marker, the drain that migrates the source's pre-saga
        // value into the destination's Entries (IsMigrated=true) leaves the
        // destination able to serve that stale value: a reader routed to the
        // destination after the shard-map swap, observing the saga Committed
        // but before its backstop terminal lands, surfaces the pre-saga value
        // for this key while every sibling key shows the post-saga value -
        // the non-atomic mixed-round batch the reshard chaos fixture catches.
        var h = CreateHarness(NewSplit(ShardSplitPhase.Swap));

        var txid = Guid.NewGuid();
        LatticeTransactionContext.Set(txid);
        try
        {
            using (LatticePreparedContext.BeginScope())
            {
                await h.Grain.SetAsync("k", [1, 2]);
            }
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }

        await h.ShadowTarget.Received().MarkSagaShadowAsync(
            txid,
            Arg.Is<IReadOnlyList<string>>(keys => keys != null && keys.Contains("k")));
    }

    [Test]
    public async Task SetAsync_outside_prepared_context_forwards_split_shadow_via_MergeManyAsync()
    {
        // Non-saga writes during a split must continue to use
        // MergeManyAsync - preserves source HLC verbatim for LWW
        // convergence on the destination during drain races.
        var h = CreateHarness(NewSplit(ShardSplitPhase.BeginShadowWrite));

        await h.Grain.SetAsync("k", [1, 2]);

        await h.ShadowTarget.Received().MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>());
        // SetAsync on the shadow target is acceptable as part of the
        // shadow-forward observed-task tracker (which calls SetAsync on
        // the resize-shadow destination) - but no resize-shadow is
        // configured here, so it must not have been called.
        await h.ShadowTarget.DidNotReceive().SetAsync(Arg.Any<string>(), Arg.Any<byte[]>());
    }

    [Test]
    public async Task SetAsync_under_prepared_context_with_empty_transaction_id_falls_back_to_MergeManyAsync()
    {
        // Defensive: if LatticePreparedContext is set but no
        // transaction id is bound, we cannot identify the saga to
        // route through pending-tx semantics. Fall back to the
        // legacy MergeManyAsync path - same as a non-saga write.
        // This guards against a programmer error where prepared
        // scope is opened without first calling
        // LatticeTransactionContext.Set.
        var h = CreateHarness(NewSplit(ShardSplitPhase.BeginShadowWrite));

        // Ensure no inherited transaction id from a sibling test.
        LatticeTransactionContext.Set(Guid.Empty);

        using (LatticePreparedContext.BeginScope())
        {
            await h.Grain.SetAsync("k", [1, 2]);
        }

        await h.ShadowTarget.Received().MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>());
    }

    // ============================================================================
    // GetSplitForwardTargetsAsync - saga-side flat fan-out target enumeration
    // ============================================================================
    //
    // Replaces the previous recursive ForwardSplitTerminalAsync hop on
    // the receiving shard root. The saga's BroadcastTerminalsAsync
    // (and the cross-cluster ApplyTxTerminalAsync) now invoke
    // TerminalFanOutResolver.ResolveTransitiveAsync, which walks each
    // shard's GetSplitForwardTargetsAsync to BFS-expand TouchedShards
    // until every transitive split destination is enumerated. The
    // contract under test here: the shard root must report the union
    // of (a) the in-flight split's ShadowTargetShardIndex and (b)
    // every distinct value in MovedAwaySlots, excluding this shard's
    // own index. AppendTxTerminalAsync no longer performs any
    // same-physical-tree forward to split destinations - that
    // responsibility is owned by the saga's flat fan-out.

    /// <summary>The slots moving now come before the slots moved earlier, as for a mirrored write.</summary>
    [Test]
    public async Task GetSplitForwardSlotsAsync_names_the_receiver_of_each_slot_that_moves_or_has_moved()
    {
        var h = CreateHarness(NewSplit(ShardSplitPhase.Drain) with { MovedSlots = [3, 4] });
        h.State.State.MovedAwaySlots = new Dictionary<int, int> { [4] = 7, [5] = 7, [6] = SourceShardIndex };
        h.State.State.MovedAwayVirtualShardCount = VirtualShardCount;

        var report = await h.Grain.GetSplitForwardSlotsAsync([2, 3, 4, 5, 6], VirtualShardCount);
        var kept = await h.Grain.GetSplitForwardSlotsAsync([2], VirtualShardCount);

        Assert.Multiple(() =>
        {
            Assert.That(report!.Targets, Is.EqualTo(new[] { TargetShardIndex, 7 }));
            Assert.That(report.SlotTargets, Is.EqualTo(new Dictionary<int, int> { [3] = TargetShardIndex, [4] = TargetShardIndex, [5] = 7 }));
            Assert.That(kept!.Targets, Is.EqualTo(new[] { TargetShardIndex, 7 }));
            Assert.That(kept.SlotTargets, Is.Null);
        });
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task GetSplitForwardSlotsAsync_does_not_answer_for_another_virtual_shard_count(bool migrating)
    {
        var h = CreateHarness(migrating ? NewSplit() : null);
        if (!migrating)
        {
            h.State.State.MovedAwaySlots = new Dictionary<int, int> { [4] = 7 };
            h.State.State.MovedAwayVirtualShardCount = VirtualShardCount;
        }

        Assert.That(await h.Grain.GetSplitForwardSlotsAsync([4], VirtualShardCount * 2), Is.Null);
    }

    /// <summary>
    /// A shard that is being merged away or split stores a commit's values and says where the slots
    /// it does not keep went, also once it is frozen. A retired one stores nothing.
    /// </summary>
    [TestCase((int)ShardSplitPhase.Drain, false)]
    [TestCase((int)ShardSplitPhase.Reject, false)]
    [TestCase(null, true)]
    public async Task A_commit_with_values_is_answered_with_the_receiver_of_each_slot_the_shard_does_not_keep(int? phase, bool isRetired)
    {
        var (moving, kept) = ("k0", Enumerable.Range(1, 100).Select(i => $"k{i}").First(k => SlotOf(k) != SlotOf("k0")));
        var h = CreateHarness(phase is { } p ? NewSplit((ShardSplitPhase)p) with { MovedSlots = [SlotOf(moving)] } : null);
        h.State.State.IsRetired = isRetired;
        h.State.State.MovedAwaySlots = new Dictionary<int, int> { [SlotOf(moving)] = isRetired ? TargetShardIndex : 7 };
        h.State.State.MovedAwayVirtualShardCount = VirtualShardCount;
        var values = new Dictionary<string, byte[]> { [moving] = [1], [kept] = [2] };

        var answer = await h.Grain.AppendTxTerminalAsync(Guid.NewGuid(), values, VirtualShardCount);

        Assert.That(answer.IsStored, Is.EqualTo(!isRetired));
        Assert.That(answer.SlotTargets, Is.EqualTo(new Dictionary<int, int> { [SlotOf(moving)] = TargetShardIndex }));
        await h.Leaf.Received(isRetired ? 0 : 1).ApplyTxTerminalAsync(Arg.Any<Guid>(), true, Arg.Is<IReadOnlyDictionary<string, byte[]>?>(v => v!.Count == 2));
    }

    [Test]
    public async Task A_commit_with_values_is_not_answered_for_another_virtual_shard_count()
    {
        var h = CreateHarness(NewSplit());

        await Assert.ThatAsync(
            () => h.Grain.AppendTxTerminalAsync(Guid.NewGuid(), new Dictionary<string, byte[]> { ["k"] = [1] }, VirtualShardCount * 2),
            Throws.InvalidOperationException);
    }

    /// <summary>A slot given away, taken back and given away again: the answer names its present receiver.</summary>
    [Test]
    public async Task A_commit_with_values_is_answered_with_the_latest_receiver_of_a_slot()
    {
        var h = CreateHarness();
        var slot = SlotOf("k");
        async Task<int?> ReceiverAsync()
        {
            var answer = await h.Grain.AppendTxTerminalAsync(Guid.NewGuid(), new Dictionary<string, byte[]> { ["k"] = [1] }, VirtualShardCount);
            return answer.SlotTargets?.GetValueOrDefault(slot);
        }

        async Task GiveAwayAsync(int target)
        {
            await h.Grain.BeginSplitAsync(target, [slot], VirtualShardCount);
            await h.Grain.EnterRejectPhaseAsync();
            await h.Grain.CompleteSplitAsync();
        }

        await GiveAwayAsync(7);
        var first = await ReceiverAsync();
        await h.Grain.ReclaimSlotsAsync([slot], VirtualShardCount);
        var takenBack = await ReceiverAsync();
        await h.Grain.BeginSplitAsync(TargetShardIndex, [slot], VirtualShardCount);
        var moving = await ReceiverAsync();
        await h.Grain.EnterRejectPhaseAsync();
        await h.Grain.CompleteSplitAsync();
        var last = await ReceiverAsync();

        Assert.That(new[] { first, takenBack, moving, last }, Is.EqualTo(new int?[] { 7, null, TargetShardIndex, TargetShardIndex }));
    }

    private static int SlotOf(string key) => ShardMap.GetVirtualSlot(key, VirtualShardCount);

    [Test]
    public async Task GetSplitForwardTargetsAsync_returns_empty_when_no_split_in_progress_and_no_moved_away_slots()
    {
        var h = CreateHarness(splitInProgress: null);

        var targets = await h.Grain.GetSplitForwardTargetsAsync();

        Assert.That(targets, Is.Empty,
            "no split in progress and no migrated slots → no split-forward destinations");
    }

    [Test]
    public async Task GetSplitForwardTargetsAsync_returns_split_in_progress_target_during_shadow_write_phase()
    {
        var h = CreateHarness(NewSplit(ShardSplitPhase.BeginShadowWrite));

        var targets = await h.Grain.GetSplitForwardTargetsAsync();

        Assert.That(targets, Is.EqualTo(new[] { TargetShardIndex }),
            "an in-flight split exposes its ShadowTargetShardIndex from the BeginShadowWrite phase onward");
    }

    [Test]
    public async Task GetSplitForwardTargetsAsync_returns_split_in_progress_target_during_drain_phase()
    {
        var h = CreateHarness(NewSplit(ShardSplitPhase.Drain));

        var targets = await h.Grain.GetSplitForwardTargetsAsync();

        Assert.That(targets, Is.EqualTo(new[] { TargetShardIndex }));
    }

    [Test]
    public async Task GetSplitForwardTargetsAsync_returns_split_in_progress_target_during_swap_phase()
    {
        var h = CreateHarness(NewSplit(ShardSplitPhase.Swap));

        var targets = await h.Grain.GetSplitForwardTargetsAsync();

        Assert.That(targets, Is.EqualTo(new[] { TargetShardIndex }));
    }

    [Test]
    public async Task GetSplitForwardTargetsAsync_returns_split_in_progress_target_during_reject_phase()
    {
        // Reject is the most load-bearing phase: a saga whose prepare
        // ran during BeginShadowWrite/Drain/Swap shadow-forwarded its
        // prepared writes into the destination's _pendingTx[txid] -
        // the saga's terminal must still reach the destination after
        // the source's split has advanced to Reject. Pre-fix the
        // shard root's recursive forward handled this; post-fix the
        // saga's flat fan-out walks GetSplitForwardTargetsAsync here
        // and reaches the destination directly.
        var h = CreateHarness(NewSplit(ShardSplitPhase.Reject));

        var targets = await h.Grain.GetSplitForwardTargetsAsync();

        Assert.That(targets, Is.EqualTo(new[] { TargetShardIndex }));
    }

    [Test]
    public async Task GetSplitForwardTargetsAsync_returns_moved_away_destinations_after_split_completes()
    {
        // After a split fully completes the coordinator clears
        // SplitInProgress, but MovedAwaySlots persists on the source.
        // A saga whose prepare straddled the split window may have its
        // terminal arrive AFTER SplitInProgress was cleared - without
        // consulting MovedAwaySlots there is no record of the
        // destination shard index and the destination's pending bucket
        // would be orphaned. GetSplitForwardTargetsAsync therefore
        // surfaces every distinct destination ever recorded so the
        // saga's resolver BFS still reaches it.
        var h = CreateHarness(splitInProgress: null);
        h.State.State.MovedAwaySlots = new Dictionary<int, int>
        {
            [0] = TargetShardIndex,
            [1] = TargetShardIndex,
            [2] = TargetShardIndex,
        };
        h.State.State.MovedAwayVirtualShardCount = VirtualShardCount;

        var targets = await h.Grain.GetSplitForwardTargetsAsync();

        Assert.That(targets, Is.EqualTo(new[] { TargetShardIndex }),
            "duplicate destination entries collapse to a single distinct target");
    }

    [Test]
    public async Task GetSplitForwardTargetsAsync_returns_every_distinct_destination_in_moved_away_slots()
    {
        // Two completed splits, two distinct destinations: both must
        // appear in the reported set so the saga's resolver BFS reaches
        // both. Returned list is sorted ascending for deterministic
        // caller iteration.
        var h = CreateHarness(splitInProgress: null);
        const int TargetA = 1;
        const int TargetB = 5;
        h.State.State.MovedAwaySlots = new Dictionary<int, int>
        {
            [0] = TargetA,
            [1] = TargetA,
            [2] = TargetB,
            [3] = TargetB,
        };
        h.State.State.MovedAwayVirtualShardCount = VirtualShardCount;

        var targets = await h.Grain.GetSplitForwardTargetsAsync();

        Assert.That(targets, Is.EqualTo(new[] { TargetA, TargetB }));
    }

    [Test]
    public async Task GetSplitForwardTargetsAsync_excludes_my_shard_index_from_moved_away_targets()
    {
        // Defensive: even if state somehow records the source's own
        // index as a moved-away destination (corruption / partial
        // recovery), the reported set must exclude it - a saga's
        // resolver BFS that re-included the source would create a
        // cycle and stall on the visited-set check, never
        // discovering any further destinations.
        var h = CreateHarness(splitInProgress: null);
        h.State.State.MovedAwaySlots = new Dictionary<int, int>
        {
            [0] = SourceShardIndex,
            [1] = TargetShardIndex,
        };
        h.State.State.MovedAwayVirtualShardCount = VirtualShardCount;

        var targets = await h.Grain.GetSplitForwardTargetsAsync();

        Assert.That(targets, Is.EqualTo(new[] { TargetShardIndex }),
            "this shard's own index is filtered out of moved-away destinations");
    }

    [Test]
    public async Task GetSplitForwardTargetsAsync_unions_split_in_progress_target_and_moved_away_destinations()
    {
        // A shard that completed one earlier split (recorded in
        // MovedAwaySlots) and now started another (recorded in
        // SplitInProgress) must report BOTH destinations so the saga's
        // resolver fan-out reaches both.
        const int PriorTarget = 3;
        var h = CreateHarness(NewSplit(ShardSplitPhase.Drain));
        h.State.State.MovedAwaySlots = new Dictionary<int, int>
        {
            [0] = PriorTarget,
        };
        h.State.State.MovedAwayVirtualShardCount = VirtualShardCount;

        var targets = await h.Grain.GetSplitForwardTargetsAsync();

        Assert.That(targets, Is.EqualTo(new[] { TargetShardIndex, PriorTarget }.OrderBy(i => i).ToArray()));
    }

    [Test]
    public async Task AppendTxTerminalAsync_does_not_forward_to_split_destinations()
    {
        // Post-fix: AppendTxTerminalAsync no longer recurses into split
        // destinations. The saga's BroadcastTerminalsAsync
        // pre-resolves the transitive closure via
        // TerminalFanOutResolver and fans the terminal out flat in
        // parallel from the saga layer, so the receiving shard root
        // performs only its own per-leaf fan-out (and the
        // resize-shadow ForwardShadowAsync for cross-tree resize) -
        // never a same-physical-tree split-destination call. This
        // test pins the bound: a shard with a recorded split must
        // NOT call AppendTxTerminalAsync on its split destination
        // when the saga drives a terminal append.
        var h = CreateHarness(NewSplit(ShardSplitPhase.BeginShadowWrite));

        var txid = Guid.NewGuid();
        await h.Grain.AppendTxTerminalAsync(txid, committed: true);

        await h.ShadowTarget.DidNotReceive().AppendTxTerminalAsync(
            Arg.Any<Guid>(), Arg.Any<bool>(), Arg.Any<IReadOnlyDictionary<string, byte[]>?>(), Arg.Any<CancellationToken>());
    }

    // ============================================================================
    // Shadow-forward closes Reject phase and post-Complete races
    // ============================================================================
    //
    // Pre-fix, ForwardLocalWriteToShadowIfNeededAsync admitted only
    // BeginShadowWrite / Drain / Swap. Two races could strand a
    // mid-saga prepared write on the source shard while the ShardMap
    // (already swapped at Swap entry) routed readers to the
    // destination:
    //
    //   (A) Swap → Reject mid-write: SetAsync passes
    //       ThrowIfRejectedForKey while phase is Swap, writes to the
    //       leaf, then the coordinator advances phase to Reject
    //       before the shadow-forward call observes it. Pre-fix the
    //       forward early-returned on the phase gate.
    //
    //   (B) Reject → Complete mid-write: same shape, but the
    //       coordinator clears SplitInProgress and populates
    //       MovedAwaySlots in the same write. Pre-fix the forward
    //       early-returned on `sip is null`.
    //
    // The tests below race-simulate both transitions by mutating the
    // persisted state from inside the leaf's SetAsync NSubstitute
    // callback - which fires between ThrowIfRejectedForKey (already
    // passed) and ForwardLocalWriteToShadowIfNeededAsync (the helper
    // under test).

    [Test]
    public async Task ForwardLocalWriteToShadowIfNeededAsync_forwards_when_phase_advances_to_Reject_mid_write()
    {
        // Race (A): SetAsync enters at phase=Swap → passes
        // ThrowIfRejectedForKey → leaf traversal begins. The leaf
        // callback mutates SplitInProgress.Phase to Reject,
        // mimicking the split coordinator advancing the state
        // machine concurrently. ForwardLocalWriteToShadowIfNeededAsync
        // must STILL forward the write so the destination shard
        // observes it before the saga's terminal arrives. Without
        // the Reject-phase admission in the forward helper, the
        // destination never sees the write and a reader routed there
        // post-swap surfaces the pre-saga value.
        var h = CreateHarness(NewSplit(ShardSplitPhase.Swap));
        h.Leaf.When(l => l.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>()))
            .Do(_ => h.State.State.SplitInProgress =
                h.State.State.SplitInProgress! with { Phase = ShardSplitPhase.Reject });

        await h.Grain.SetAsync("k", [1, 2]);

        await h.ShadowTarget.Received().MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>());
    }

    [Test]
    public async Task ForwardLocalWriteToShadowIfNeededAsync_forwards_via_SetAsync_when_phase_advances_to_Reject_mid_prepared_write()
    {
        // Race (A) + prepared context: a saga prepare write that
        // races the Swap → Reject transition must still forward via
        // target.SetAsync (NOT MergeManyAsync) so the destination
        // leaf buckets the value into its own _pendingTx[txid] and
        // the saga's terminal mark can flip it into Entries
        // atomically. Pre-fix the prepare write was stranded on the
        // source and the destination's pending bucket never received
        // the value, producing a mid-saga visibility split when the
        // reader routed to the destination via the swapped ShardMap.
        var h = CreateHarness(NewSplit(ShardSplitPhase.Swap));
        h.Leaf.When(l => l.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>()))
            .Do(_ => h.State.State.SplitInProgress =
                h.State.State.SplitInProgress! with { Phase = ShardSplitPhase.Reject });

        var txid = Guid.NewGuid();
        LatticeTransactionContext.Set(txid);
        try
        {
            using (LatticePreparedContext.BeginScope())
            {
                await h.Grain.SetAsync("k", [1, 2]);
            }
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }

        await h.ShadowTarget.Received().SetAsync("k", Arg.Any<byte[]>());
        await h.ShadowTarget.DidNotReceive().MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>());
    }

    [Test]
    public async Task ForwardLocalWriteToShadowIfNeededAsync_forwards_via_MovedAwaySlots_when_split_completes_mid_write()
    {
        // Race (B): SetAsync enters at phase=Swap → passes
        // ThrowIfRejectedForKey while MovedAwaySlots is still empty
        // → leaf traversal begins. The leaf callback simulates the
        // coordinator completing the split: clears SplitInProgress
        // and populates MovedAwaySlots + MovedAwayVirtualShardCount
        // in the same beat. ForwardLocalWriteToShadowIfNeededAsync
        // sees `sip is null` but must consult the MovedAwaySlots
        // fallback and forward to the recorded post-split owner.
        // Without the fallback the write is stranded on the source
        // while the ShardMap routes the reader to the new owner.
        var h = CreateHarness(NewSplit(ShardSplitPhase.Swap));
        h.Leaf.When(l => l.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>()))
            .Do(_ =>
            {
                h.State.State.SplitInProgress = null;
                h.State.State.MovedAwaySlots = Enumerable.Range(0, VirtualShardCount)
                    .ToDictionary(i => i, _ => TargetShardIndex);
                h.State.State.MovedAwayVirtualShardCount = VirtualShardCount;
            });

        await h.Grain.SetAsync("k", [1, 2]);

        await h.ShadowTarget.Received().MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>());
    }

    [Test]
    public async Task ForwardLocalWriteToShadowIfNeededAsync_forwards_via_SetAsync_post_complete_when_prepared()
    {
        // Race (B) + prepared context: same post-Complete race but
        // for a saga prepare write. The MovedAwaySlots fallback must
        // also route through target.SetAsync (not MergeManyAsync) so
        // prepared semantics are preserved on the destination.
        var h = CreateHarness(NewSplit(ShardSplitPhase.Swap));
        h.Leaf.When(l => l.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>()))
            .Do(_ =>
            {
                h.State.State.SplitInProgress = null;
                h.State.State.MovedAwaySlots = Enumerable.Range(0, VirtualShardCount)
                    .ToDictionary(i => i, _ => TargetShardIndex);
                h.State.State.MovedAwayVirtualShardCount = VirtualShardCount;
            });

        var txid = Guid.NewGuid();
        LatticeTransactionContext.Set(txid);
        try
        {
            using (LatticePreparedContext.BeginScope())
            {
                await h.Grain.SetAsync("k", [1, 2]);
            }
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }

        await h.ShadowTarget.Received().SetAsync("k", Arg.Any<byte[]>());
        await h.ShadowTarget.DidNotReceive().MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>());
    }

    [Test]
    public async Task ForwardLocalWriteToShadowIfNeededAsync_does_not_forward_via_MovedAwaySlots_when_slot_maps_to_self()
    {
        // Defensive: a corrupt/inconsistent state where MovedAwaySlots
        // records the source's own index as the post-split owner must
        // not produce a self-forward (which would recurse onto the
        // same activation and deadlock). The fallback gate requires
        // `newOwner != MyShardIndex` before forwarding.
        var h = CreateHarness(NewSplit(ShardSplitPhase.Swap));
        h.Leaf.When(l => l.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>()))
            .Do(_ =>
            {
                h.State.State.SplitInProgress = null;
                h.State.State.MovedAwaySlots = Enumerable.Range(0, VirtualShardCount)
                    .ToDictionary(i => i, _ => SourceShardIndex);  // self!
                h.State.State.MovedAwayVirtualShardCount = VirtualShardCount;
            });

        await h.Grain.SetAsync("k", [1, 2]);

        await h.ShadowTarget.DidNotReceive().MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>());
        await h.ShadowTarget.DidNotReceive().SetAsync(Arg.Any<string>(), Arg.Any<byte[]>());
    }

    // ============================================================================
    // Delete flavour (issue 1117) - prepared-context tombstone shadow-forward
    // installs the destination marker, mirroring the SetAsync fix (PR 1115).
    // ============================================================================

    [Test]
    public async Task DeleteAsync_under_prepared_context_installs_destination_shadow_marker()
    {
        // Regression for the DELETE flavour of the mid-saga reshard
        // atomic-visibility torn read (issue 1117; the SetAsync analogue is
        // SetAsync_under_prepared_context_installs_destination_shadow_marker
        // / PR 1115). A saga prepare-phase DELETE to a moved slot during an
        // active split must install a destination-side shadow marker for the
        // key, mirroring TreeShardSplitGrain.RetroactiveSweepPreparedMutationsAsync
        // and the write path's ForwardLocalWriteToShadowIfNeededAsync. The
        // retroactive sweep installs the marker only for sagas in flight at
        // split-begin; a delete saga that prepares later (during Drain/Swap,
        // after the sweep walked its leaf) reaches the destination only
        // through this live shadow-forward, so the marker must be installed
        // here too.
        //
        // Without the marker, the coordinator drain migrates the source's
        // pre-saga LIVE value into the destination's Entries (IsMigrated=true);
        // a reader routed to the destination after the shard-map swap -
        // observing the delete saga Committed but before its backstop
        // tombstone lands - surfaces that stale live value for this key while
        // every sibling key in the same atomic batch already shows the
        // post-saga (deleted) state: the non-atomic mixed-round batch the
        // reshard chaos fixture catches (round=N: split (pre=k, post=m)),
        // violating the SetManyAtomicAsync all-or-nothing visibility contract.
        var h = CreateHarness(NewSplit(ShardSplitPhase.Swap));

        var txid = Guid.NewGuid();
        LatticeTransactionContext.Set(txid);
        try
        {
            using (LatticePreparedContext.BeginScope())
            {
                await h.Grain.DeleteAsync("k");
            }
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }

        await h.ShadowTarget.Received().MarkSagaShadowAsync(
            txid,
            Arg.Is<IReadOnlyList<string>>(keys => keys != null && keys.Contains("k")));
    }

    [Test]
    public async Task DeleteAsync_under_prepared_context_forwards_split_shadow_via_DeleteAsync()
    {
        // The prepared tombstone must reach the destination as a DELETE so
        // the destination buckets it into _pendingTx[txid][key] (registering
        // the destination as a saga participant) and the saga's backstop
        // terminal flips it into a tombstone in the destination's Entries -
        // the delete-side mirror of the write path's target.SetAsync forward.
        var h = CreateHarness(NewSplit(ShardSplitPhase.Swap));

        var txid = Guid.NewGuid();
        LatticeTransactionContext.Set(txid);
        try
        {
            using (LatticePreparedContext.BeginScope())
            {
                await h.Grain.DeleteAsync("k");
            }
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }

        await h.ShadowTarget.Received().DeleteAsync("k");
    }

    [Test]
    public async Task DeleteAsync_outside_prepared_context_does_not_install_shadow_marker()
    {
        // Only a saga prepare can tear a cross-key atomic batch, so only the
        // prepared path forwards the delete itself and installs the marker. A
        // plain delete forwards the tombstone it left.
        var h = CreateHarness(NewSplit(ShardSplitPhase.Swap));

        await h.Grain.DeleteAsync("k");

        await h.ShadowTarget.DidNotReceive().MarkSagaShadowAsync(Arg.Any<Guid>(), Arg.Any<IReadOnlyList<string>>());
        await h.ShadowTarget.DidNotReceive().DeleteAsync(Arg.Any<string>());
    }

    /// <summary>
    /// A fold's survivor is in the shard map, so scans would show its copy of the key until the
    /// last drain (issue #6981). A delete that found nothing may repeat one whose forward failed.
    /// </summary>
    [Test]
    public async Task DeleteAsync_outside_prepared_context_forwards_the_tombstone_with_its_own_stamp_and_origin([Values] bool found)
    {
        var h = CreateHarness(NewSplit(ShardSplitPhase.Drain));
        var stamp = new HybridLogicalClock { WallClockTicks = 42, Counter = 7 };
        h.Leaf.DeleteAsync("k").Returns(Task.FromResult(found));
        h.Leaf.GetRawEntryAsync("k").Returns(Task.FromResult<LwwEntry?>(new LwwEntry("k", LwwValue<byte[]>.Tombstone(stamp) with { OriginClusterId = "site-x" })));

        await h.Grain.DeleteAsync("k");

        await h.ShadowTarget.Received(1).MergeManyAsync(
            Arg.Is<Dictionary<string, LwwValue<byte[]>>>(rows => rows.Count == 1 && rows["k"].IsTombstone && rows["k"].Timestamp == stamp && rows["k"].OriginClusterId == "site-x"),
            true);
    }

    /// <summary>
    /// A split's target is outside the shard map until the swap, so no scan reads it early and
    /// the coordinator's drains carry the tombstones. The map is read once per migration.
    /// </summary>
    [Test]
    public async Task A_delete_during_a_split_is_not_mirrored_and_one_during_a_fold_is([Values] bool fold)
    {
        var h = CreateHarness(NewSplit(ShardSplitPhase.Drain));
        var registry = StubMap(h, fold);
        var stamp = new HybridLogicalClock { WallClockTicks = 42, Counter = 7 };
        h.Leaf.DeleteAsync("k").Returns(Task.FromResult(true));
        h.Leaf.GetRawEntryAsync("k").Returns(Task.FromResult<LwwEntry?>(new LwwEntry("k", LwwValue<byte[]>.Tombstone(stamp))));
        StubRangeDelete(h, deleted: 1, stamp);

        await h.Grain.DeleteAsync("k");
        await h.Grain.DeleteRangeBoundedAsync("k", "l", null);

        await h.ShadowTarget.Received(fold ? 2 : 0).MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>());
        await registry.Received(1).GetShardMapAsync(TreeId);
    }

    /// <summary>
    /// One batch per leaf, or as many as the drain would send, with the tombstones of the range at their own stamps: not a live row,
    /// a key outside the range, or a slot the leaf reported as sealed (issue #6981).
    /// </summary>
    [Test]
    public async Task DeleteRangeAsync_mirrors_a_leafs_tombstones_to_a_folds_survivor_in_batches([Values(40, 1500)] int keys)
    {
        var h = CreateHarness(NewSplit(ShardSplitPhase.Drain));
        StubMap(h, fold: true);
        var stamp = new HybridLogicalClock { WallClockTicks = 42, Counter = 7 };
        const string sealedKey = "k3";
        var sealedSlot = ShardMap.GetVirtualSlot(sealedKey, VirtualShardCount);
        var tombstoned = Enumerable.Range(1000, keys).Select(i => $"k{i}").Where(key => ShardMap.GetVirtualSlot(key, VirtualShardCount) != sealedSlot).ToArray();
        StubRangeDelete(h, tombstoned.Length, stamp, [.. tombstoned, sealedKey], new SealedSlotDeletes
        {
            VirtualShardCount = VirtualShardCount,
            Slots = [sealedSlot],
            Deleted = [1],
        });
        var sent = new List<Dictionary<string, LwwValue<byte[]>>>();
        await h.ShadowTarget.MergeManyAsync(Arg.Do<Dictionary<string, LwwValue<byte[]>>>(sent.Add), true);

        await h.Grain.DeleteRangeBoundedAsync("k", "l", null);

        const int batch = LatticeOptions.DefaultConsolidationDrainBatchSize;
        Assert.That(sent.Select(rows => rows.Count), Is.EqualTo(tombstoned.Chunk(batch).Select(chunk => chunk.Length)));
        Assert.That(sent.SelectMany(rows => rows.Keys), Is.EquivalentTo(tombstoned));
        Assert.That(sent.SelectMany(rows => rows.Values).All(row => row.IsTombstone && row.Timestamp == stamp), Is.True);
    }

    /// <summary>
    /// A batch that is open at the delete keeps its change. The survivor can have ended it by the time the tombstone comes, so that names the batch (issue #7131).
    /// </summary>
    [Test]
    public async Task DeleteRangeAsync_tells_a_folds_survivor_which_batches_were_open_on_a_key()
    {
        var h = CreateHarness(NewSplit(ShardSplitPhase.Drain));
        StubMap(h, fold: true);
        var batch = Guid.NewGuid();
        StubRangeDelete(h, deleted: 2, new HybridLogicalClock { WallClockTicks = 42 }, ["k1", "k2"], openChanges: new() { ["k1"] = [batch] });
        Dictionary<string, Guid[]?>? told = null;
        await h.ShadowTarget.MergeManyAsync(Arg.Do<Dictionary<string, LwwValue<byte[]>>>(_ => told = CopyBatch.TakeNotes().OpenChanges), true);

        await h.Grain.DeleteRangeBoundedAsync("k", "l", null);

        Assert.That(told, Is.EquivalentTo(new Dictionary<string, Guid[]?> { ["k1"] = [batch] }));
    }

    [Test]
    public async Task A_range_delete_outside_a_migration_reads_no_leaf_a_second_time()
    {
        var h = CreateHarness();
        StubRangeDelete(h, deleted: 1, HybridLogicalClock.Zero);

        await h.Grain.DeleteRangeBoundedAsync("k", "l", null);

        await h.Leaf.DidNotReceive().GetDeltaSinceForSlotsAndNextSiblingAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>());
        await h.ShadowTarget.DidNotReceive().MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>());
    }

    /// <summary>
    /// The keys are published although the mirror failed, because the repeated delete no longer
    /// matches them. The repeat mirrors them although it deletes nothing.
    /// </summary>
    [Test]
    public async Task A_predicate_delete_whose_mirror_fails_has_published_its_keys_and_mirrors_them_when_repeated()
    {
        var observer = new RecordingMutationObserver();
        var h = CreateHarness(NewSplit(ShardSplitPhase.Drain), observer);
        StubMap(h, fold: true);
        var stamp = new HybridLogicalClock { WallClockTicks = 42, Counter = 7 };
        var predicate = LatticePredicateTranslator.Translate<Row>(r => r.n == 1);
        StubRangeDelete(h, deleted: 1, stamp);
        h.ShadowTarget.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>())
            .Returns(Task.FromException(new TimeoutException("lost")), Task.CompletedTask);

        Assert.ThrowsAsync<TimeoutException>(() => h.Grain.DeleteRangeBoundedAsync("k", "l", predicate));
        Assert.That(observer.Mutations.Single().MatchedKeys, Is.EqualTo(new[] { "k" }));

        StubRangeDelete(h, deleted: 0, stamp);
        var repeated = await h.Grain.DeleteRangeBoundedAsync("k", "l", predicate);

        Assert.That(repeated.Deleted, Is.Zero);
        await h.ShadowTarget.Received(2).MergeManyAsync(Arg.Is<Dictionary<string, LwwValue<byte[]>>>(rows => rows.ContainsKey("k")), true);
    }

    /// <summary>
    /// The mark makes the router pause. After the migration a fresh shard map names the new owner,
    /// so the router must retry at once.
    /// </summary>
    [Test]
    public void A_prepare_the_target_refuses_is_marked_only_while_the_migration_runs([Values] bool running, [Values] bool delete)
    {
        var h = CreateHarness(NewSplit(ShardSplitPhase.Drain));
        Func<Task> refuse = () =>
        {
            if (!running)
            {
                h.State.State.SplitInProgress = null;
            }

            return Task.FromException(new StaleShardRoutingException(TargetShardIndex, SourceShardIndex, 0));
        };
        h.ShadowTarget.SetAsync("k", Arg.Any<byte[]>()).Returns(_ => refuse());
        h.ShadowTarget.DeleteAsync("k").Returns(async _ =>
        {
            await refuse();
            return true;
        });
        LatticeTransactionContext.Set(Guid.NewGuid());
        try
        {
            using (LatticePreparedContext.BeginScope())
            {
                var refusal = Assert.ThrowsAsync<StaleShardRoutingException>(
                    () => delete ? h.Grain.DeleteAsync("k") : h.Grain.SetAsync("k", [1]));

                Assert.That(refusal!.IsForwardRefusal, Is.EqualTo(running));
            }
        }
        finally
        {
            LatticeTransactionContext.Set(Guid.Empty);
        }
    }

    private sealed record Row(int n);

    private static ILatticeRegistry StubMap(Harness h, bool fold)
    {
        var registry = Substitute.For<ILatticeRegistry>();
        registry.GetShardMapAsync(TreeId).Returns(ShardMap.CreateDefault(VirtualShardCount, fold ? 2 : 1));
        h.Factory.GetGrain<ILatticeRegistry>(Arg.Any<string>()).Returns(registry);
        return registry;
    }

    /// <summary>The leaf's answer to a range delete, and the rows it holds afterwards.</summary>
    private static void StubRangeDelete(
        Harness h, int deleted, HybridLogicalClock stamp, string[]? tombstones = null, SealedSlotDeletes? sealedSlots = null, Dictionary<string, Guid[]?>? openChanges = null)
    {
        tombstones ??= ["k"];
        h.Leaf.DeleteRangeAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<LatticePredicateNode?>()).Returns(new RangeDeleteResult
        {
            Deleted = deleted,
            PastRange = true,
            MatchedKeys = deleted > 0 ? tombstones : null,
            SealedSlots = sealedSlots,
        });
        h.Leaf.GetDeltaSinceForSlotsAndNextSiblingAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>()).Returns(call =>
        {
            var rows = tombstones.ToDictionary(key => key, _ => LwwValue<byte[]>.Tombstone(stamp));
            rows["k-live"] = LwwValue<byte[]>.Create([1], stamp);
            rows["m"] = LwwValue<byte[]>.Tombstone(stamp);
            var slots = call.ArgAt<int[]>(1);
            return new LeafDeltaPage
            {
                Delta = new StateDelta
                {
                    Entries = rows.Where(row => slots.Contains(ShardMap.GetVirtualSlot(row.Key, call.ArgAt<int>(2)))).ToDictionary(),
                    Version = new VersionVector(),
                    OpenChanges = openChanges,
                },
            };
        });
    }
}
