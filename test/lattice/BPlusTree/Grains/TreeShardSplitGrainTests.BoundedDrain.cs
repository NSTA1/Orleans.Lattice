using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Regression coverage for issue 1973: the split's background
/// <see cref="ShardSplitPhase.Drain"/> sweep is work-bounded and resumes from a
/// persisted <b>key</b> cursor, while the two authoritative sweeps that run once
/// the source is frozen stay deliberately atomic.
/// <para>
/// The properties pinned here are the ones the phase machine depends on: a
/// bounded pass visits at most its budget, does not advance the phase, records
/// where to resume, and a resumed sequence forwards every moved-slot entry
/// exactly once. The Swap and Complete sweeps are asserted to sweep the whole
/// chain in one turn regardless of the per-pass budget, because a partial sweep
/// there would flip routing onto a target that is not yet equal to the source.
/// </para>
/// </summary>
[TestFixture]
public class TreeShardSplitGrainBoundedDrainTests
{
    private const string TreeId = "split-bounded-tree";

    private static string Key(int index) => $"k{index:D4}";

    private sealed record Harness(
        TreeShardSplitGrain Grain,
        FakePersistentState<TreeShardSplitState> State,
        IGrainFactory Factory,
        IShardRootGrain SourceShard,
        IShardRootGrain TargetShard,
        GrainId[] LeafIds,
        List<string> MergedKeys);

    /// <summary>
    /// Builds a split coordinator that is already mid-drain over a source shard
    /// with <paramref name="leafCount"/> leaves, each holding one moved-slot
    /// entry keyed by its position. Leaf <c>i</c> owns <c>[k{i}, k{i+1})</c> and
    /// the source resolves a resume key onto the leaf that owns it.
    /// </summary>
    private static Harness CreateDrainingSplit(int leafCount, int leavesPerPass)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("split", $"{TreeId}/0"));

        var grainFactory = Substitute.For<IGrainFactory>();
        var reminderRegistry = Substitute.For<IReminderRegistry>();
        var optionsMonitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        var options = new LatticeOptions { BackgroundDrainLeavesPerPass = leavesPerPass };
        optionsMonitor.Get(Arg.Any<string>()).Returns(options);

        var registry = Substitute.For<ILatticeRegistry>();
        grainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        registry.ResolveAsync(TreeId).Returns(TreeId);
        var map = ShardMap.CreateDefault(16, 2);
        registry.GetShardMapAsync(TreeId).Returns(map);
        registry.GetEntryAsync(Arg.Any<string>()).Returns(Task.FromResult<TreeRegistryEntry?>(
            new TreeRegistryEntry { MaxLeafKeys = 128, MaxInternalChildren = 128, ShardCount = 2 }));
        // The swap commits through the fenced reassignment; admit it.
        registry.ReassignSlotsAsync(TreeId, Arg.Any<int[]>(), Arg.Any<int>(), Arg.Any<ShardMap>(), Arg.Any<string>())
            .Returns(ci => Task.FromResult<ShardMap?>((ShardMap)ci[3]));
        var optionsResolver = TestOptionsResolver.ForFactory(grainFactory, options);

        var sourceShard = Substitute.For<IShardRootGrain>();
        var targetShard = Substitute.For<IShardRootGrain>();
        grainFactory.GetGrain<IShardRootGrain>(Arg.Any<string>()).Returns(ci =>
        {
            var key = (string)ci[0];
            var idx = int.Parse(key[(key.LastIndexOf('/') + 1)..]);
            return idx == 0 ? sourceShard : targetShard;
        });

        var mergedKeys = new List<string>();
        targetShard.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), Arg.Any<bool>())
            .Returns(ci =>
            {
                mergedKeys.AddRange(((Dictionary<string, LwwValue<byte[]>>)ci[0]).Keys);
                return Task.CompletedTask;
            });

        var leafIds = new GrainId[leafCount];
        for (var i = 0; i < leafCount; i++)
            leafIds[i] = GrainId.Create("leaf", $"src-leaf-{i}");

        if (leafCount == 0)
        {
            sourceShard.GetLeftmostLeafIdAsync().Returns(Task.FromResult<GrainId?>(null));
            sourceShard.GetLeafIdForKeyAsync(Arg.Any<string?>()).Returns(Task.FromResult<GrainId?>(null));
        }
        else
        {
            sourceShard.GetLeftmostLeafIdAsync().Returns(Task.FromResult<GrainId?>(leafIds[0]));
            sourceShard.GetLeafIdForKeyAsync(null).Returns(Task.FromResult<GrainId?>(leafIds[0]));

            var wall = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc).Ticks;
            for (var i = 0; i < leafCount; i++)
            {
                var index = i;
                var leaf = LeafSubstituteCombinedCalls.CreateComposed();
                grainFactory.GetGrain<IBPlusLeafGrain>(leafIds[i]).Returns(leaf);
                leaf.Separate().GetDeltaSinceForSlotsAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>())
                    .Returns(_ => Task.FromResult(new StateDelta
                    {
                        Entries = new Dictionary<string, LwwValue<byte[]>>
                        {
                            [$"entry-{index}"] = LwwValue<byte[]>.Create(
                                [(byte)index],
                                new HybridLogicalClock { WallClockTicks = wall, Counter = index }),
                        },
                        Version = new VersionVector(),
                    }));
                leaf.GetNextSiblingAsync().Returns(Task.FromResult(
                    index + 1 < leafCount ? (GrainId?)leafIds[index + 1] : null));
                leaf.Separate().GetKeyRangeAsync().Returns(Task.FromResult(new LeafKeyRange
                {
                    LowKeyInclusive = Key(index),
                    HighKeyExclusive = index + 1 < leafCount ? Key(index + 1) : null,
                }));
                sourceShard.GetLeafIdForKeyAsync(Key(index)).Returns(Task.FromResult<GrainId?>(leafIds[index]));
            }
        }

        var state = new FakePersistentState<TreeShardSplitState>
        {
            State = new TreeShardSplitState
            {
                InProgress = true,
                Phase = ShardSplitPhase.Drain,
                OperationId = "op-1",
                SourceShardIndex = 0,
                TargetShardIndex = 1,
                MovedSlots = [1, 3, 5, 7],
                OriginalShardMap = map,
            },
        };

        grainFactory.StubResizeIdle();
        var grain = new TreeShardSplitGrain(
            context, grainFactory, reminderRegistry, optionsMonitor, optionsResolver,
            new LoggerFactory().CreateLogger<TreeShardSplitGrain>(), state);

        return new Harness(grain, state, grainFactory, sourceShard, targetShard, leafIds, mergedKeys);
    }

    [Test]
    public async Task Drain_reads_each_leaf_payload_and_chain_link_in_one_grain_call()
    {
        var h = CreateDrainingSplit(leafCount: 3, leavesPerPass: 10);

        Assert.That(await h.Grain.DrainAsync(), Is.True);

        foreach (var id in h.LeafIds)
        {
            var calls = h.Factory.GetGrain<IBPlusLeafGrain>(id).ReceivedCalls()
                .Select(c => c.GetMethodInfo().Name).ToList();
            Assert.Multiple(() =>
            {
                Assert.That(calls.Count(n => n == nameof(IBPlusLeafGrain.GetDeltaSinceForSlotsAndNextSiblingAsync)), Is.EqualTo(1),
                    "one combined call per leaf visit");
                // The test composer answers the combined call through exactly one
                // link read; a second would be the walk's own advance call.
                Assert.That(calls.Count(n => n == nameof(IBPlusLeafGrain.GetKeyRangeAndNextSiblingAsync)), Is.EqualTo(1),
                    "the walk must advance from the page's link, not a further leaf call");
            });
        }
    }

    /// <summary>
    /// Issue #7104: a write lands on the old leaf of a division after the key's older row has gone to the
    /// new one. The copy sends both rows, so the target can take the newer one or join them.
    /// </summary>
    [Test]
    public async Task Drain_sends_both_rows_when_two_leaves_hold_the_key([Values] bool firstLeafHasTheNewer)
    {
        var h = CreateDrainingSplit(leafCount: 2, leavesPerPass: 10);
        for (var i = 0; i < 2; i++)
        {
            var stamp = new HybridLogicalClock { WallClockTicks = 1_000 + (firstLeafHasTheNewer ? 1 - i : i) };
            h.Factory.GetGrain<IBPlusLeafGrain>(h.LeafIds[i]).Separate()
                .GetDeltaSinceForSlotsAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>())
                .Returns(Task.FromResult(new StateDelta
                {
                    Entries = new() { ["both"] = LwwValue<byte[]>.Create([(byte)i], stamp) },
                    Version = new VersionVector(),
                }));
        }

        List<long> sent = [];
        h.TargetShard.MergeManyAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>(), true).Returns(call =>
        {
            sent.AddRange(call.Arg<Dictionary<string, LwwValue<byte[]>>>().Values.Select(row => row.Timestamp.WallClockTicks));
            return Task.CompletedTask;
        });

        await h.Grain.DrainAsync();

        Assert.That(sent, Is.EquivalentTo(new[] { 1_000L, 1_001L }));
    }

    [Test]
    public async Task Drain_visits_at_most_the_configured_leaves_per_pass()
    {
        var h = CreateDrainingSplit(leafCount: 5, leavesPerPass: 2);

        var complete = await h.Grain.DrainAsync();

        Assert.Multiple(() =>
        {
            Assert.That(complete, Is.False, "a bounded pass must yield rather than sweep the whole source");
            Assert.That(h.MergedKeys, Is.EqualTo(new[] { "entry-0", "entry-1" }));
            Assert.That(h.State.State.Phase, Is.EqualTo(ShardSplitPhase.Drain),
                "the split must stay in Drain until the historical sweep is exhausted");
            Assert.That(h.State.State.DrainCursorKey, Is.EqualTo(Key(2)),
                "a yielded pass must persist where to resume");
        });
    }

    [Test]
    public async Task Drain_resumes_from_the_persisted_key_cursor_and_forwards_every_entry_once()
    {
        var h = CreateDrainingSplit(leafCount: 5, leavesPerPass: 2);

        bool complete;
        var passes = 0;
        do
        {
            complete = await h.Grain.DrainAsync();
            passes++;
        }
        while (!complete && passes < 10);

        Assert.Multiple(() =>
        {
            Assert.That(complete, Is.True);
            Assert.That(passes, Is.EqualTo(3), "five leaves at two per pass is 2 + 2 + 1");
            Assert.That(h.MergedKeys, Is.EqualTo(new[]
            {
                "entry-0", "entry-1", "entry-2", "entry-3", "entry-4",
            }), "every moved-slot entry must be forwarded exactly once across the resumed passes");
            Assert.That(h.State.State.Phase, Is.EqualTo(ShardSplitPhase.Swap));
            Assert.That(h.State.State.DrainCursorKey, Is.Null,
                "the cursor must clear once the sweep completes, so Swap starts a fresh sweep");
        });
    }

    [Test]
    public async Task Drain_completes_immediately_for_a_source_with_no_leaves()
    {
        var h = CreateDrainingSplit(leafCount: 0, leavesPerPass: 2);

        var complete = await h.Grain.DrainAsync();

        Assert.Multiple(() =>
        {
            Assert.That(complete, Is.True);
            Assert.That(h.State.State.Phase, Is.EqualTo(ShardSplitPhase.Swap));
            Assert.That(h.State.State.DrainCursorKey, Is.Null);
        });
    }

    /// <summary>
    /// The authoritative sweep inside Swap runs against a source whose moved
    /// slots can no longer change, and is what makes the target provably equal
    /// to the source before routing flips onto it. It must therefore sweep the
    /// whole chain in one turn no matter how small the per-pass budget is.
    /// </summary>
    [Test]
    public async Task Swap_final_drain_is_not_bounded_by_the_per_pass_budget()
    {
        var h = CreateDrainingSplit(leafCount: 5, leavesPerPass: 1);
        h.State.State.Phase = ShardSplitPhase.Swap;

        await h.Grain.SwapAsync();

        Assert.Multiple(() =>
        {
            Assert.That(h.MergedKeys, Is.EqualTo(new[]
            {
                "entry-0", "entry-1", "entry-2", "entry-3", "entry-4",
            }), "the pre-flip sweep must read the whole source in one turn");
            Assert.That(h.State.State.Phase, Is.EqualTo(ShardSplitPhase.Reject));
        });
    }

    /// <summary>
    /// Same reasoning for the post-reject sweep, which captures deletes that
    /// landed during the freeze window before the source's split record clears.
    /// </summary>
    [Test]
    public async Task Finalise_final_drain_is_not_bounded_by_the_per_pass_budget()
    {
        var h = CreateDrainingSplit(leafCount: 5, leavesPerPass: 1);
        h.State.State.Phase = ShardSplitPhase.Complete;

        await h.Grain.FinaliseAsync();

        Assert.That(h.MergedKeys, Is.EqualTo(new[]
        {
            "entry-0", "entry-1", "entry-2", "entry-3", "entry-4",
        }), "the post-reject sweep must read the whole source in one turn");
    }

    /// <summary>
    /// Regression coverage for the false-positive <see cref="LeafStateRowLostException"/>
    /// a concurrent fold/reactivation can raise mid-sweep (issue #4654 chaos finding on
    /// <c>Consolidation_under_split_pressure_write_load_and_reactivation_loses_nothing</c>).
    /// A bounded walk that lands on a leaf mid-retirement/recreation sees no durable row
    /// and no create-intent context, so the leaf's guard fails closed even though the leaf
    /// is not actually lost - it is momentarily between a retire and a re-admit that the
    /// walk's own resume will naturally re-observe. The fix retries the whole bounded pass
    /// from its original resume key (never partially, never skipping), which is safe because
    /// every entry already forwarded on the failed attempt is an idempotent LWW re-merge on
    /// retry. Without the fix this test fails by propagating
    /// <see cref="LeafStateRowLostException"/> out of <c>DrainAsync</c>.
    /// </summary>
    [Test]
    public async Task Drain_retries_the_pass_when_a_leaf_transiently_reports_its_row_lost()
    {
        var h = CreateDrainingSplit(leafCount: 3, leavesPerPass: 3);

        // Leaf 1 is mid-retirement/recreation when this pass walks it: its first
        // call fails closed with LeafStateRowLostException (no durable row, no
        // create-intent context observed by the walk), and only then - once the
        // walk's own resume re-resolves it - does the leaf answer normally.
        var flakyLeaf = h.Factory.GetGrain<IBPlusLeafGrain>(h.LeafIds[1]);
        var attempts = 0;
        flakyLeaf.Separate().GetDeltaSinceForSlotsAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>())
            .Returns(_ =>
            {
                attempts++;
                if (attempts == 1)
                {
                    throw new LeafStateRowLostException(
                        h.LeafIds[1].ToString(), TreeId,
                        "it was reached mid-retirement by a concurrent fold", null);
                }

                return Task.FromResult(new StateDelta
                {
                    Entries = new Dictionary<string, LwwValue<byte[]>>
                    {
                        ["entry-1"] = LwwValue<byte[]>.Create(
                            [1], new HybridLogicalClock { WallClockTicks = 1, Counter = 1 }),
                    },
                    Version = new VersionVector(),
                });
            });

        var complete = await h.Grain.DrainAsync();

        Assert.Multiple(() =>
        {
            Assert.That(complete, Is.True,
                "the pass must retry past the transient row-lost fault rather than fault the drain");
            Assert.That(attempts, Is.GreaterThanOrEqualTo(2),
                "the flaky leaf must have been re-walked after the first attempt failed closed");
            Assert.That(h.MergedKeys, Is.EqualTo(new[] { "entry-0", "entry-1", "entry-2" }),
                "every entry, including the retried leaf's, must be forwarded exactly once");
        });
    }

    /// <summary>
    /// Exhaustion must still fail closed: a <b>persistent</b>
    /// <see cref="LeafStateRowLostException"/> - a genuinely lost row, not a
    /// transient retire/recreate race - must surface to the caller once the
    /// bounded retry is exhausted, never be swallowed. This is the other half
    /// of the retry's safety case: the retry masks a momentary race, but it
    /// must not mask a real loss.
    /// </summary>
    [Test]
    public async Task Drain_propagates_a_persistent_row_lost_fault_after_exhausting_retries()
    {
        var h = CreateDrainingSplit(leafCount: 3, leavesPerPass: 3);

        // Leaf 1 reports a row-lost fault on every attempt: there is no point
        // at which the walk observes the leaf recover, as a genuinely lost row
        // never does.
        var deadLeaf = h.Factory.GetGrain<IBPlusLeafGrain>(h.LeafIds[1]);
        var attempts = 0;
        Func<NSubstitute.Core.CallInfo, Task<StateDelta>> alwaysReportsRowLost = _ =>
        {
            attempts++;
            throw new LeafStateRowLostException(
                h.LeafIds[1].ToString(), TreeId, "the row is genuinely gone, not momentarily retired", null);
        };
        deadLeaf.Separate().GetDeltaSinceForSlotsAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>())
            .Returns(alwaysReportsRowLost);

        Assert.That(
            () => h.Grain.DrainAsync(),
            Throws.InstanceOf<LeafStateRowLostException>(),
            "a persistent row-lost fault must surface after the bounded retry is exhausted, not be swallowed");
        Assert.That(attempts, Is.EqualTo(5), "the pass must retry exactly maxAttempts times before giving up");
    }

    /// <summary>
    /// The definition-of-done case for this grain: the chain is structurally
    /// changed between two passes. The leaf the cursor points into splits, and
    /// the resumed sweep must still forward every remaining entry rather than
    /// truncate at the old chain's shape.
    /// </summary>
    [Test]
    public async Task Drain_resumed_after_the_cursor_leaf_splits_forwards_both_halves()
    {
        var h = CreateDrainingSplit(leafCount: 3, leavesPerPass: 1);

        var first = await h.Grain.DrainAsync();
        Assert.That(first, Is.False);
        Assert.That(h.State.State.DrainCursorKey, Is.EqualTo(Key(1)));

        // Leaf 1 splits: its right half is grafted in ahead of leaf 2 and holds
        // an entry the first pass never saw.
        var rightHalf = GrainId.Create("leaf", "src-leaf-1-right");
        var rightHalfLeaf = LeafSubstituteCombinedCalls.CreateComposed();

        h.Factory.GetGrain<IBPlusLeafGrain>(rightHalf).Returns(rightHalfLeaf);
        rightHalfLeaf.Separate().GetDeltaSinceForSlotsAsync(Arg.Any<VersionVector>(), Arg.Any<int[]>(), Arg.Any<int>())
            .Returns(_ => Task.FromResult(new StateDelta
            {
                Entries = new Dictionary<string, LwwValue<byte[]>>
                {
                    ["entry-1-right"] = LwwValue<byte[]>.Create([9], default),
                },
                Version = new VersionVector(),
            }));
        rightHalfLeaf.GetNextSiblingAsync().Returns(Task.FromResult<GrainId?>(h.LeafIds[2]));
        rightHalfLeaf.Separate().GetKeyRangeAsync().Returns(Task.FromResult(new LeafKeyRange
        {
            LowKeyInclusive = "k0001m",
            HighKeyExclusive = Key(2),
        }));

        var leftHalf = h.Factory.GetGrain<IBPlusLeafGrain>(h.LeafIds[1]);
        leftHalf.GetNextSiblingAsync().Returns(Task.FromResult<GrainId?>(rightHalf));
        leftHalf.Separate().GetKeyRangeAsync().Returns(Task.FromResult(new LeafKeyRange
        {
            LowKeyInclusive = Key(1),
            HighKeyExclusive = "k0001m",
        }));

        // The shard now routes the new separator onto the right half, which is
        // what lets a pass that parks there resume onto real data instead of
        // resolving nothing and concluding the sweep is finished.
        h.SourceShard.GetLeafIdForKeyAsync("k0001m").Returns(Task.FromResult<GrainId?>(rightHalf));

        bool complete;
        var passes = 0;
        do
        {
            complete = await h.Grain.DrainAsync();
            passes++;
        }
        while (!complete && passes < 10);

        Assert.Multiple(() =>
        {
            Assert.That(complete, Is.True);
            Assert.That(h.MergedKeys, Does.Contain("entry-1-right"),
                "the half grafted in between two passes must not be skipped");
            Assert.That(h.MergedKeys, Does.Contain("entry-2"),
                "the sweep must continue past the split rather than truncate");
        });
    }
}
