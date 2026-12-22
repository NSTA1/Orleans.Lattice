using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Regression tests for issue 1971: <c>ShardRootGrain.CountAsync</c> walked its
/// whole leaf chain inside one non-reentrant call, so counting held the shard -
/// and every other request queued behind it - for the duration. It also had no
/// past-range exit at all, so a narrow range still cost a walk to the end of
/// the chain.
/// <para>
/// Counting differs from the range delete bounded by #1956 in one way that
/// dominates the design: a repeated tombstone is idempotent, but a repeated
/// count is not. A resume position that lands on an already-counted leaf
/// silently inflates the answer, so these tests assert the total is exactly
/// preserved, not merely that the walk terminates.
/// </para>
/// </summary>
[TestFixture]
public partial class ShardRootGrainCountWorkBoundTests
{
    private const string TreeId = "count-tree";
    private const string ShardKey = TreeId + "/0";

    private sealed class Harness
    {
        public required ShardRootGrain Grain { get; init; }
        public required Func<int> LeafCountCalls { get; init; }
        public required int TotalKeys { get; init; }
        public required IGrainFactory Factory { get; init; }
    }

    /// <summary>
    /// Builds a forward leaf chain where leaf <c>i</c> owns keys
    /// <c>k{i:D3}-*</c> and declares its high bound as the next leaf's first
    /// key, so a bounded walk has a real resume point to return.
    /// <para>
    /// The root is modelled as an <b>internal</b> node so a resume key is
    /// re-descended to the leaf that owns it. A leaf root would collapse every
    /// descent onto the single root leaf, which is the real shape for a
    /// one-leaf shard but would make a multi-leaf resume test meaningless.
    /// </para>
    /// </summary>
    private static Harness CreateChain(int leafCount, int keysPerLeaf, int maxLeavesPerBatch, bool emptyLeaves = false,
        bool movedOwnership = false)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("shard", ShardKey));

        var state = new FakePersistentState<ShardRootState>();
        var ids = new GrainId[leafCount];
        for (var i = 0; i < leafCount; i++)
            ids[i] = GrainId.Create("bplusleaf", $"leaf{i}");

        var rootId = GrainId.Create("bplusinternal", "root");
        state.State.RootNodeId = rootId;
        state.State.RootIsLeaf = false;
        if (movedOwnership)
        {
            state.State.MovedAwayVirtualShardCount = 16;
            state.State.MovedAwaySlots[ShardMap.GetVirtualSlot("k000-000", 16)] = 1;
        }

        var factory = Substitute.For<IGrainFactory>();
        var countCalls = 0;

        // Internal root: children are the leaves, and separator i is the first
        // key of leaf i (index 0 is always null), which is exactly what each
        // leaf declares as its exclusive high bound.
        var root = Substitute.For<IBPlusInternalGrain>();
        var separators = new string?[leafCount];
        separators[0] = null;
        for (var i = 1; i < leafCount; i++) separators[i] = $"k{i:D3}-000";
        root.GetRoutingTableAsync().Returns(Task.FromResult(new RoutingTableSnapshot
        {
            SeparatorKeys = separators,
            ChildIds = ids,
            ChildrenAreLeaves = true,
        }));
        root.GetLeftmostChildAsync().Returns(Task.FromResult(ids[0]));
        root.GetLeftmostChildWithMetadataAsync().Returns(Task.FromResult((ids[0], true)));
        factory.GetGrain<IBPlusInternalGrain>(rootId).Returns(root);

        for (var i = 0; i < leafCount; i++)
        {
            var index = i;
            var leaf = LeafSubstituteCombinedCalls.CreateComposed();
            var keys = new List<string>();
            for (var j = 0; j < keysPerLeaf; j++)
                keys.Add($"k{index:D3}-{j:D3}");

            leaf.CountAsync(Arg.Any<string?>(), Arg.Any<string?>())
                .Returns(call =>
                {
                    Interlocked.Increment(ref countCalls);
                    if (emptyLeaves) return Task.FromResult(0);
                    var lo = call.ArgAt<string?>(0);
                    var hi = call.ArgAt<string?>(1);
                    return Task.FromResult(keys.Count(k =>
                        (lo is null || string.CompareOrdinal(k, lo) >= 0)
                        && (hi is null || string.CompareOrdinal(k, hi) < 0)));
                });
            leaf.CountAsync().Returns(_ =>
            {
                Interlocked.Increment(ref countCalls);
                return Task.FromResult(emptyLeaves ? 0 : keys.Count);
            });
            leaf.GetKeysAsync(Arg.Any<string?>(), Arg.Any<string?>())
                .Returns(call =>
                {
                    var lo = call.ArgAt<string?>(0);
                    var hi = call.ArgAt<string?>(1);
                    return Task.FromResult(emptyLeaves
                        ? new List<string>()
                        : keys.Where(k =>
                            (lo is null || string.CompareOrdinal(k, lo) >= 0)
                            && (hi is null || string.CompareOrdinal(k, hi) < 0)).ToList());
                });

            var high = index + 1 < leafCount ? $"k{index + 1:D3}-000" : null;
            leaf.Separate().GetKeyRangeAsync().Returns(Task.FromResult(new LeafKeyRange
            {
                LowKeyInclusive = $"k{index:D3}-000",
                HighKeyExclusive = high,
            }));

            var next = index + 1 < leafCount ? (GrainId?)ids[index + 1] : null;
            leaf.GetNextSiblingAsync().Returns(Task.FromResult(next));
            leaf.GetPrevSiblingAsync().Returns(Task.FromResult((GrainId?)null));
            factory.GetGrain<IBPlusLeafGrain>(ids[index]).Returns(leaf);
        }

        var optionsResolver = TestOptionsResolver.Create(
            baseOptions: new LatticeOptions
            {
                MaxLeavesPerScanPage = maxLeavesPerBatch,
                MaxScanPageDuration = TimeSpan.Zero,
            },
            shardCount: 1,
            factory: factory);

        return new Harness
        {
            Grain = new ShardRootGrain(context, state, factory, optionsResolver,
                Microsoft.Extensions.Logging.Abstractions.NullLogger<ShardRootGrain>.Instance,
                TestMutationObservers.NoObservers()),
            LeafCountCalls = () => Volatile.Read(ref countCalls),
            TotalKeys = leafCount * keysPerLeaf,
            Factory = factory,
        };
    }

    [Test]
    public async Task A_bounded_batch_stops_after_its_leaf_budget_and_reports_a_resume_key()
    {
        var h = CreateChain(leafCount: 40, keysPerLeaf: 2, maxLeavesPerBatch: 4);

        var page = await h.Grain.CountBoundedAsync(null, null);

        Assert.Multiple(() =>
        {
            Assert.That(h.LeafCountCalls(), Is.LessThanOrEqualTo(5),
                "the walk must stop once the leaf budget is spent, instead of "
                + "holding the non-reentrant shard for the whole chain");
            Assert.That(page.ResumeFromInclusive, Is.Not.Null,
                "a batch that stopped early must hand back a resume position, "
                + "otherwise the caller would treat a partial count as the answer");
            Assert.That(page.Count, Is.LessThan(h.TotalKeys),
                "precondition: the batch really did stop short of the whole chain");
        });
    }

    /// <summary>
    /// The property that matters most. Driving the bounded protocol to
    /// completion must produce exactly the same total as the unbounded walk -
    /// no leaf counted twice at a resume boundary, and none skipped.
    /// </summary>
    [Test]
    public async Task Driving_the_bounded_walk_to_completion_counts_every_key_exactly_once()
    {
        var h = CreateChain(leafCount: 40, keysPerLeaf: 2, maxLeavesPerBatch: 4);

        var total = 0;
        string? cursor = null;
        var batches = 0;
        while (true)
        {
            var page = await h.Grain.CountBoundedAsync(cursor, null);
            total += page.Count;
            batches++;
            Assert.That(batches, Is.LessThan(100), "the resumed walk must terminate");
            if (page.ResumeFromInclusive is not { } next) break;
            cursor = next;
        }

        Assert.Multiple(() =>
        {
            Assert.That(total, Is.EqualTo(h.TotalKeys),
                "a resumed count must equal the unbounded count exactly - a resume "
                + "position landing on an already-counted leaf would inflate it");
            Assert.That(batches, Is.GreaterThan(1),
                "precondition: the walk really was split into multiple batches");
        });
    }

    /// <summary>
    /// The wire-compatible wrapper must behave exactly as it always did for a
    /// caller that has not adopted the bounded protocol.
    /// </summary>
    [Test]
    public async Task The_unbounded_wrapper_still_returns_the_whole_count()
    {
        var h = CreateChain(leafCount: 40, keysPerLeaf: 2, maxLeavesPerBatch: 4);

        Assert.That(await h.Grain.CountAsync(null, null), Is.EqualTo(h.TotalKeys));
    }

    /// <summary>
    /// A single-leaf shard must never hand back a resume key. It has no next
    /// sibling to resume into, so a resume position would re-descend to the
    /// same leaf and count it again forever - the failure mode that makes
    /// counting stricter than the idempotent range delete.
    /// </summary>
    [Test]
    public async Task A_single_leaf_shard_never_reports_a_resume_key()
    {
        var h = CreateChain(leafCount: 1, keysPerLeaf: 2, maxLeavesPerBatch: 1);

        var page = await h.Grain.CountBoundedAsync(null, null);

        Assert.Multiple(() =>
        {
            Assert.That(page.ResumeFromInclusive, Is.Null);
            Assert.That(page.Count, Is.EqualTo(h.TotalKeys));
        });
    }

    /// <summary>
    /// Issue 1971's cheap win: a narrow range must stop once the walk is past
    /// its upper bound, rather than walking to the end of the shard's chain.
    /// </summary>
    [Test]
    public async Task A_narrow_range_stops_once_the_walk_is_past_it()
    {
        var h = CreateChain(leafCount: 40, keysPerLeaf: 2, maxLeavesPerBatch: 1000);

        var count = await h.Grain.CountAsync("k000-000", "k002-000");

        Assert.Multiple(() =>
        {
            Assert.That(count, Is.EqualTo(4), "leaves 0 and 1, two keys each");
            Assert.That(h.LeafCountCalls(), Is.LessThan(10),
                "a narrow range must not cost a walk to the end of a 40-leaf "
                + "chain; before the past-range exit this visited all 40");
        });
    }

    // --- AnyAsync (issue 1971) ---

    /// <summary>
    /// The bound only engages on an empty or fully-tombstoned shard, which is
    /// exactly the case that used to walk the whole chain in one call.
    /// </summary>
    [Test]
    public async Task An_empty_shard_probe_stops_within_its_budget_and_reports_a_resume_key()
    {
        var h = CreateChain(leafCount: 40, keysPerLeaf: 2, maxLeavesPerBatch: 4, emptyLeaves: true);

        var page = await h.Grain.AnyBoundedAsync(null);

        Assert.Multiple(() =>
        {
            Assert.That(page.Found, Is.False);
            Assert.That(page.ResumeFromInclusive, Is.Not.Null,
                "a bounded batch that found nothing must be distinguishable from "
                + "a genuinely empty shard, otherwise a populated shard reads as empty");
            Assert.That(h.LeafCountCalls(), Is.LessThanOrEqualTo(5));
        });
    }

    [Test]
    public async Task Driving_the_bounded_probe_over_an_empty_shard_reports_empty()
    {
        var h = CreateChain(leafCount: 40, keysPerLeaf: 2, maxLeavesPerBatch: 4, emptyLeaves: true);

        Assert.That(await h.Grain.AnyAsync(), Is.False);
    }

    [Test]
    public async Task A_probe_that_would_stop_on_a_dividing_leaf_finds_the_keys_it_moved_to_its_sibling()
    {
        // Leaf 1 has moved its keys to a sibling and not narrowed its range yet (#6968).
        var h = CreateChain(leafCount: 4, keysPerLeaf: 2, maxLeavesPerBatch: 2, emptyLeaves: true);
        var siblingId = GrainId.Create("bplusleaf", "leaf1-right");
        var sibling = LeafSubstituteCombinedCalls.CreateComposed();
        sibling.CountAsync(null, null).Returns(1);
        sibling.GetNextSiblingAsync().Returns(GrainId.Create("bplusleaf", "leaf2"));
        sibling.Separate().GetKeyRangeAsync().Returns(new LeafKeyRange
        {
            LowKeyInclusive = "k001-001",
            HighKeyExclusive = "k002-000",
        });
        h.Factory.GetGrain<IBPlusLeafGrain>(siblingId).Returns(sibling);
        h.Factory.GetGrain<IBPlusLeafGrain>(GrainId.Create("bplusleaf", "leaf1")).GetNextSiblingAsync().Returns(siblingId);

        Assert.That(await h.Grain.AnyAsync(), Is.True);
    }

    [Test]
    public async Task A_populated_shard_short_circuits_without_a_resume_key()
    {
        var h = CreateChain(leafCount: 40, keysPerLeaf: 2, maxLeavesPerBatch: 4);

        var page = await h.Grain.AnyBoundedAsync(null);

        Assert.Multiple(() =>
        {
            Assert.That(page.Found, Is.True);
            Assert.That(page.ResumeFromInclusive, Is.Null, "the walk is over once a key is found");
            Assert.That(h.LeafCountCalls(), Is.EqualTo(1), "a populated shard must cost one leaf call");
        });
    }

    // --- CountWithMovedAwayAsync / CountForSlotsAsync (issue 1971) ---

    [Test]
    public async Task Driving_the_bounded_moved_away_count_matches_the_whole_chain()
    {
        var h = CreateChain(leafCount: 40, keysPerLeaf: 2, maxLeavesPerBatch: 4);

        var result = await h.Grain.CountWithMovedAwayAsync();

        Assert.That(result.Count, Is.EqualTo(h.TotalKeys),
            "summing the bounded batches must equal the unbounded walk exactly");
    }

    [Test]
    public async Task Driving_the_bounded_per_slot_count_matches_the_whole_chain()
    {
        var h = CreateChain(leafCount: 40, keysPerLeaf: 2, maxLeavesPerBatch: 4);

        // Every slot owned, so the per-slot filter keeps every key and the
        // total must match the plain count.
        var allSlots = Enumerable.Range(0, 1024).ToArray();
        var count = await h.Grain.CountForSlotsAsync(allSlots, 1024, null, null);

        Assert.That(count, Is.EqualTo(h.TotalKeys));
    }

    [Test]
    public async Task A_bounded_per_slot_batch_stops_within_its_budget()
    {
        var h = CreateChain(leafCount: 40, keysPerLeaf: 2, maxLeavesPerBatch: 4);
        var allSlots = Enumerable.Range(0, 1024).ToArray();

        var page = await h.Grain.CountForSlotsBoundedAsync(allSlots, 1024, null, null);

        Assert.Multiple(() =>
        {
            Assert.That(page.ResumeFromInclusive, Is.Not.Null);
            Assert.That(page.Count, Is.LessThan(h.TotalKeys));
        });
    }
}
