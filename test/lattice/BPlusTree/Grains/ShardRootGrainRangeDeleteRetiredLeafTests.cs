using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #5182: a bounded range-delete walk that reaches a leaf empty-leaf
/// reclaim has retired must re-route to the leaf that now owns the range and
/// carry on, rather than abort on the stale route. A route that stays retired
/// with no owner to re-route to must still fail loudly, after a bounded number
/// of attempts.
/// <para>
/// The leaves are a live model of an <c>A -&gt; B -&gt; C</c> chain under one
/// internal root: a range delete tombstones the model's live keys and counts
/// every tombstone it writes, so "each key deleted exactly once" and "no key
/// outside the range touched" are measured on the model rather than inferred
/// from call counts.
/// </para>
/// </summary>
[TestFixture]
public sealed class ShardRootGrainRangeDeleteRetiredLeafTests
{
    private const string TreeId = "range-delete-retired-tree";
    private const string ShardKey = TreeId + "/0";

    private sealed class LeafModel
    {
        public string? Low { get; set; }
        public string? High { get; set; }
        public GrainId? Prev { get; set; }
        public GrainId? Next { get; set; }
        public bool Retired { get; set; }
        public SortedSet<string> Live { get; } = new(StringComparer.Ordinal);
    }

    private sealed class Harness
    {
        public ShardRootGrain Grain { get; set; } = null!;
        public required GrainId LeafA { get; init; }
        public required GrainId LeafB { get; init; }
        public required GrainId LeafC { get; init; }
        public required Dictionary<GrainId, LeafModel> Model { get; init; }
        public required Dictionary<GrainId, IBPlusLeafGrain> Leaves { get; init; }
        public required List<GrainId> ChildIds { get; init; }
        public required List<string?> Separators { get; init; }
        public Dictionary<string, int> Tombstones { get; } = new(StringComparer.Ordinal);

        /// <summary>Runs once, after leaf A's first range-delete step, before the walk takes its next hop.</summary>
        public Action? AfterFirstStepOnA { get; set; }

        public IBPlusLeafGrain B => Leaves[LeafB];

        /// <summary>
        /// Applies the committed half of a fold of B into A: A widens onto B's
        /// range and points past it, C points back at A, and B is latched
        /// retired. Routing is retired too unless <paramref name="retireRouting"/>
        /// is false, which models a fold whose routing retirement failed.
        /// </summary>
        public void FoldBIntoA(bool retireRouting)
        {
            Model[LeafA].High = Model[LeafB].High;
            Model[LeafA].Next = LeafC;
            Model[LeafC].Prev = LeafA;
            Model[LeafB].Retired = true;
            if (retireRouting)
            {
                var index = ChildIds.IndexOf(LeafB);
                ChildIds.RemoveAt(index);
                Separators.RemoveAt(index);
            }
        }
    }

    private static Harness CreateHarness()
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("shard", ShardKey));

        var rootId = GrainId.Create("internal", "range-delete-root");
        var leafA = GrainId.Create("leaf", "range-delete-leaf-a");
        var leafB = GrainId.Create("leaf", "range-delete-leaf-b");
        var leafC = GrainId.Create("leaf", "range-delete-leaf-c");

        var state = new FakePersistentState<ShardRootState>();
        state.State.RootNodeId = rootId;
        state.State.RootIsLeaf = false;

        var model = new Dictionary<GrainId, LeafModel>
        {
            [leafA] = new() { Low = null, High = "b", Prev = null, Next = leafB },
            [leafB] = new() { Low = "b", High = "c", Prev = leafA, Next = leafC },
            [leafC] = new() { Low = "c", High = null, Prev = leafB, Next = null },
        };
        model[leafA].Live.Add("a1");
        model[leafC].Live.Add("c1");
        model[leafC].Live.Add("d1");

        var harness = new Harness
        {
            LeafA = leafA,
            LeafB = leafB,
            LeafC = leafC,
            Model = model,
            Leaves = [],
            ChildIds = [leafA, leafB, leafC],
            Separators = [null, "b", "c"],
        };

        var factory = Substitute.For<IGrainFactory>();
        var root = Substitute.For<IBPlusInternalGrain>();
        root.GetRoutingTableAsync().Returns(_ => Task.FromResult(new RoutingTableSnapshot
        {
            SeparatorKeys = [.. harness.Separators],
            ChildIds = [.. harness.ChildIds],
            ChildrenAreLeaves = true,
        }));
        factory.GetGrain<IBPlusInternalGrain>(Arg.Any<GrainId>()).Returns(root);

        foreach (var id in new[] { leafA, leafB, leafC })
        {
            var self = id;
            var leaf = Substitute.For<IBPlusLeafGrain>();
            leaf.DeleteRangeAndNextSiblingAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<LatticePredicateNode?>())
                .Returns(call =>
                {
                    var m = model[self];
                    if (m.Retired)
                        throw new LeafRetiredException(self.ToString());

                    var start = call.ArgAt<string>(0);
                    var end = call.ArgAt<string>(1);
                    var doomed = m.Live
                        .Where(k => string.CompareOrdinal(k, start) >= 0 && string.CompareOrdinal(k, end) < 0)
                        .ToList();
                    foreach (var key in doomed)
                    {
                        m.Live.Remove(key);
                        harness.Tombstones[key] = harness.Tombstones.GetValueOrDefault(key) + 1;
                    }

                    var page = new LeafRangeDeletePage
                    {
                        Result = new RangeDeleteResult
                        {
                            Deleted = doomed.Count,
                            PastRange = m.High is { } high && string.CompareOrdinal(high, end) >= 0,
                        },
                        KeyRange = new LeafKeyRange { LowKeyInclusive = m.Low, HighKeyExclusive = m.High },
                        NextSibling = m.Next,
                    };

                    if (self == leafA && harness.AfterFirstStepOnA is { } hook)
                    {
                        harness.AfterFirstStepOnA = null;
                        hook();
                    }

                    return Task.FromResult(page);
                });
            leaf.GetKeyRangeAndPrevSiblingAsync().Returns(_ => Task.FromResult(new LeafPrevChainLink
            {
                KeyRange = new LeafKeyRange { LowKeyInclusive = model[self].Low, HighKeyExclusive = model[self].High },
                PrevSibling = model[self].Prev,
            }));
            leaf.GetKeyRangeAndNextSiblingAsync().Returns(_ => Task.FromResult(new LeafChainLink
            {
                KeyRange = new LeafKeyRange { LowKeyInclusive = model[self].Low, HighKeyExclusive = model[self].High },
                NextSibling = model[self].Next,
            }));
            harness.Leaves[id] = leaf;
        }

        factory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(ci => harness.Leaves[ci.Arg<GrainId>()]);

        harness.Grain = new ShardRootGrain(
            context,
            state,
            factory,
            TestOptionsResolver.Create(
                baseOptions: new LatticeOptions { MaxLeavesPerScanPage = 1000, MaxScanPageDuration = TimeSpan.Zero },
                shardCount: 1,
                factory: factory),
            NullLogger<ShardRootGrain>.Instance,
            TestMutationObservers.NoObservers());
        return harness;
    }

    private static void AssertDeletedExactlyOnce(Harness h, string[] inRange, string[] outOfRange)
    {
        Assert.Multiple(() =>
        {
            foreach (var key in inRange)
                Assert.That(h.Tombstones.GetValueOrDefault(key), Is.EqualTo(1), $"'{key}' is in range and must be tombstoned exactly once");
            foreach (var key in outOfRange)
                Assert.That(h.Tombstones.ContainsKey(key), Is.False, $"'{key}' is outside the range and must not be touched");
        });
    }

    [Test]
    public async Task DeleteRangeBounded_reclaim_folds_next_sibling_between_steps_walk_reroutes_and_deletes_whole_range()
    {
        // The walk reads A's page (which still names B as its successor), and the
        // fold of B into A commits before the walk hops on to B.
        var h = CreateHarness();
        h.AfterFirstStepOnA = () => h.FoldBIntoA(retireRouting: true);

        var page = await h.Grain.DeleteRangeBoundedAsync("a", "d", null);

        Assert.Multiple(() =>
        {
            Assert.That(page.ResumeFromInclusive, Is.Null, "the walk must complete rather than abort on the retired leaf");
            Assert.That(page.Deleted, Is.EqualTo(2));
        });
        AssertDeletedExactlyOnce(h, inRange: ["a1", "c1"], outOfRange: ["d1"]);
    }

    [Test]
    public async Task DeleteRangeBounded_route_still_naming_retired_leaf_reroutes_to_predecessor_that_absorbed_its_range()
    {
        // A fold committed past its compare-and-swap but its routing retirement
        // failed: descent on B's old range still lands on B, while A already
        // declares that range and points past B.
        var h = CreateHarness();
        h.FoldBIntoA(retireRouting: false);

        var page = await h.Grain.DeleteRangeBoundedAsync("b", "d", null);

        Assert.Multiple(() =>
        {
            Assert.That(page.ResumeFromInclusive, Is.Null);
            Assert.That(page.Deleted, Is.EqualTo(1));
        });
        AssertDeletedExactlyOnce(h, inRange: ["c1"], outOfRange: ["a1", "d1"]);
    }

    [Test]
    public async Task DeleteRangeBounded_retired_leaf_with_no_owner_to_reroute_to_fails_loudly_after_bounded_attempts()
    {
        // B is latched retired but no predecessor declares its range: there is
        // nowhere correct to re-route to, so the walk must surface the refusal
        // rather than skip B's range or spin.
        var h = CreateHarness();
        h.Model[h.LeafB].Retired = true;

        Assert.That(
            async () => await h.Grain.DeleteRangeBoundedAsync("b", "d", null),
            Throws.InstanceOf<LeafRetiredException>());

        var attempts = h.B.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(IBPlusLeafGrain.DeleteRangeAndNextSiblingAsync));
        Assert.That(attempts, Is.InRange(2, 8), "the re-route must be retried, and bounded");
        AssertDeletedExactlyOnce(h, inRange: [], outOfRange: ["a1", "c1", "d1"]);
    }
}
