using System.Diagnostics.Metrics;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Storage;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// End-to-end detectors for the tree range-delete fence (epic #5605, member 2;
/// design note section 2, "Range delete: fenced at the tree") on a live cluster with
/// the append-fence gate open: a range delete opens an intent before any shard
/// appends, every shard's walk is stamped with the tree's one generation, and the
/// close re-claims it once per WAL partition and records its heads in every shard's
/// marker; a rejected walk re-stamps only under its own intent (rule 3), and
/// otherwise goes on unstamped, so the delete always completes with its 10.2.0
/// result. Runs with the range-delete window and without it (#6941): the second is the
/// marker shape v10.6.0 writes, and a leaf must see the same thing in both.
/// </summary>
[TestFixture(true)]
[TestFixture(false)]
[Category("Integration")]
public sealed class TreeRangeDeleteFenceIntegrationTests(bool window)
{
    private ClusterFixture _fixture = null!;
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        _fixture = new ClusterFixture { NoRangeDeleteWindow = !window };
        await _fixture.InitializeAsync();
        _cluster = _fixture.Cluster;
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown() => await _fixture.DisposeAsync();

    private IServiceProvider SiloServices => (_cluster.Primary as InProcessSiloHandle)?.SiloHost?.Services ?? throw new InvalidOperationException("The primary silo is not an in-process silo.");

    private IGrainStorage Storage => SiloServices.GetRequiredKeyedService<IGrainStorage>(LatticeOptions.StorageProviderName);

    private const int Shards = 2;

    private async Task<ILattice> NewTreeAsync(string name)
    {
        var registry = _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(name, new TreeRegistryEntry
        {
            MaxLeafKeys = 1024,
            MaxInternalChildren = 16,
            ShardCount = Shards,
        });
        var tree = _cluster.Client.GetGrain<ILattice>(name);
        for (var c = 'a'; c <= 'z'; c++)
        {
            await tree.SetAsync(c.ToString(), Encoding.UTF8.GetBytes("v"));
        }

        return tree;
    }

    private Task<int> PartitionsAsync(string name) =>
        SiloServices.GetRequiredService<LatticeOptionsResolver>().GetWalPartitionsAsync(name).AsTask();

    private static MeterListener ListenUnstamped(string tree, string source, Action onMeasured) =>
        MeterListening.StartForInstrument(
            LatticeMetrics.WalAppendFenceUnstampedAppends,
            l => l.SetMeasurementEventCallback<long>((_, _, tags, _) =>
            {
                var treeMatches = false;
                var sourceMatches = false;
                foreach (var tag in tags)
                {
                    treeMatches |= tag.Key == LatticeMetrics.TagTree && Equals(tag.Value, tree);
                    sourceMatches |= tag.Key == LatticeMetrics.TagUnstampedSource && Equals(tag.Value, source);
                }

                if (treeMatches && sourceMatches)
                {
                    onMeasured();
                }
            }));

    [Test]
    public async Task A_range_delete_is_fenced_at_the_tree_and_closes_every_shard_marker_with_its_heads()
    {
        const string Name = "rd-fence-close";
        var tree = await NewTreeAsync(Name);
        var unfenced = 0;
        using var listener = ListenUnstamped(Name, "range_delete_unfenced", () => Interlocked.Increment(ref unfenced));

        var deleted = await tree.DeleteRangeAsync("c", "x");
        await _cluster.WaitForRangeDeleteClosesAsync(Storage, Name);

        var partitions = await PartitionsAsync(Name);
        Assert.Multiple(() =>
        {
            Assert.That(deleted, Is.EqualTo(21), "the delete returns its 10.2.0 result");
            Assert.That(unfenced, Is.Zero, "every shard's walk was stamped: none appended unstamped");
        });

        for (var shard = 0; shard < Shards; shard++)
        {
            var stored = (await HandOffMarkerRows.ReadShardAsync(Storage, Name, shard)).State ?? throw new InvalidOperationException("The row read returned no state.");
            var marker = await _cluster.ReadRefinedShardMarkerAsync(Storage, Name, shard);
            var close = marker.Closes.Single(c => c.Token.StartsWith("rd:", StringComparison.Ordinal));
            Assert.Multiple(() =>
            {
                Assert.That(stored.Open.Values.Count(r => r.LowInclusive is null && r.HighExclusive is null), Is.EqualTo(window ? 1 : 0),
                    $"shard {shard} holds the window's one token over the whole key range, or none");
                Assert.That(stored.Closes.Count(c => c.Token.StartsWith("rd:", StringComparison.Ordinal)), Is.EqualTo(window ? 0 : 1),
                    $"shard {shard}'s own row records the close only without a window");
                Assert.That(marker.Open, Is.Empty, $"shard {shard}'s marker is closed");
                Assert.That(close.LowInclusive, Is.EqualTo("c"));
                Assert.That(close.HighExclusive, Is.EqualTo("x"));
                Assert.That(close.Heads, Has.Length.EqualTo(partitions), "one re-claim per partition, valid for every shard");
            });
        }

        for (var partition = 0; partition < partitions; partition++)
        {
            var generation = await RoutingGenerationSlots.ReadAsync(Storage, Name, partition, WalRoutingInitiator.TreeRangeDelete);
            Assert.That(generation.Generation, Is.EqualTo(2),
                $"partition {partition} holds the re-claimed generation 2: the intent handed out 1 and its close re-claimed above it, once");
        }

        Assert.That(await tree.CountAsync(), Is.EqualTo(5));
    }

    [Test]
    public async Task Sequential_range_deletes_leave_every_marker_closed_over_its_own_range()
    {
        // #6940: a delete returns before its intent closes, and the fence closes it on its
        // own timer, with no reminder tick. How many deletes share a close depends on how
        // fast they follow each other, so the unit fixture asserts that on a manual clock.
        const string Name = "rd-fence-coalesced";
        const int Deletes = 6;
        var tree = await NewTreeAsync(Name);

        for (var i = 0; i < Deletes; i++)
        {
            var start = (char)('c' + i);
            Assert.That(await tree.DeleteRangeAsync(start.ToString(), ((char)(start + 1)).ToString()), Is.EqualTo(1));
        }

        await _cluster.WaitForRangeDeleteClosesAsync(Storage, Name);

        for (var shard = 0; shard < Shards; shard++)
        {
            var marker = await _cluster.ReadRefinedShardMarkerAsync(Storage, Name, shard);
            Assert.Multiple(() =>
            {
                Assert.That(marker.Open, Is.Empty, $"shard {shard}'s marker is closed");
                Assert.That(marker.Closes.Count(c => c.Token.StartsWith("rd:", StringComparison.Ordinal)), Is.EqualTo(Deletes),
                    $"shard {shard} records every delete's close over its own range");
            });
        }

        var generation = await RoutingGenerationSlots.ReadAsync(Storage, Name, 0, WalRoutingInitiator.TreeRangeDelete);
        Assert.That(generation.Generation, Is.GreaterThanOrEqualTo(2), "a close re-claimed above the generation the deletes were handed");
        Assert.That(await tree.CountAsync(), Is.EqualTo(26 - Deletes));
    }

    [Test]
    public async Task A_leaf_asking_its_shard_root_is_held_by_an_open_delete_it_overlaps_and_by_no_other()
    {
        const string Name = "rd-fence-leaf-view";
        await NewTreeAsync(Name);
        var fence = _cluster.Client.GetGrain<ITreeRangeDeleteFenceGrain>(Name);
        var shard = _cluster.Client.GetGrain<IShardRootGrain>($"{Name}/0");
        var leaf = await shard.GetLeftmostLeafIdAsync() ?? throw new InvalidOperationException("The shard has no leaf.");
        var intent = Guid.NewGuid();
        await fence.OpenIntentAsync(intent, "c", "f", DateTime.UtcNow.AddMinutes(5).Ticks, [0, 1]);

        var overlapping = await shard.GetLiveAdvanceViewAsync(leaf, "e", "h");
        var disjoint = await shard.GetLiveAdvanceViewAsync(leaf, "f", "h");
        await fence.CloseIntentAsync(intent);
        var closed = await shard.GetLiveAdvanceViewAsync(leaf, "e", "h");
        var unaffected = await shard.GetLiveAdvanceViewAsync(leaf, "f", "h");

        Assert.Multiple(() =>
        {
            Assert.That(overlapping.HeldOpen, Is.True);
            Assert.That(disjoint.HeldOpen, Is.False);
            Assert.That(closed.HeldOpen, Is.False);
            Assert.That(closed.CloseHeads, Is.Not.Null, "an overlapping leaf re-arms by replaying to the close's heads");
            Assert.That(unaffected.CloseHeads, Is.Null, "a disjoint one owes no replay");
        });
    }

    [Test]
    public async Task A_walk_whose_own_intent_closed_goes_on_unstamped_even_while_another_intent_is_open()
    {
        // Rule 3 (revision 6, B1): another open intent's marker does not hold a leaf
        // that overlaps this walk's range but not its own, so re-stamping under it
        // would let that leaf pass the record. Only the walk's own intent may re-stamp.
        const string Name = "rd-fence-own-intent";
        await NewTreeAsync(Name);
        var fence = _cluster.Client.GetGrain<ITreeRangeDeleteFenceGrain>(Name);
        var deadline = DateTime.UtcNow.AddMinutes(5).Ticks;
        var own = Guid.NewGuid();
        var other = Guid.NewGuid();
        var handedOut = await fence.OpenIntentAsync(own, "a", "z", deadline, [0, 1]);
        await fence.OpenIntentAsync(other, "y", "z", deadline, [0, 1]);
        await fence.CloseIntentAsync(own);
        var pastIntent = 0;
        using var listener = ListenUnstamped(Name, "range_delete_past_intent", () => Interlocked.Increment(ref pastIntent));

        var deleted = 0;
        for (var shard = 0; shard < Shards; shard++)
        {
            var page = await _cluster.Client.GetGrain<IShardRootGrain>($"{Name}/{shard}")
                .DeleteRangeBoundedStampedAsync("a", "m", null, new RangeDeleteFenceTicket(own, handedOut));
            deleted += page.Deleted;
        }

        Assert.Multiple(() =>
        {
            Assert.That(deleted, Is.EqualTo(12), "the walk completes as 10.2.0 would");
            Assert.That(pastIntent, Is.GreaterThan(0),
                "a walk whose own intent closed must append unstamped, never re-stamp under another open intent");
        });
        await fence.CloseIntentAsync(other);
    }

    [Test]
    public async Task A_walk_rejected_while_its_own_intent_is_open_re_stamps_with_the_current_generation()
    {
        const string Name = "rd-fence-restamp";
        var tree = await NewTreeAsync(Name);
        var fence = _cluster.Client.GetGrain<ITreeRangeDeleteFenceGrain>(Name);
        var deadline = DateTime.UtcNow.AddMinutes(5).Ticks;
        var own = Guid.NewGuid();
        var other = Guid.NewGuid();
        var handedOut = await fence.OpenIntentAsync(own, "a", "z", deadline, [0, 1]);
        await fence.OpenIntentAsync(other, "a", "z", deadline, [0, 1]);
        await fence.CloseIntentAsync(other);
        var current = await fence.GetOpenIntentGenerationAsync(own);
        var pastIntent = 0;
        var unfenced = 0;
        using var past = ListenUnstamped(Name, "range_delete_past_intent", () => Interlocked.Increment(ref pastIntent));
        using var plain = ListenUnstamped(Name, "range_delete_unfenced", () => Interlocked.Increment(ref unfenced));

        var deleted = 0;
        for (var shard = 0; shard < Shards; shard++)
        {
            var page = await _cluster.Client.GetGrain<IShardRootGrain>($"{Name}/{shard}")
                .DeleteRangeBoundedStampedAsync("a", "e", null, new RangeDeleteFenceTicket(own, handedOut));
            deleted += page.Deleted;
        }

        await fence.CloseIntentAsync(own);
        Assert.Multiple(() =>
        {
            Assert.That(current, Is.GreaterThan(handedOut), "another delete's close re-claimed the shared generation");
            Assert.That(deleted, Is.EqualTo(4));
            Assert.That(pastIntent + unfenced, Is.Zero, "the walk re-stamped under its own open intent");
        });
        Assert.That(await tree.CountAsync(), Is.EqualTo(22));
    }

    [Test]
    public async Task An_unfenced_walk_through_the_existing_method_is_appended_unstamped()
    {
        // B2: replication apply, shadow forwards, gate-spanning fan-outs and older
        // callers reach the shard root through the existing method.
        const string Name = "rd-fence-unfenced";
        await NewTreeAsync(Name);
        var unfenced = 0;
        using var listener = ListenUnstamped(Name, "range_delete_unfenced", () => Interlocked.Increment(ref unfenced));

        var deleted = 0;
        for (var shard = 0; shard < Shards; shard++)
        {
            deleted += await _cluster.Client.GetGrain<IShardRootGrain>($"{Name}/{shard}").DeleteRangeAsync("a", "e");
        }

        Assert.Multiple(() =>
        {
            Assert.That(deleted, Is.EqualTo(4));
            Assert.That(unfenced, Is.GreaterThan(0), "a walk with no open intent is reported unstamped, never stamped under no fence");
        });
    }
}
