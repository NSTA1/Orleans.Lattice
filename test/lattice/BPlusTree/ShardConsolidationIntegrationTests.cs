using Orleans.Lattice.Testing;
using Orleans.Lattice.BPlusTree;
using Orleans.TestingHost;
using System.Collections.Concurrent;
using System.Text;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// End-to-end coverage for online shard consolidation - folding one physical
/// donor shard back onto an adjacent survivor and retiring it from the routing
/// map, without taking any shard offline or quiescing the tree.
/// <para>
/// Adaptive split is otherwise a one-way door: a tree the splitter shattered
/// has no way back. These tests exercise the inverse against a real cluster,
/// with the emphasis on the two properties that make a fold safe to run on a
/// busy, already-damaged deployment - no key is ever unreachable at any
/// instant, and no write is lost - plus the durability-coherence claim that a
/// fold can never license a WAL trim over data the survivor has not absorbed.
/// </para>
/// </summary>
[TestFixture]
[Category("Integration")]
public partial class ShardConsolidationIntegrationTests
{
    private FourShardClusterFixture _fixture = null!;
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        _fixture = new FourShardClusterFixture();
        await _fixture.InitializeAsync();
        _cluster = _fixture.Cluster;
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown() => await _fixture.DisposeAsync();

    private ITreeShardConsolidationGrain Consolidator(string treeId, int donorShardIndex)
        => _cluster.GrainFactory.GetGrain<ITreeShardConsolidationGrain>($"{treeId}/{donorShardIndex}");

    private async Task<ShardMap> GetMapAsync(string treeId)
    {
        var registry = _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        var map = await registry.GetShardMapAsync(treeId);
        return map ?? ShardMap.CreateDefault(
            LatticeConstants.DefaultVirtualShardCount, FourShardClusterFixture.TestShardCount);
    }

    private async Task<int> PhysicalShardCountAsync(string treeId)
        => (await GetMapAsync(treeId)).GetPhysicalShardIndices().Count;

    private async Task RunFoldAsync(string treeId, int donor, int survivor)
    {
        var coordinator = Consolidator(treeId, donor);
        await coordinator.StartAsync(survivor);
        for (var i = 0; i < 64 && !await coordinator.IsIdleAsync(); i++)
            await coordinator.RunConsolidationPassAsync();
        Assert.That(await coordinator.IsIdleAsync(), Is.True, "The fold must reach a terminal state.");
    }

    private static async Task<Dictionary<string, byte[]>> PopulateAsync(ILattice tree, string prefix, int count)
    {
        var expected = new Dictionary<string, byte[]>(count);
        for (var i = 0; i < count; i++)
        {
            var key = $"{prefix}-{i:D5}";
            var value = Encoding.UTF8.GetBytes($"value-{i}");
            await tree.SetAsync(key, value);
            expected[key] = value;
        }
        return expected;
    }

    private static async Task AssertAllReadableAsync(ILattice tree, Dictionary<string, byte[]> expected, string when)
    {
        foreach (var (key, value) in expected)
        {
            var actual = await tree.GetAsync(key);
            Assert.That(actual, Is.Not.Null, $"Key '{key}' unreachable {when}.");
            Assert.That(actual, Is.EqualTo(value).AsCollection, $"Key '{key}' has the wrong value {when}.");
        }
    }

    // --- The core promise ---

    [Test]
    public async Task Consolidation_reduces_the_physical_shard_count_with_no_data_loss()
    {
        var treeId = $"cons-basic-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        var expected = await PopulateAsync(tree, "k", 300);

        var before = await PhysicalShardCountAsync(treeId);
        Assert.That(before, Is.EqualTo(FourShardClusterFixture.TestShardCount));

        await RunFoldAsync(treeId, donor: 3, survivor: 2);

        var after = await PhysicalShardCountAsync(treeId);
        Assert.That(after, Is.EqualTo(before - 1),
            "A fold must retire exactly one physical shard from the routing map.");

        var map = await GetMapAsync(treeId);
        Assert.That(map.GetPhysicalShardIndices(), Does.Not.Contain(3),
            "The retired donor must no longer appear in the routing map.");

        await AssertAllReadableAsync(tree, expected, "after the fold");
        Assert.That(await tree.CountAsync(), Is.EqualTo(expected.Count),
            "A fold must neither lose nor duplicate a key in the tree's count.");
        await LeafChainTiling.AssertTreeTilesAsync(_cluster.GrainFactory, treeId, "after the shard fold");
    }

    [Test]
    public async Task Consolidating_an_already_consolidated_pair_is_a_no_op()
    {
        var treeId = $"cons-idem-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        await PopulateAsync(tree, "k", 40);

        await RunFoldAsync(treeId, donor: 3, survivor: 2);
        var mapAfterFirst = (await GetMapAsync(treeId)).Slots;

        var coordinator = Consolidator(treeId, 3);
        await coordinator.StartAsync(2);

        Assert.That(await coordinator.IsIdleAsync(), Is.True);
        Assert.That((await GetMapAsync(treeId)).Slots, Is.EqualTo(mapAfterFirst).AsCollection,
            "Re-folding a retired donor must not change routing at all.");
    }

    [Test]
    public async Task Repeated_consolidation_folds_an_over_split_tree_back_down()
    {
        // The healing shape a driver runs: keep folding the cheapest adjacent
        // pair until the shard count is back where it belongs.
        var treeId = $"cons-heal-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        var expected = await PopulateAsync(tree, "k", 200);

        await RunFoldAsync(treeId, donor: 3, survivor: 2);
        await RunFoldAsync(treeId, donor: 2, survivor: 1);
        await RunFoldAsync(treeId, donor: 1, survivor: 0);

        Assert.That(await PhysicalShardCountAsync(treeId), Is.EqualTo(1));
        await AssertAllReadableAsync(tree, expected, "after folding the tree down to one shard");
        Assert.That(await tree.CountAsync(), Is.EqualTo(expected.Count));
    }

    // --- Fully online: concurrent readers and writers ---

    [Test]
    public async Task A_concurrent_reader_observes_no_missing_key_at_any_instant_of_a_fold()
    {
        var treeId = $"cons-read-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        var expected = await PopulateAsync(tree, "rk", 400);

        var failures = new ConcurrentBag<string>();
        var reads = 0;
        using var cts = new CancellationTokenSource();

        var readers = Enumerable.Range(0, 4).Select(worker => Task.Run(async () =>
        {
            var rng = new Random(unchecked(worker * 7919 + 13));
            var keys = expected.Keys.ToArray();
            while (!cts.IsCancellationRequested)
            {
                var key = keys[rng.Next(keys.Length)];
                try
                {
                    var actual = await tree.GetAsync(key);
                    if (actual is null)
                        failures.Add($"Key '{key}' was unreachable mid-fold.");
                    else if (!actual.AsSpan().SequenceEqual(expected[key]))
                        failures.Add($"Key '{key}' returned a stale or wrong value mid-fold.");
                    Interlocked.Increment(ref reads);
                }
                catch (OperationCanceledException)
                {
                }
                catch (Exception)
                {
                }
            }
        })).ToArray();

        // Nothing previously guaranteed the readers had even been scheduled
        // before the fold began, so the closing "must have run during the fold"
        // assertion could be satisfied entirely by reads issued after the fold
        // finished. Wait for an observed read, then measure the delta across
        // the fold rather than a running total.
        await TestPoll.UntilAsync(
            () => Volatile.Read(ref reads) > 0,
            "the reader workers to be in flight before the fold begins");

        var readsBeforeFold = Volatile.Read(ref reads);

        await RunFoldAsync(treeId, donor: 3, survivor: 2);

        // The post-fold shard map must be exercised too: "no missing key at any
        // instant of a fold" includes the instant after the slot re-point.
        await TestPoll.UntilAsync(
            () => Volatile.Read(ref reads) > readsBeforeFold,
            "a read to complete against the post-fold shard map");

        await cts.CancelAsync();
        await Task.WhenAll(readers);

        Assert.That(reads, Is.GreaterThan(readsBeforeFold),
            "The reader workers must actually have run during the fold.");
        Assert.That(failures, Is.Empty, string.Join(Environment.NewLine, failures.Take(10)));
        await AssertAllReadableAsync(tree, expected, "after the fold");
    }

    [Test]
    public async Task A_concurrent_writer_loses_no_write_across_a_fold()
    {
        var treeId = $"cons-write-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        await PopulateAsync(tree, "seed", 100);

        var written = new ConcurrentDictionary<string, byte[]>();
        var failures = new ConcurrentBag<string>();
        using var cts = new CancellationTokenSource();

        var writers = Enumerable.Range(0, 3).Select(worker => Task.Run(async () =>
        {
            var i = 0;
            while (!cts.IsCancellationRequested)
            {
                var key = $"w{worker}-{i:D6}";
                var value = Encoding.UTF8.GetBytes($"w{worker}-v{i}");
                try
                {
                    await tree.SetAsync(key, value);
                    written[key] = value;
                    i++;
                }
                catch (OperationCanceledException)
                {
                }
                catch (Exception ex)
                {
                    failures.Add($"Writer faulted on '{key}': {ex.GetType().Name}: {ex.Message}");
                }
            }
        })).ToArray();

        // Same reason as the reader test: without this barrier the fold could
        // run against writers that had not started, and the closing assertion
        // would still pass on writes made only after the fold completed.
        await TestPoll.UntilAsync(
            () => !written.IsEmpty,
            "the writer workers to be in flight before the fold begins");

        var writesBeforeFold = written.Count;

        await RunFoldAsync(treeId, donor: 3, survivor: 2);

        // Cover the post-re-point write path deterministically.
        await TestPoll.UntilAsync(
            () => written.Count > writesBeforeFold,
            "a write to complete against the post-fold shard map");

        await cts.CancelAsync();
        await Task.WhenAll(writers);

        Assert.That(failures, Is.Empty, string.Join(Environment.NewLine, failures.Take(10)));
        Assert.That(written.Count, Is.GreaterThan(writesBeforeFold),
            "The writer workers must actually have run during the fold.");

        // Every write acknowledged during the fold - including any that raced
        // the slot re-point - must still be readable afterwards, exactly once.
        foreach (var (key, value) in written)
        {
            var actual = await tree.GetAsync(key);
            Assert.That(actual, Is.Not.Null, $"Write '{key}' acknowledged during the fold was lost.");
            Assert.That(actual, Is.EqualTo(value).AsCollection, $"Write '{key}' came back with the wrong value.");
        }
    }

    // --- Value shapes: tombstones, expiries, CRDTs ---

    [Test]
    public async Task Tombstones_and_expiring_entries_survive_a_fold()
    {
        var treeId = $"cons-shapes-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);

        var live = await PopulateAsync(tree, "live", 60);
        var deleted = await PopulateAsync(tree, "gone", 60);
        foreach (var key in deleted.Keys)
            Assert.That(await tree.DeleteAsync(key), Is.True);

        var ttlValue = Encoding.UTF8.GetBytes("expires-later");
        await tree.SetAsync("ttl-key", ttlValue, TimeSpan.FromHours(12));

        await RunFoldAsync(treeId, donor: 3, survivor: 2);

        await AssertAllReadableAsync(tree, live, "after the fold");
        foreach (var key in deleted.Keys)
        {
            Assert.That(await tree.GetAsync(key), Is.Null,
                $"Tombstone for '{key}' was lost across the fold and the key came back to life.");
            Assert.That(await tree.ExistsAsync(key), Is.False);
        }

        var ttlAfter = await tree.GetAsync("ttl-key");
        Assert.That(ttlAfter, Is.Not.Null, "An unexpired TTL entry must survive the fold.");
        Assert.That(ttlAfter, Is.EqualTo(ttlValue).AsCollection);
    }

    [Test]
    public async Task Crdt_values_converge_across_a_fold()
    {
        var treeId = $"cons-crdt-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);

        // Spread the shapes across many keys so at least some land on the
        // donor's virtual slots whichever way the hash falls.
        const int fanOut = 24;
        for (var i = 0; i < fanOut; i++)
        {
            await tree.GCounter($"gc-{i}").IncrementAsync("r1", 5);
            await tree.GCounter($"gc-{i}").IncrementAsync("r2", 7);

            await tree.PnCounter($"pn-{i}").IncrementAsync("r1", 10);
            await tree.PnCounter($"pn-{i}").DecrementAsync("r1", 3);

            await tree.GSet($"gs-{i}").AddAsync(Encoding.UTF8.GetBytes("alpha"));
            await tree.GSet($"gs-{i}").AddAsync(Encoding.UTF8.GetBytes("beta"));

            await tree.OrSet($"os-{i}").AddAsync(Encoding.UTF8.GetBytes("kept"), "r1");
            await tree.OrSet($"os-{i}").AddAsync(Encoding.UTF8.GetBytes("dropped"), "r1");
            await tree.OrSet($"os-{i}").RemoveAsync(Encoding.UTF8.GetBytes("dropped"));

            await tree.OrFlag($"of-{i}").EnableAsync("r1");
            await tree.RwFlag($"rf-{i}").EnableAsync("r1");
        }

        await RunFoldAsync(treeId, donor: 3, survivor: 2);

        for (var i = 0; i < fanOut; i++)
        {
            Assert.That(await tree.GCounter($"gc-{i}").ValueAsync(), Is.EqualTo(12),
                $"GCounter 'gc-{i}' lost a replica's contribution across the fold.");
            Assert.That(await tree.PnCounter($"pn-{i}").ValueAsync(), Is.EqualTo(7),
                $"PnCounter 'pn-{i}' did not converge across the fold.");

            Assert.That(await tree.GSet($"gs-{i}").ContainsAsync(Encoding.UTF8.GetBytes("alpha")), Is.True);
            Assert.That(await tree.GSet($"gs-{i}").ContainsAsync(Encoding.UTF8.GetBytes("beta")), Is.True);

            Assert.That(await tree.OrSet($"os-{i}").ContainsAsync(Encoding.UTF8.GetBytes("kept")), Is.True);
            Assert.That(await tree.OrSet($"os-{i}").ContainsAsync(Encoding.UTF8.GetBytes("dropped")), Is.False,
                $"OrSet 'os-{i}' resurrected a removed element - its causality metadata did not survive.");

            Assert.That(await tree.OrFlag($"of-{i}").IsEnabledAsync(), Is.True);
            Assert.That(await tree.RwFlag($"rf-{i}").IsEnabledAsync(), Is.True);
        }
    }

    [Test]
    public async Task Crdt_writes_that_race_a_fold_still_converge()
    {
        var treeId = $"cons-crdt-race-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);

        const int keys = 12;
        for (var i = 0; i < keys; i++)
            await tree.GCounter($"race-{i}").IncrementAsync("seed", 1);

        var increments = new int[keys];
        using var cts = new CancellationTokenSource();
        var writer = Task.Run(async () =>
        {
            while (!cts.IsCancellationRequested)
            {
                for (var i = 0; i < keys && !cts.IsCancellationRequested; i++)
                {
                    await tree.GCounter($"race-{i}").IncrementAsync("racer", 1);
                    Interlocked.Increment(ref increments[i]);
                }
            }
        });

        await RunFoldAsync(treeId, donor: 3, survivor: 2);
        await cts.CancelAsync();
        await writer;

        for (var i = 0; i < keys; i++)
        {
            Assert.That(await tree.GCounter($"race-{i}").ValueAsync(),
                Is.EqualTo(1 + Volatile.Read(ref increments[i])),
                $"GCounter 'race-{i}' lost an increment that raced the fold.");
        }
    }

    // --- The unreachable-key hazard, end to end ---

    [Test]
    public async Task A_shard_split_away_and_then_folded_back_is_fully_readable_again()
    {
        // The sharpest failure mode a fold can have: the survivor is the shard
        // the donor was split out of, so it still refuses those slots. Without
        // the survivor-side reclaim the routing map would send readers to a
        // shard that sends them straight back to the retired donor.
        var treeId = $"cons-roundtrip-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        var expected = await PopulateAsync(tree, "rt", 250);

        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/0");
        await split.SplitAsync(sourceShardIndex: 0);
        await split.RunSplitPassAsync();
        Assert.That(await split.IsIdleAsync(), Is.True);

        var afterSplit = await GetMapAsync(treeId);
        Assert.That(afterSplit.GetPhysicalShardIndices(), Does.Contain(4),
            "Precondition: the split must have allocated a new physical shard.");
        await AssertAllReadableAsync(tree, expected, "after the split");

        // Fold the freshly-created shard 4 back onto its adjacent neighbour 3,
        // then fold the whole chain back so the original shard 0 reclaims its
        // own split-away slots.
        await RunFoldAsync(treeId, donor: 4, survivor: 3);
        await AssertAllReadableAsync(tree, expected, "after folding the split shard back");

        await RunFoldAsync(treeId, donor: 3, survivor: 2);
        await RunFoldAsync(treeId, donor: 2, survivor: 1);
        await RunFoldAsync(treeId, donor: 1, survivor: 0);

        Assert.That(await PhysicalShardCountAsync(treeId), Is.EqualTo(1),
            "The tree must fold all the way back onto the shard that originally donated.");
        await AssertAllReadableAsync(tree, expected, "after folding every slot back onto shard 0");
        Assert.That(await tree.CountAsync(), Is.EqualTo(expected.Count));
    }

    // --- Durability coherence ---

    [Test]
    public async Task A_fold_releases_the_donor_storage_only_after_the_survivor_has_absorbed_it()
    {
        // The highest-severity invariant: a retired donor must not license a
        // WAL trim over data the survivor has not absorbed. The survivor's merge
        // path appends every drained entry to its own WAL before returning, so
        // by the time the fold commits the donor's leaves hold nothing the tree
        // still needs - and keeping them would pin the WAL trim floor forever.
        // The fold therefore releases them, and the data must stay readable
        // through a survivor reactivation that replays from the survivor's own
        // durable state.
        var treeId = $"cons-durability-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        var expected = await PopulateAsync(tree, "dk", 200);

        var physicalTreeId = await _cluster.GrainFactory
            .GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).ResolveAsync(treeId);
        var donor = _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/3");
        var donorLeafBefore = await donor.GetLeftmostLeafIdAsync();
        Assert.That(donorLeafBefore, Is.Not.Null, "precondition: the donor must hold a leaf chain");

        await RunFoldAsync(treeId, donor: 3, survivor: 2);

        Assert.That(await donor.IsDeletedAsync(), Is.False,
            "A retired donor is a routing tombstone, never a soft-deleted shard.");
        Assert.That(await donor.IsRetiredAsync(), Is.True);
        // The donor's storage is released on a later turn of its own activation,
        // off the fold's critical path (#6384), so wait for it.
        var releaseDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (await donor.GetLeftmostLeafIdAsync() is not null && DateTime.UtcNow < releaseDeadline)
            await Task.Delay(50);
        Assert.That(await donor.GetLeftmostLeafIdAsync(), Is.Null,
            "The retired donor must hold no leaf chain once the fold has committed.");
        // The donor's leaf state must be cleared, which also retires its WAL
        // materialiser pins. A cleared leaf has no state row, so a direct data
        // operation on it fails closed rather than reading it as empty (#4654).
        var donorLeaf = _cluster.GrainFactory.GetGrain<IBPlusLeafGrain>(donorLeafBefore!.Value);
        Assert.That(await donorLeaf.GetTreeIdAsync(), Is.Null, "The donor's leaf state must be cleared.");
        Assert.That(Assert.CatchAsync(async () => await donorLeaf.CountAsync()), Is.InstanceOf<ILatticeLeafUnavailable>(),
            "A cleared, unrouted leaf has no row and is not being created, so it fails closed.");

        await AssertAllReadableAsync(tree, expected, "after the fold");

        await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/2").ForceDeactivateAsync();
        await AssertAllReadableAsync(tree, expected, "after reactivating the survivor");
        Assert.That(await tree.CountAsync(), Is.EqualTo(expected.Count));
    }

    [Test]
    public async Task A_folded_tree_survives_a_shard_reactivation()
    {
        var treeId = $"cons-reactivate-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        var expected = await PopulateAsync(tree, "ra", 150);

        await RunFoldAsync(treeId, donor: 3, survivor: 2);

        var physicalTreeId = await _cluster.GrainFactory
            .GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).ResolveAsync(treeId);
        foreach (var index in (await GetMapAsync(treeId)).GetPhysicalShardIndices())
            await _cluster.GrainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{index}").ForceDeactivateAsync();

        await AssertAllReadableAsync(tree, expected, "after reactivating every surviving shard");
        Assert.That(await tree.CountAsync(), Is.EqualTo(expected.Count));
    }

    // --- Cancellation and progress ---
    //
    // Cancellation lives in ShardConsolidationCancellationIntegrationTests,
    // which runs on the slow-pump fixture. Its contract is phase-dependent (a
    // request is honoured only pre-Swap), so asserting it requires a fold that
    // is deterministically still cancellable - which this fixture, draining a
    // small tree in a single pump pass, cannot provide.

    [Test]
    public async Task Progress_reports_the_fold_identity_and_its_completion()
    {
        var treeId = $"cons-progress-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        await PopulateAsync(tree, "pk", 150);

        var coordinator = Consolidator(treeId, 3);
        await coordinator.StartAsync(2);

        // Only fields that StartAsync sets and no later phase mutates are safe
        // to assert here: the background phase timer can carry the fold to any
        // phase, up to and including completion, between these two calls. In
        // particular InProgress is NOT assertable at this point - asserting it
        // would be a race against the pump, passing on an idle machine and
        // failing under CI load. Mid-flight progress reporting is covered
        // deterministically by the unit-level
        // GetProgress_reports_the_in_flight_fold_and_its_counters, which drives
        // the phase machine directly with no timer involved.
        var started = await coordinator.GetProgressAsync();
        Assert.That(started.DonorShardIndex, Is.EqualTo(3));
        Assert.That(started.SurvivorShardIndex, Is.EqualTo(2));
        Assert.That(started.SlotsToFold, Is.GreaterThan(0));
        Assert.That(started.OperationId, Is.Not.Null.And.Not.Empty);

        for (var i = 0; i < 64 && !await coordinator.IsIdleAsync(); i++)
            await coordinator.RunConsolidationPassAsync();

        var finished = await coordinator.GetProgressAsync();
        Assert.That(finished.Complete, Is.True);
        Assert.That(finished.InProgress, Is.False);
        Assert.That(finished.Cancelled, Is.False);
        Assert.That(finished.UpdatedAtTicks, Is.GreaterThanOrEqualTo(started.UpdatedAtTicks));
        Assert.That(finished.OperationId, Is.EqualTo(started.OperationId),
            "A fold keeps one operation id from start to commit, so a driver can correlate its polls.");
        Assert.That(finished.EntriesDrained, Is.GreaterThan(0),
            "A fold over a populated donor must report the entries it moved.");
    }

    [Test]
    public async Task Consolidation_is_refused_while_a_split_is_in_flight_on_the_same_shard()
    {
        var treeId = $"cons-vs-split-{Guid.NewGuid():N}";
        var tree = await _fixture.CreateTreeAsync(treeId);
        await PopulateAsync(tree, "sk", 60);

        var split = _cluster.GrainFactory.GetGrain<ITreeShardSplitGrain>($"{treeId}/3");
        await split.SplitAsync(sourceShardIndex: 3);

        // The split coordinator has its own background phase timer, so it can
        // run itself to completion while this test is still setting up. Attempt
        // the fold first, then check whether the split was still in flight: a
        // split never restarts once idle, so observing it still running now
        // proves it was running during the attempt, which makes the refusal
        // below required rather than merely likely.
        InvalidOperationException? refusal = null;
        try
        {
            await Consolidator(treeId, 3).StartAsync(2);
        }
        catch (InvalidOperationException ex)
        {
            refusal = ex;
        }

        Assert.That(await split.IsIdleAsync(), Is.False,
            "The split completed before the consolidation attempt landed, so this run never exercised "
            + "the contention guard. The split coordinator advances one phase per two-second pump tick.");
        Assert.That(refusal, Is.Not.Null,
            "A fold and a split contending for one shard's migration record would strand slots, so "
            + "consolidation must refuse while a split is in flight on the same shard.");

        await split.RunSplitPassAsync();
        Assert.That(await split.IsIdleAsync(), Is.True);
    }
}
