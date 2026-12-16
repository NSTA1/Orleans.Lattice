using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Storage;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Detectors for the WAL shard's side of the append fence (epic #5605): stale
/// epochs rejected, the retired floor checked at claim write and raise (never at
/// the append, which would supersede live leaves; issue #5635), multi-entry
/// stamped batches never split by a claim raise,
/// unloaded entries rejected until re-presented, the durable table surviving a
/// reactivation or a move to another provider, and unstamped appends always
/// admitted and reported.
/// </summary>
public partial class WalShardGrainTests
{
    private static readonly Guid FenceLeaf = new("0f0f0f0f-0000-0000-0000-000000000001");
    private static readonly Guid OtherFenceLeaf = new("0f0f0f0f-0000-0000-0000-000000000002");

    private static async Task<WalShardGrain> CreateFencedGrainAsync(IGrainStorage storage, IWalStorageProvider? provider = null)
    {
        var grain = await CreateGrainAsync(provider);
        grain.UseFenceStorageForTesting(storage);
        return grain;
    }

    private static async Task<long> DurableEntryAsync(IGrainStorage storage, Guid leaf) =>
        ((await WalAppendFenceRows.ReadEntryAsync(storage, TreeId, ShardIndex, leaf)).State ?? throw new InvalidOperationException("The row read returned no state.")).Epoch;

    [Test]
    public async Task A_stale_epoch_append_is_rejected_and_never_allocated()
    {
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateFencedGrainAsync(storage);

        var first = await grain.ClaimAppendEpochAsync(FenceLeaf, 1, CancellationToken.None);
        var second = await grain.ClaimAppendEpochAsync(FenceLeaf, 2, CancellationToken.None);
        var before = await grain.GetNextSequenceAsync(CancellationToken.None);

        var stale = await grain.AppendBatchStampedAsync(
            new[] { MakeEntry("a"), MakeEntry("b") }, WalAppendStamp.ForLeaf(FenceLeaf, 1), CancellationToken.None);
        var staleSingle = await grain.AppendStampedAsync(MakeEntry("c"), WalAppendStamp.ForLeaf(FenceLeaf, 1), CancellationToken.None);
        var afterStale = await grain.GetNextSequenceAsync(CancellationToken.None);
        var live = await grain.AppendBatchStampedAsync(
            new[] { MakeEntry("d") }, WalAppendStamp.ForLeaf(FenceLeaf, 2), CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(first.Accepted && second.Accepted, Is.True);
            Assert.That(stale.Outcome, Is.EqualTo(WalAppendFenceOutcome.StaleEpoch));
            Assert.That(stale.AdmittedCount, Is.Zero);
            Assert.That(stale.Offsets, Is.All.EqualTo(WalStampedBatchResult.Rejected));
            Assert.That(staleSingle.Outcome, Is.EqualTo(WalAppendFenceOutcome.StaleEpoch));
            Assert.That(staleSingle.Offset, Is.EqualTo(WalStampedBatchResult.Rejected));
            Assert.That(afterStale, Is.EqualTo(before), "a rejected stamped append must not allocate an offset");
            Assert.That(live.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted));
            Assert.That(live.Offsets, Is.EqualTo(new[] { before }));
        });
    }

    [Test]
    public async Task The_claim_head_is_the_allocator_next_offset()
    {
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateFencedGrainAsync(storage);
        await grain.AppendAsync(MakeEntry("a"), CancellationToken.None);
        await grain.AppendAsync(MakeEntry("b"), CancellationToken.None);

        var claim = await grain.ClaimAppendEpochAsync(FenceLeaf, 1, CancellationToken.None);

        Assert.That(claim.Head, Is.EqualTo(2), "every append allocated before the raise lies below the claim head");
    }

    [Test]
    public async Task The_durable_entry_is_a_monotone_max_merge()
    {
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateFencedGrainAsync(storage);

        await grain.ClaimAppendEpochAsync(FenceLeaf, 3, CancellationToken.None);
        var lower = await grain.ClaimAppendEpochAsync(FenceLeaf, 2, CancellationToken.None);
        var restarted = await CreateFencedGrainAsync(storage);
        var lowerAfterRestart = await restarted.ClaimAppendEpochAsync(FenceLeaf, 2, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(lower.Accepted, Is.False);
            Assert.That(lower.Refusal, Is.EqualTo(3));
            Assert.That(lowerAfterRestart.Accepted, Is.False,
                "StaleEpochNeverAppendsClaimEntryOverwrite: a restart reloads the higher durable entry");
            Assert.That(lowerAfterRestart.Refusal, Is.EqualTo(3));
        });
        Assert.That(await DurableEntryAsync(storage, FenceLeaf), Is.EqualTo(3));
    }

    [Test]
    public async Task An_unloaded_entry_rejects_until_the_claim_is_re_presented()
    {
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateFencedGrainAsync(storage);
        var neverClaimed = await grain.AppendStampedAsync(MakeEntry("a"), WalAppendStamp.ForLeaf(FenceLeaf, 1), CancellationToken.None);
        await grain.ClaimAppendEpochAsync(FenceLeaf, 1, CancellationToken.None);

        // A reactivation (a restart, or a move's cutover) loses only the in-memory entries.
        var restarted = await CreateFencedGrainAsync(storage);
        var unloaded = await restarted.AppendBatchStampedAsync(
            new[] { MakeEntry("b") }, WalAppendStamp.ForLeaf(FenceLeaf, 1), CancellationToken.None);
        var represented = await restarted.ClaimAppendEpochAsync(FenceLeaf, 1, CancellationToken.None);
        var admitted = await restarted.AppendBatchStampedAsync(
            new[] { MakeEntry("c") }, WalAppendStamp.ForLeaf(FenceLeaf, 1), CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(neverClaimed.Outcome, Is.EqualTo(WalAppendFenceOutcome.UnloadedEntry));
            Assert.That(unloaded.Outcome, Is.EqualTo(WalAppendFenceOutcome.UnloadedEntry),
                "StaleEpochNeverAppendsUnloadedEntryAccepted: nothing is admitted from an unloaded entry");
            Assert.That(unloaded.AdmittedCount, Is.Zero);
            Assert.That(represented.Accepted, Is.True, "the same epoch, already durable, reloads the entry");
            Assert.That(admitted.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted));
        });
    }

    [Test]
    public async Task Retirement_raises_the_floor_before_deleting_the_entry()
    {
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateFencedGrainAsync(storage);
        await grain.ClaimAppendEpochAsync(FenceLeaf, 2, CancellationToken.None);

        var floor = await grain.RetireAppendEpochAsync(FenceLeaf, 0, CancellationToken.None);
        var survivor = await grain.AppendStampedAsync(MakeEntry("a"), WalAppendStamp.ForLeaf(FenceLeaf, 2), CancellationToken.None);
        var recreatedAtOne = await grain.ClaimAppendEpochAsync(FenceLeaf, 1, CancellationToken.None);
        var recreatedAtTwo = await grain.ClaimAppendEpochAsync(FenceLeaf, 2, CancellationToken.None);
        var recreatedAboveFloor = await grain.ClaimAppendEpochAsync(FenceLeaf, 3, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(floor, Is.EqualTo(2));
            Assert.That(survivor.Outcome, Is.Not.EqualTo(WalAppendFenceOutcome.Admitted),
                "a surviving duplicate of the retired leaf must not append");
            Assert.That(recreatedAtOne.Accepted, Is.False, "ReadPositionHonestRecreateDropsFloor: a re-created leaf claims above the floor");
            Assert.That(recreatedAtOne.Refusal, Is.EqualTo(2));
            Assert.That(recreatedAtTwo.Accepted, Is.False, "the floor is checked at the claim write");
            Assert.That(recreatedAboveFloor.Accepted, Is.True);
        });

        var restarted = await CreateFencedGrainAsync(storage);
        var afterRestart = await restarted.ClaimAppendEpochAsync(OtherFenceLeaf, 2, CancellationToken.None);
        Assert.That(afterRestart.Accepted, Is.False, "the floor row is durable: a reactivation reloads it");
    }

    [Test]
    public async Task Concurrent_retirements_raise_the_floor_without_an_etag_conflict()
    {
        // #6114: retirements of different leaves hold different leaf gates but raise the
        // same floor row. Two first raises both read the row absent and both insert it,
        // and the storage provider logs the refused insert as an error.
        var storage = new FloorRaceStorage();
        var grain = await CreateFencedGrainAsync(storage);
        await grain.ClaimAppendEpochAsync(FenceLeaf, 3, CancellationToken.None);
        await grain.ClaimAppendEpochAsync(OtherFenceLeaf, 5, CancellationToken.None);

        storage.Armed = true;
        await Task.WhenAll(
            grain.RetireAppendEpochAsync(FenceLeaf, 0, CancellationToken.None),
            grain.RetireAppendEpochAsync(OtherFenceLeaf, 0, CancellationToken.None));

        var durable = await WalAppendFenceRows.ReadFloorAsync(storage, TreeId, ShardIndex);
        Assert.Multiple(() =>
        {
            Assert.That(storage.FloorConflicts, Is.Zero, "raises in one activation must not race on the floor row");
            Assert.That((durable.State ?? throw new InvalidOperationException("The row read returned no state.")).Floor, Is.EqualTo(5), "the floor is the max of both raises");
            Assert.That(grain.EpochFloorForTesting, Is.EqualTo(5));
        });
    }

    /// <summary>
    /// Holds the first floor-row read until a second arrives (or a short timeout), so
    /// two ungated raises would both read the row absent; counts refused floor writes.
    /// </summary>
    private sealed class FloorRaceStorage : IGrainStorage
    {
        private readonly EnumerableMemoryGrainStorage _inner = new();
        private readonly TaskCompletionSource _second = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _floorReads;
        private int _floorConflicts;

        public bool Armed { get; set; }

        public int FloorConflicts => Volatile.Read(ref _floorConflicts);

        public async Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            await _inner.ReadStateAsync(stateName, grainId, grainState);
            if (Armed && stateName == WalAppendFenceRows.FloorGrainType)
            {
                if (Interlocked.Increment(ref _floorReads) == 1)
                {
                    await Task.WhenAny(_second.Task, Task.Delay(TimeSpan.FromMilliseconds(500)));
                }
                else
                {
                    _second.TrySetResult();
                }
            }
        }

        public async Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            try
            {
                await _inner.WriteStateAsync(stateName, grainId, grainState);
            }
            catch (InconsistentStateException) when (stateName == WalAppendFenceRows.FloorGrainType)
            {
                Interlocked.Increment(ref _floorConflicts);
                throw;
            }
        }

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) =>
            _inner.ClearStateAsync(stateName, grainId, grainState);
    }

    [Test]
    public async Task Retiring_another_leaf_never_supersedes_a_live_leaf()
    {
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateFencedGrainAsync(storage);
        await grain.ClaimAppendEpochAsync(FenceLeaf, 3, CancellationToken.None);
        await grain.ClaimAppendEpochAsync(OtherFenceLeaf, 5, CancellationToken.None);

        // Retiring the other leaf raises the partition's floor above FenceLeaf's epoch.
        await grain.RetireAppendEpochAsync(OtherFenceLeaf, 0, CancellationToken.None);
        var live = await grain.AppendStampedAsync(MakeEntry("a"), WalAppendStamp.ForLeaf(FenceLeaf, 3), CancellationToken.None);
        var retired = await grain.AppendStampedAsync(MakeEntry("b"), WalAppendStamp.ForLeaf(OtherFenceLeaf, 5), CancellationToken.None);
        var reclaimAtFloor = await grain.ClaimAppendEpochAsync(FenceLeaf, 5, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(grain.EpochFloorForTesting, Is.EqualTo(5));
            Assert.That(live.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted),
                "issue #5635: the partition-wide floor must not supersede a live leaf below it");
            Assert.That(retired.Outcome, Is.EqualTo(WalAppendFenceOutcome.UnloadedEntry),
                "issue #5635's soundness condition: retirement removes the loaded entry, so the retired leaf's own appends meet it unloaded");
            Assert.That(reclaimAtFloor.Accepted, Is.False,
                "StaleEpochNeverAppendsRaiseIgnoresRetiredFloor: a claim at or below the floor is refused");
        });
    }

    [Test]
    public async Task Retirement_removes_the_loaded_entry_even_with_appends_admitted()
    {
        // Issue #5635: with the floor gone from the append check, the only thing that
        // stops a surviving duplicate of a retired leaf appending at its retired epoch
        // is that retirement removes the partition's loaded entry for it.
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateFencedGrainAsync(storage);
        await grain.ClaimAppendEpochAsync(FenceLeaf, 4, CancellationToken.None);
        var before = await grain.AppendStampedAsync(MakeEntry("a"), WalAppendStamp.ForLeaf(FenceLeaf, 4), CancellationToken.None);

        await grain.RetireAppendEpochAsync(FenceLeaf, 0, CancellationToken.None);
        var atRetired = await grain.AppendStampedAsync(MakeEntry("b"), WalAppendStamp.ForLeaf(FenceLeaf, 4), CancellationToken.None);
        var aboveRetired = await grain.AppendBatchStampedAsync(
            new[] { MakeEntry("c") }, WalAppendStamp.ForLeaf(FenceLeaf, 9), CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(before.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted));
            Assert.That(atRetired.Outcome, Is.EqualTo(WalAppendFenceOutcome.UnloadedEntry),
                "the retired leaf's loaded entry is gone, so its surviving duplicate cannot append");
            Assert.That(aboveRetired.Outcome, Is.EqualTo(WalAppendFenceOutcome.UnloadedEntry),
                "no epoch is admitted until a claim above the floor reloads the entry");
        });
    }

    [Test]
    public async Task A_floor_refusal_bumps_the_activation_to_one_epoch_across_its_partitions()
    {
        // Two partitions of one tree, each with its own fence rows; the second has a
        // retired floor of 5 from another leaf. The activation claims epoch 1 at the
        // first, is refused by the floor at the second, bumps its epoch row above it,
        // and from then on holds that one epoch everywhere: the first partition is
        // re-claimed under it before its next append, which fences out epoch 1 there.
        var p0 = await CreateFencedGrainAsync(new EnumerableMemoryGrainStorage());
        var p1 = await CreateFencedGrainAsync(new EnumerableMemoryGrainStorage());
        await p1.ClaimAppendEpochAsync(OtherFenceLeaf, 5, CancellationToken.None);
        await p1.RetireAppendEpochAsync(OtherFenceLeaf, 0, CancellationToken.None);

        var leafStorage = new EnumerableMemoryGrainStorage();
        var superseded = new List<long>();
        var fence = new LeafAppendEpochFence(
            FenceLeaf,
            new OpenFenceGate(),
            leafStorage,
            superseded.Add,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, TreeId),
            LatticeTenantLabel.ForTree(TreeId));

        var first = await fence.StampForAsync(p0, partition: 0, CancellationToken.None);
        var second = await fence.StampForAsync(p1, partition: 1, CancellationToken.None);
        var firstAgain = await fence.StampForAsync(p0, partition: 0, CancellationToken.None);
        var oldEpochAtP0 = await p0.AppendStampedAsync(MakeEntry("a"), WalAppendStamp.ForLeaf(FenceLeaf, 1), CancellationToken.None);
        var liveAtP0 = await p0.AppendStampedAsync(MakeEntry("b"), firstAgain!.Value, CancellationToken.None);
        var liveAtP1 = await p1.AppendStampedAsync(MakeEntry("c"), second!.Value, CancellationToken.None);
        var row = ((await WalAppendFenceRows.ReadLeafEpochAsync(leafStorage, FenceLeaf)).State ?? throw new InvalidOperationException("The row read returned no state.")).Epoch;

        Assert.Multiple(() =>
        {
            Assert.That(first?.Epoch, Is.EqualTo(1));
            Assert.That(second.Value.Epoch, Is.EqualTo(6), "the floor refusal bumps the epoch row above the floor and re-claims");
            Assert.That(firstAgain.Value.Epoch, Is.EqualTo(6), "one epoch per activation across all its partitions");
            Assert.That(row, Is.EqualTo(6));
            Assert.That(fence.Epoch, Is.EqualTo(6));
            Assert.That(oldEpochAtP0.Outcome, Is.EqualTo(WalAppendFenceOutcome.StaleEpoch),
                "the re-claim under the bumped epoch fences the old epoch out of the first partition");
            Assert.That(liveAtP0.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted));
            Assert.That(liveAtP1.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted));
            Assert.That(superseded, Is.Empty, "a floor refusal is not a supersession");
        });
    }

    private sealed class OpenFenceGate : IWalAppendFenceGate
    {
        public bool IsOpen => true;
    }

    [Test]
    public async Task A_claim_raise_never_splits_a_stamped_batch()
    {
        // One entry per batch and one flush in flight: the batch's third entry waits
        // for the gated first flush, leaving a window between two of its entries.
        var gated = new GatedWalStorageProvider(new InMemoryWalStorageProvider());
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateGrainAsync(gated, new LatticeOptions { WalMaxBatchEntries = 1, WalMaxPendingBatches = 1 });
        grain.UseFenceStorageForTesting(storage);
        await grain.ClaimAppendEpochAsync(FenceLeaf, 1, CancellationToken.None);

        var batch = grain.AppendBatchStampedAsync(
            new[] { MakeEntry("a"), MakeEntry("b"), MakeEntry("c") }, WalAppendStamp.ForLeaf(FenceLeaf, 1), CancellationToken.None);
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (await grain.GetNextSequenceAsync(CancellationToken.None) < 2 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(5);
        }

        var raise = grain.ClaimAppendEpochAsync(FenceLeaf, 2, CancellationToken.None);
        var raisedEarly = await Task.WhenAny(raise, Task.Delay(TimeSpan.FromMilliseconds(250))) == raise;
        gated.Open();
        var result = await batch;
        var claim = await raise;

        Assert.Multiple(() =>
        {
            Assert.That(raisedEarly, Is.False, "the raise waits until every entry of the in-flight batch is assigned");
            Assert.That(result.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted));
            Assert.That(result.AdmittedCount, Is.EqualTo(3), "a stamped batch is admitted whole or rejected whole at its first entry");
            Assert.That(claim.Accepted, Is.True);
        });
    }

    [Test]
    public async Task A_move_to_another_provider_carries_the_fence_table()
    {
        var storage = new EnumerableMemoryGrainStorage();
        var source = await CreateFencedGrainAsync(storage, new InMemoryWalStorageProvider());
        await source.ClaimAppendEpochAsync(FenceLeaf, 2, CancellationToken.None);
        await source.ClaimAppendEpochAsync(OtherFenceLeaf, 4, CancellationToken.None);
        await source.RetireAppendEpochAsync(OtherFenceLeaf, 0, CancellationToken.None);

        // The move's cutover reactivates the partition against a different provider;
        // the fence rows live in grain storage, keyed by tree and partition.
        var target = await CreateFencedGrainAsync(storage, new InMemoryWalStorageProvider());
        var staleDuplicate = await target.ClaimAppendEpochAsync(FenceLeaf, 1, CancellationToken.None);
        var belowFloor = await target.ClaimAppendEpochAsync(OtherFenceLeaf, 4, CancellationToken.None);
        var represented = await target.ClaimAppendEpochAsync(FenceLeaf, 2, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(staleDuplicate.Accepted, Is.False, "the epoch entry survived the move");
            Assert.That(belowFloor.Accepted, Is.False, "the retired floor survived the move");
            Assert.That(represented.Accepted, Is.False,
                "the live activation's epoch is at or below the floor here, so even it must claim above");
        });

        var live = await target.ClaimAppendEpochAsync(FenceLeaf, 5, CancellationToken.None);
        var append = await target.AppendStampedAsync(MakeEntry("a"), WalAppendStamp.ForLeaf(FenceLeaf, 5), CancellationToken.None);
        Assert.Multiple(() =>
        {
            Assert.That(live.Accepted, Is.True);
            Assert.That(append.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted));
        });
    }

    [Test]
    public async Task Unstamped_appends_are_always_admitted_and_reported()
    {
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateFencedGrainAsync(storage);
        await grain.ClaimAppendEpochAsync(FenceLeaf, 7, CancellationToken.None);

        // An older build, or any silo whose view of the gate is closed, appends unstamped.
        var unstamped = await grain.AppendAsync(MakeEntry("old"), CancellationToken.None);
        var unstampedBatch = await grain.AppendBatchAsync(new[] { MakeEntry("old-1"), MakeEntry("old-2") }, CancellationToken.None);
        var stamped = await grain.AppendStampedAsync(MakeEntry("new"), WalAppendStamp.ForLeaf(FenceLeaf, 7), CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(unstamped, Is.GreaterThanOrEqualTo(0), "OldNeverRejected: an unstamped append is never rejected");
            Assert.That(unstampedBatch, Has.Count.EqualTo(2));
            Assert.That(stamped.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted));
            Assert.That(stamped.UnstampedWatermark, Is.EqualTo(unstampedBatch[1]),
                "ReadPositionHonestUnstampedNotReported: every stamped response reports the highest unstamped offset");
            Assert.That(grain.UnstampedWatermarkForTesting, Is.EqualTo(unstampedBatch[1]));
        });
    }

    [Test]
    public async Task The_unstamped_watermark_restarts_at_the_recovered_head()
    {
        var provider = new InMemoryWalStorageProvider();
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateFencedGrainAsync(storage, provider);
        await grain.ClaimAppendEpochAsync(FenceLeaf, 1, CancellationToken.None);
        await grain.AppendStampedAsync(MakeEntry("a"), WalAppendStamp.ForLeaf(FenceLeaf, 1), CancellationToken.None);
        await grain.AppendStampedAsync(MakeEntry("b"), WalAppendStamp.ForLeaf(FenceLeaf, 1), CancellationToken.None);

        var restarted = await CreateFencedGrainAsync(storage, provider);

        Assert.That(restarted.UnstampedWatermarkForTesting, Is.EqualTo(1),
            "ReadPositionHonestRestartForgetsUnstamped: everything before a restart is treated as possibly unstamped");
    }

    [Test]
    public async Task Routing_generations_are_fenced_and_durable()
    {
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateFencedGrainAsync(storage);
        var shard1 = WalRoutingInitiator.ShardRoot(1);
        await grain.ClaimAppendEpochAsync(FenceLeaf, 1, CancellationToken.None);
        await grain.ClaimRoutingGenerationAsync(shard1, 1, CancellationToken.None);
        var reclaim = await grain.ClaimRoutingGenerationAsync(shard1, 2, CancellationToken.None);

        var stale = await grain.AppendStampedAsync(
            MakeEntry("a"), new WalAppendStamp(FenceLeaf, 1, shard1, 1), CancellationToken.None);
        var current = await grain.AppendStampedAsync(
            MakeEntry("b"), new WalAppendStamp(FenceLeaf, 1, shard1, 2), CancellationToken.None);
        var unloaded = await grain.AppendStampedAsync(
            MakeEntry("c"), new WalAppendStamp(FenceLeaf, 1, WalRoutingInitiator.ShardRoot(2), 1), CancellationToken.None);
        var restarted = await CreateFencedGrainAsync(storage);
        var staleAfterRestart = await restarted.ClaimRoutingGenerationAsync(shard1, 1, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(reclaim.Accepted, Is.True);
            Assert.That(stale.Outcome, Is.EqualTo(WalAppendFenceOutcome.StaleGeneration));
            Assert.That(current.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted));
            Assert.That(unloaded.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted),
                "#5831 F2 / #5833 C1: an unloaded initiator's generation is loaded read-only in the cold path, then admitted");
            Assert.That(staleAfterRestart.Accepted, Is.False,
                "ReadPositionHonestGenerationNotDurable: a restart reloads the higher durable generation");
        });
    }

    [Test]
    public void A_routing_generation_claim_names_an_initiator()
    {
        Assert.ThrowsAsync<ArgumentException>(async () =>
        {
            var grain = await CreateFencedGrainAsync(new EnumerableMemoryGrainStorage());
            await grain.ClaimRoutingGenerationAsync(WalRoutingInitiator.None, 1, CancellationToken.None);
        });
    }

    [Test]
    public async Task A_re_created_leaf_never_shares_an_epoch_with_a_pre_purge_duplicate()
    {
        // #5641 (the #5605 review's B1). A duplicate D persisted epoch 1 to the leaf's
        // epoch row but has not yet written its entry here. The leaf's clear retires it
        // at this partition, passing the row value it read, then deletes the row, so
        // the re-created incarnation R starts again from epoch 1.
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateFencedGrainAsync(storage);

        var floor = await grain.RetireAppendEpochAsync(FenceLeaf, rowEpoch: 1, CancellationToken.None);
        var duplicate = await grain.ClaimAppendEpochAsync(FenceLeaf, 1, CancellationToken.None);
        var recreated = await grain.ClaimAppendEpochAsync(FenceLeaf, 1, CancellationToken.None);
        var recreatedAbove = await grain.ClaimAppendEpochAsync(FenceLeaf, 2, CancellationToken.None);
        var duplicateAppend = await grain.AppendStampedAsync(MakeEntry("d"), WalAppendStamp.ForLeaf(FenceLeaf, 1), CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(floor, Is.EqualTo(1), "the floor covers the epoch row, not only the entry");
            Assert.That(duplicate.Accepted, Is.False, "D's straddling entry write is refused by the floor");
            Assert.That(recreated.Accepted, Is.False,
                "R cannot hold D's epoch: a claim equal to the durable entry is admitted only above the floor");
            Assert.That(recreated.Refusal, Is.EqualTo(1));
            Assert.That(recreatedAbove.Accepted, Is.True, "R bumps above the floor and claims");
            Assert.That(duplicateAppend.Outcome, Is.EqualTo(WalAppendFenceOutcome.StaleEpoch), "D is fenced out");
        });
    }

    [Test]
    public async Task An_unread_row_retirement_reads_the_epoch_row_at_the_partition()
    {
        // #5605 review, S4: the WAL GC passes RowEpochUnread, so the partition reads the
        // leaf's epoch row and floors at it, exactly as for a clear that read it.
        var storage = new EnumerableMemoryGrainStorage();
        var row = await WalAppendFenceRows.ReadLeafEpochAsync(storage, FenceLeaf);
        (row.State ?? throw new InvalidOperationException("The row read returned no state.")).Epoch = 3;
        await WalAppendFenceRows.WriteAsync(storage, WalAppendFenceRows.LeafEpochGrainType, WalAppendFenceRows.LeafEpochKey(FenceLeaf), row);
        var grain = await CreateFencedGrainAsync(storage);

        var floor = await grain.RetireAppendEpochAsync(FenceLeaf, WalAppendFenceRows.RowEpochUnread, CancellationToken.None);
        var duplicate = await grain.ClaimAppendEpochAsync(FenceLeaf, 3, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(floor, Is.EqualTo(3), "the partition floored at the row it read");
            Assert.That(duplicate.Accepted, Is.False);
        });
    }

    [Test]
    public async Task An_unread_row_retirement_of_a_leaf_with_no_row_costs_one_read()
    {
        // #5605 review, S4: a leaf that never claimed, or whose clear already retired
        // it, costs the partition its one row read, and no floor or entry I/O.
        var storage = new CountingGrainStorage(new EnumerableMemoryGrainStorage());
        var grain = await CreateFencedGrainAsync(storage);

        var floor = await grain.RetireAppendEpochAsync(FenceLeaf, WalAppendFenceRows.RowEpochUnread, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(floor, Is.Zero);
            Assert.That(storage.Reads, Is.EqualTo(1), "only the epoch row is read");
            Assert.That(storage.Writes, Is.Zero);
        });
    }

    private sealed class CountingGrainStorage(IGrainStorage inner) : IGrainStorage
    {
        public int Reads { get; private set; }

        public int Writes { get; private set; }

        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            Reads++;
            return inner.ReadStateAsync(stateName, grainId, grainState);
        }

        public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            Writes++;
            return inner.WriteStateAsync(stateName, grainId, grainState);
        }

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState)
        {
            Writes++;
            return inner.ClearStateAsync(stateName, grainId, grainState);
        }
    }

    [Test]
    public async Task Retiring_a_leaf_with_no_entry_and_no_epoch_row_is_a_no_op()
    {
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateFencedGrainAsync(storage);

        var floor = await grain.RetireAppendEpochAsync(FenceLeaf, rowEpoch: 0, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(floor, Is.Zero, "neither an entry nor an epoch row: nothing to floor");
            Assert.That(storage.GrainIds(WalAppendFenceRows.FloorGrainType), Is.Empty);
        });
    }
}
