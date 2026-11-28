using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Detectors for the WAL shard's side of the pre-arm class and the arm (#5833, revision
/// 2): a pre-arm append needs no entry and writes no row but is fenced by its routing
/// generation; it never raises the shared unstamped watermark unless it carries no
/// generation; every leaf-authored record is attributed to its activation, so an arm's
/// foreign high covers every other activation's records, stamped or pre-arm; the
/// attribution resets at activation and folds conservatively; and the arm resolves a
/// deferred close's generation, never refused below one already loaded.
/// </summary>
public partial class WalShardGrainTests
{
    private static readonly Guid ActivationA = new("aaaaaaaa-0000-0000-0000-000000000001");
    private static readonly Guid ActivationB = new("bbbbbbbb-0000-0000-0000-000000000002");
    private static readonly WalRoutingInitiator PreArmRoot = WalRoutingInitiator.ShardRoot(0);

    private static WalAppendStamp PreArmStamp(Guid activation, long generation) =>
        WalAppendStamp.PreArm(FenceLeaf, activation) with { Initiator = PreArmRoot, Generation = generation };

    [Test]
    public async Task A_pre_arm_append_is_admitted_with_no_entry_and_writes_no_fence_row()
    {
        var storage = new EnumerableMemoryGrainStorage();
        var grain = await CreateFencedGrainAsync(storage);

        var single = await grain.AppendStampedAsync(MakeEntry("a"), PreArmStamp(ActivationA, 1), CancellationToken.None);
        var batch = await grain.AppendBatchStampedAsync(new[] { MakeEntry("b"), MakeEntry("c") }, PreArmStamp(ActivationA, 1), CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(single.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted));
            Assert.That(batch.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted));
            Assert.That(batch.AdmittedCount, Is.EqualTo(2));
            Assert.That(storage.GrainIds(WalAppendFenceRows.EntryGrainType), Is.Empty, "a pre-arm append claimed an entry");
            Assert.That(storage.GrainIds(WalAppendFenceRows.DirectoryPageGrainType), Is.Empty, "a pre-arm append listed its leaf");
            Assert.That(storage.GrainIds(WalAppendFenceRows.GenerationGrainType), Is.Empty, "a pre-arm append claimed its generation");
        });
    }

    [Test]
    public async Task A_pre_arm_append_under_a_re_claimed_generation_or_at_the_floor_is_refused()
    {
        // PreArmSkipsGeneration and ForeignPreArmAfterReceiverArmed: the pre-arm class is
        // fenced by its routing generation exactly as a stamped append is.
        var storage = new EnumerableMemoryGrainStorage();
        await WalAppendFenceRows.RaiseRoutingFloorsAsync(storage, TreeId, new Dictionary<WalRoutingInitiator, long> { [PreArmRoot] = 2 });
        var grain = await CreateFencedGrainAsync(storage);
        var before = await grain.GetNextSequenceAsync(CancellationToken.None);

        var atFloor = await grain.AppendStampedAsync(MakeEntry("a"), PreArmStamp(ActivationA, 2), CancellationToken.None);
        var reclaim = await grain.ClaimRoutingGenerationAsync(PreArmRoot, 4, CancellationToken.None);
        var beforeReclaim = await grain.AppendStampedAsync(MakeEntry("b"), PreArmStamp(ActivationA, 3), CancellationToken.None);
        var after = await grain.GetNextSequenceAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(atFloor.Outcome, Is.EqualTo(WalAppendFenceOutcome.StaleGeneration), "a straddler at the floor was admitted pre-arm");
            Assert.That(reclaim.Accepted, Is.True);
            Assert.That(beforeReclaim.Outcome, Is.EqualTo(WalAppendFenceOutcome.StaleGeneration), "a write admitted before a re-claim was admitted pre-arm after it");
            Assert.That(after, Is.EqualTo(before), "a refused pre-arm append allocated an offset");
        });
    }

    [Test]
    public async Task A_routed_pre_arm_append_never_raises_the_shared_watermark_and_an_unrouted_one_does()
    {
        // PreArmSharedWatermark and UnroutedWriteAsPreArm (C4).
        var grain = await CreateFencedGrainAsync(new EnumerableMemoryGrainStorage());
        var start = grain.UnstampedWatermarkForTesting;

        var routed = await grain.AppendStampedAsync(MakeEntry("a"), PreArmStamp(ActivationA, 1), CancellationToken.None);
        var afterRouted = grain.UnstampedWatermarkForTesting;
        var unrouted = await grain.AppendStampedAsync(MakeEntry("b"), WalAppendStamp.PreArm(FenceLeaf, ActivationA), CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(routed.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted));
            Assert.That(afterRouted, Is.EqualTo(start), "a routed pre-arm record raised the shared watermark");
            Assert.That(unrouted.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted), "an unrouted pre-arm record was rejected rather than admitted unstamped");
            Assert.That(grain.UnstampedWatermarkForTesting, Is.EqualTo(unrouted.Offset), "an unrouted pre-arm record did not raise the shared watermark");
        });
    }

    [Test]
    public async Task The_foreign_high_counts_every_other_activation_s_records_stamped_or_pre_arm()
    {
        // ForeignHighIgnoreOtherToken and ForeignHighIgnoresEarlierStampedEpoch (B1).
        var grain = await CreateFencedGrainAsync(new EnumerableMemoryGrainStorage());
        var start = grain.ForeignHighForTesting(FenceLeaf, ActivationB);

        var preArmA = await grain.AppendStampedAsync(MakeEntry("a"), PreArmStamp(ActivationA, 1), CancellationToken.None);
        var preArmB = await grain.AppendStampedAsync(MakeEntry("b"), PreArmStamp(ActivationB, 1), CancellationToken.None);
        var foreignToAAfterB = grain.ForeignHighForTesting(FenceLeaf, ActivationA);
        await grain.ClaimAppendEpochAsync(FenceLeaf, 1, CancellationToken.None);
        var stampedA = await grain.AppendStampedAsync(MakeEntry("c"), WalAppendStamp.ForLeaf(FenceLeaf, 1, ActivationA), CancellationToken.None);
        var third = Guid.NewGuid();

        Assert.Multiple(() =>
        {
            Assert.That(start, Is.LessThan(preArmA.Offset), "precondition: nothing attributed before the first append");
            Assert.That(foreignToAAfterB, Is.EqualTo(preArmB.Offset));
            Assert.That(grain.ForeignHighForTesting(FenceLeaf, ActivationB), Is.EqualTo(stampedA.Offset),
                "an earlier activation's stamped record is missing from the next activation's foreign high");
            Assert.That(grain.ForeignHighForTesting(FenceLeaf, ActivationA), Is.EqualTo(preArmB.Offset), "an activation's own records counted as foreign");
            Assert.That(grain.ForeignHighForTesting(FenceLeaf, third), Is.EqualTo(stampedA.Offset));
        });
    }

    [Test]
    public async Task A_fold_evicts_the_older_half_of_the_leaf_authors_and_floors_only_to_it()
    {
        // Review S2: one shard serves a whole (tree, partition), so a table past the bound
        // must not fold every leaf into the newest record's floor.
        var grain = await CreateFencedGrainAsync(new EnumerableMemoryGrainStorage());
        var leaves = Enumerable.Range(1, 4).Select(i => new Guid(i, 0, 0, new byte[8])).ToArray();
        var offsets = new long[leaves.Length];
        for (var i = 0; i < leaves.Length; i++)
        {
            var stamp = WalAppendStamp.PreArm(leaves[i], ActivationA) with { Initiator = PreArmRoot, Generation = 1 };
            offsets[i] = (await grain.AppendStampedAsync(MakeEntry($"k{i}"), stamp, CancellationToken.None)).Offset;
        }

        var restartFloor = grain.ForeignHighForTesting(Guid.NewGuid(), ActivationA);
        grain.FoldLeafAuthorsForTesting();

        Assert.Multiple(() =>
        {
            Assert.That(grain.LeafAuthorCountForTesting, Is.EqualTo(2), "a fold dropped more than the older half");
            Assert.That(grain.LeafAuthorFoldsForTesting, Is.EqualTo(1));
            Assert.That(grain.ForeignHighForTesting(leaves[0], ActivationB), Is.EqualTo(offsets[0]),
                "an evicted leaf's foreign high is exactly its own evicted high");
            Assert.That(grain.ForeignHighForTesting(leaves[3], ActivationB), Is.EqualTo(offsets[3]),
                "a kept leaf's foreign high was lost");
            Assert.That(grain.ForeignHighForTesting(leaves[2], ActivationA), Is.EqualTo(restartFloor),
                "an eviction held back a leaf it did not evict");
        });
    }

    [Test]
    public async Task A_large_fold_holds_back_no_leaf_it_did_not_evict()
    {
        // #6166: at 6M keys every partition's table folded 8,192 leaves into 1,024 shared
        // floors, raising every one, so every leaf's cut owed a catch-up to near the fold.
        var grain = await CreateFencedGrainAsync(new EnumerableMemoryGrainStorage());
        var restartFloor = grain.ForeignHighForTesting(Guid.NewGuid(), ActivationA);
        var offsets = new Dictionary<Guid, long>();

        async Task AppendAndFoldAsync(int round, int leaves)
        {
            for (var i = 0; i < leaves; i++)
            {
                var leaf = new Guid(i, (short)round, 6166, new byte[8]);
                var stamp = WalAppendStamp.PreArm(leaf, ActivationA) with { Initiator = PreArmRoot, Generation = 1 };
                offsets[leaf] = (await grain.AppendStampedAsync(MakeEntry($"r{round}-{i}"), stamp, CancellationToken.None)).Offset;
            }

            grain.FoldLeafAuthorsForTesting();
        }

        await AppendAndFoldAsync(1, 600);
        await AppendAndFoldAsync(2, 600);
        var held = Enumerable.Range(0, 2000)
            .Select(i => new Guid(i, 0, 7777, new byte[8]))
            .Count(probe => grain.ForeignHighForTesting(probe, ActivationA) > restartFloor);
        var dropped = offsets.Where(o => grain.ForeignHighForTesting(o.Key, ActivationB) < o.Value).Select(o => o.Key).ToList();

        Assert.Multiple(() =>
        {
            Assert.That(grain.EvictedLeafCountForTesting, Is.GreaterThan(500), "precondition: the folds evicted hundreds of leaves");
            Assert.That(dropped, Is.Empty, "a fold lost an evicted leaf's foreign record");
            Assert.That(held, Is.Zero, "a leaf no fold evicted is held back by another leaf's eviction");
        });
    }

    [Test]
    public async Task A_leaf_evicted_twice_keeps_its_higher_evicted_high()
    {
        var grain = await CreateFencedGrainAsync(new EnumerableMemoryGrainStorage());
        var leaf = new Guid(1, 6166, 2, new byte[8]);
        var newer = new Guid(2, 6166, 2, new byte[8]);
        WalAppendStamp Stamp(Guid l) => WalAppendStamp.PreArm(l, ActivationA) with { Initiator = PreArmRoot, Generation = 1 };

        await grain.AppendStampedAsync(MakeEntry("a"), Stamp(leaf), CancellationToken.None);
        await grain.AppendStampedAsync(MakeEntry("b"), Stamp(newer), CancellationToken.None);
        grain.FoldLeafAuthorsForTesting();
        var second = await grain.AppendStampedAsync(MakeEntry("c"), Stamp(leaf), CancellationToken.None);
        await grain.AppendStampedAsync(MakeEntry("d"), Stamp(newer), CancellationToken.None);
        grain.FoldLeafAuthorsForTesting();
        grain.FoldLeafAuthorsForTesting();

        Assert.Multiple(() =>
        {
            Assert.That(grain.EvictedLeafCountForTesting, Is.EqualTo(2), "a re-evicted leaf was recorded twice");
            Assert.That(grain.ForeignHighForTesting(leaf, ActivationB), Is.EqualTo(second.Offset),
                "a second eviction lost the leaf's higher record");
        });
    }

    [Test]
    public async Task An_eviction_raises_only_the_evicted_leafs_floor()
    {
        // #5851 (O2b), #6166: a leaf reads only its own evicted high, so an eviction holds
        // back the evicted leaf and no other - not even one its id hashes alongside.
        var grain = await CreateFencedGrainAsync(new EnumerableMemoryGrainStorage());
        int Bit(Guid leaf) => WalShardGrain.LeafAuthorBucket(leaf, 64);
        Guid Find(Func<Guid, bool> wanted)
        {
            for (var i = 1; ; i++)
            {
                var candidate = new Guid(i, 5851, 0, new byte[8]);
                if (wanted(candidate))
                {
                    return candidate;
                }
            }
        }

        var evicted = Find(_ => true);
        var kept = Find(g => Bit(g) != Bit(evicted));
        var sharer = Find(g => g != evicted && Bit(g) == Bit(evicted));
        var restartFloor = grain.ForeignHighForTesting(sharer, ActivationA);

        var evictedRecord = await grain.AppendStampedAsync(
            MakeEntry("evicted"), WalAppendStamp.PreArm(evicted, ActivationA) with { Initiator = PreArmRoot, Generation = 1 }, CancellationToken.None);
        var keptRecord = await grain.AppendStampedAsync(
            MakeEntry("kept"), WalAppendStamp.PreArm(kept, ActivationA) with { Initiator = PreArmRoot, Generation = 1 }, CancellationToken.None);
        grain.FoldLeafAuthorsForTesting();

        Assert.Multiple(() =>
        {
            Assert.That(grain.LeafAuthorCountForTesting, Is.EqualTo(1), "precondition: the fold evicted the lower entry only");
            Assert.That(restartFloor, Is.LessThan(evictedRecord.Offset), "precondition: the restart floor is below both records");
            Assert.That(grain.ForeignHighForTesting(evicted, ActivationB), Is.EqualTo(evictedRecord.Offset),
                "an eviction dropped the evicted leaf's foreign record");
            Assert.That(grain.ForeignHighForTesting(sharer, ActivationB), Is.EqualTo(restartFloor),
                "a leaf sharing the evicted leaf's filter bit was held back to its record");
            Assert.That(grain.ForeignHighForTesting(kept, ActivationA), Is.EqualTo(restartFloor),
                "a kept leaf was held back to the evicted record");
            Assert.That(grain.ForeignHighForTesting(kept, ActivationB), Is.EqualTo(keptRecord.Offset));
        });
    }
    [Test]
    public async Task The_foreign_high_resets_below_the_recovered_head_and_never_drops_on_a_fold()
    {
        // PreArmWatermarkNotReset and EvictionDropsForeignHigh.
        var storage = new EnumerableMemoryGrainStorage();
        var provider = new InMemoryWalStorageProvider();
        var grain = await CreateFencedGrainAsync(storage, provider);
        var record = await grain.AppendStampedAsync(MakeEntry("a"), PreArmStamp(ActivationB, 1), CancellationToken.None);

        grain.FoldLeafAuthorsForTesting();
        var afterFold = grain.ForeignHighForTesting(FenceLeaf, ActivationA);
        var restarted = await CreateFencedGrainAsync(storage, provider);

        Assert.Multiple(() =>
        {
            Assert.That(afterFold, Is.GreaterThanOrEqualTo(record.Offset), "a fold dropped a foreign record");
            Assert.That(restarted.ForeignHighForTesting(FenceLeaf, ActivationA), Is.GreaterThanOrEqualTo(record.Offset),
                "a restart forgot a foreign record below the recovered head");
            Assert.That(restarted.LeafAuthorCountForTesting, Is.Zero);
        });
    }

    [Test]
    public async Task A_stamped_append_reports_a_foreign_pre_arm_record_of_its_own_leaf()
    {
        // DuplicatePreArmUnreported: a never-claimed duplicate's pre-arm record, allocated
        // after this activation armed, is reported on this activation's next own append.
        var grain = await CreateFencedGrainAsync(new EnumerableMemoryGrainStorage());
        var arm = await grain.ArmAppendEpochAsync(FenceLeaf, 1, ActivationA, WalRoutingInitiator.None, 0, CancellationToken.None);
        var duplicate = await grain.AppendStampedAsync(MakeEntry("dup"), PreArmStamp(ActivationB, 1), CancellationToken.None);
        var own = await grain.AppendStampedAsync(MakeEntry("own"), WalAppendStamp.ForLeaf(FenceLeaf, 1, ActivationA), CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(arm.Accepted, Is.True);
            Assert.That(duplicate.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted), "a pre-arm append is admitted after another activation armed");
            Assert.That(own.UnstampedWatermark, Is.GreaterThanOrEqualTo(duplicate.Offset), "the duplicate's record went unreported to the armed activation");
        });
    }

    [Test]
    public async Task An_arm_returns_the_foreign_high_read_after_its_raise()
    {
        var grain = await CreateFencedGrainAsync(new EnumerableMemoryGrainStorage());
        var foreign = await grain.AppendStampedAsync(MakeEntry("b"), PreArmStamp(ActivationB, 1), CancellationToken.None);
        var own = await grain.AppendStampedAsync(MakeEntry("a"), PreArmStamp(ActivationA, 1), CancellationToken.None);

        var arm = await grain.ArmAppendEpochAsync(FenceLeaf, 1, ActivationA, WalRoutingInitiator.None, 0, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(arm.Accepted, Is.True);
            Assert.That(arm.ForeignHigh, Is.EqualTo(foreign.Offset), "the arm's foreign high missed another activation's record or counted its own");
            Assert.That(arm.Head, Is.GreaterThan(own.Offset));
            Assert.That(arm.ReclaimHead, Is.EqualTo(-1));
        });
    }

    [Test]
    public async Task An_arm_resolves_a_deferred_generation_so_a_write_admitted_before_it_is_refused()
    {
        // ReceiverArmBelowDeferredReclaimHead and ArmWithoutGenerationReclaim (C2): the
        // arm re-claims the deferred generation, after which the old one is refused, and
        // returns the re-claim's head.
        var grain = await CreateFencedGrainAsync(new EnumerableMemoryGrainStorage());
        var straddler = await grain.AppendStampedAsync(MakeEntry("old"), PreArmStamp(ActivationB, 1), CancellationToken.None);

        var arm = await grain.ArmAppendEpochAsync(FenceLeaf, 1, ActivationA, PreArmRoot, 2, CancellationToken.None);
        var late = await grain.AppendStampedAsync(MakeEntry("late"), PreArmStamp(ActivationB, 1), CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(arm.Accepted, Is.True);
            Assert.That(arm.ReclaimHead, Is.GreaterThan(straddler.Offset), "a record admitted before the re-claim lies at or above its head");
            Assert.That(late.Outcome, Is.EqualTo(WalAppendFenceOutcome.StaleGeneration), "the deferred generation was not re-claimed by the arm");
        });
    }

    [Test]
    public async Task An_arm_resolving_a_deferred_generation_below_a_loaded_one_takes_the_current_head()
    {
        // DeferredHeadRefusedBelowLoaded (C5): a later close re-claimed g'' > g' first.
        var grain = await CreateFencedGrainAsync(new EnumerableMemoryGrainStorage());
        await grain.ClaimRoutingGenerationAsync(PreArmRoot, 5, CancellationToken.None);
        var before = await grain.GetNextSequenceAsync(CancellationToken.None);

        var arm = await grain.ArmAppendEpochAsync(FenceLeaf, 1, ActivationA, PreArmRoot, 3, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(arm.Accepted, Is.True, "an arm resolving a deferred generation below the loaded one was refused");
            Assert.That(arm.ReclaimHead, Is.GreaterThanOrEqualTo(before));
            Assert.That(arm.ReclaimGeneration, Is.EqualTo(5),
                "review N2: the arm reported the generation it was asked for, not the one it claimed, so a close deferred between them stays held");
        });
    }

    [Test]
    public async Task An_arm_reports_the_deferred_generation_it_re_claimed()
    {
        var grain = await CreateFencedGrainAsync(new EnumerableMemoryGrainStorage());

        var deferred = await grain.ArmAppendEpochAsync(FenceLeaf, 1, ActivationA, PreArmRoot, 2, CancellationToken.None);
        var plain = await grain.ArmAppendEpochAsync(OtherFenceLeaf, 1, ActivationB, WalRoutingInitiator.None, 0, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(deferred.ReclaimGeneration, Is.EqualTo(2));
            Assert.That(plain.ReclaimHead, Is.EqualTo(-1));
            Assert.That(plain.ReclaimGeneration, Is.Zero, "an arm with no deferred generation reported one");
        });
    }

    [Test]
    public async Task A_cold_load_racing_a_purge_retirement_installs_the_raised_floor()
    {
        // StraddlerBelowInitRoutingWalIgnoresFloor (R, 676f389a's trace): a cold load
        // reads the entry's row before a purge retires it, and lands after. The floor is
        // taken when the load installs, not when it read, so the retired generation is
        // never re-loaded and a straddler under it stays refused.
        var inner = new EnumerableMemoryGrainStorage();
        var seed = await CreateFencedGrainAsync(inner);
        await seed.ClaimRoutingGenerationAsync(PreArmRoot, 2, CancellationToken.None);
        var storage = new HeldFirstReadStorage(inner, WalAppendFenceRows.GenerationGrainType);
        var grain = await CreateFencedGrainAsync(storage);

        var load = grain.AppendStampedAsync(MakeEntry("s"), PreArmStamp(ActivationA, 2), CancellationToken.None);
        await storage.FirstReadDone.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await grain.RetireRoutingGenerationsAsync(shardCount: 1, CancellationToken.None);
        storage.Release.TrySetResult();
        var first = await load;
        var straddler = await grain.AppendStampedAsync(MakeEntry("t"), PreArmStamp(ActivationA, 2), CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(first.Outcome, Is.EqualTo(WalAppendFenceOutcome.StaleGeneration), "the load re-installed a generation the purge retired");
            Assert.That(straddler.Outcome, Is.EqualTo(WalAppendFenceOutcome.StaleGeneration));
        });
    }

    [Test]
    public async Task A_second_arm_after_one_raise_writes_no_generation_row()
    {
        // PreArmHigherGenerationClaims (C1 cost witness): one generation row write per
        // (raise, partition), however many receivers arm after it.
        var storage = new SlowRowStorage(new EnumerableMemoryGrainStorage(), WalAppendFenceRows.GenerationGrainType);
        var grain = await CreateFencedGrainAsync(storage);
        await grain.ClaimRoutingGenerationAsync(PreArmRoot, 1, CancellationToken.None);
        var before = storage.Writes;

        var first = await grain.ArmAppendEpochAsync(FenceLeaf, 1, ActivationA, PreArmRoot, 2, CancellationToken.None);
        var afterFirst = storage.Writes;
        var second = await grain.ArmAppendEpochAsync(OtherFenceLeaf, 1, ActivationB, PreArmRoot, 2, CancellationToken.None);
        var pre = await grain.AppendStampedAsync(MakeEntry("p"), PreArmStamp(ActivationB, 3), CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(first.Accepted && second.Accepted, Is.True);
            Assert.That(afterFirst - before, Is.EqualTo(1), "the first arm after the raise did not re-claim it once");
            Assert.That(storage.Writes, Is.EqualTo(afterFirst), "a later arm re-wrote the generation row");
            Assert.That(second.ReclaimHead, Is.GreaterThanOrEqualTo(first.ReclaimHead));
            Assert.That(pre.Outcome, Is.EqualTo(WalAppendFenceOutcome.Admitted));
            Assert.That(storage.Writes, Is.EqualTo(afterFirst), "a pre-arm append above the loaded generation claimed it");
        });
    }
}
