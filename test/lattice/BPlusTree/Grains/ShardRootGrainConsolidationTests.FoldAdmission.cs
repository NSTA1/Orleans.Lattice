using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>Issue #6987: how a fold's admission on its survivor begins and ends.</summary>
public partial class ShardRootGrainConsolidationTests
{
    [Test]
    public async Task AdmitFold_saves_one_admission_and_a_repeat_writes_nothing()
    {
        var h = CreateHarness();
        SealSlots(h, 1, 3);

        int[] slots = [1, 3, 5];
        Assert.That(await h.Grain.AdmitFoldAsync("fold-1", slots, VirtualShardCount), Is.True);
        slots[0] = 7;
        Assert.That(await h.Grain.AdmitFoldAsync("fold-1", [1, 3, 5], VirtualShardCount), Is.True);

        Assert.That(h.State.WriteCount, Is.EqualTo(1));
        AssertAdmission(h, "fold-1", 1, 3, 5);
    }

    [Test]
    public async Task AdmitFold_replaces_the_admission_of_another_fold()
    {
        var h = CreateHarness();
        SealSlots(h, 1, 3);
        await h.Grain.AdmitFoldAsync("fold-1", [1], VirtualShardCount);

        await h.Grain.AdmitFoldAsync("fold-2", [3], VirtualShardCount);

        AssertAdmission(h, "fold-2", 3);
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task AdmitFold_saves_nothing_when_no_slot_is_sealed_and_ends_an_old_admission(bool hasOld)
    {
        var h = CreateHarness();
        SealSlots(h, 1);
        if (hasOld) await h.Grain.AdmitFoldAsync("fold-1", [1], VirtualShardCount);

        Assert.That(await h.Grain.AdmitFoldAsync("fold-2", [3], VirtualShardCount), Is.False);

        Assert.That(h.State.State.FoldAdmission, Is.Null);
        Assert.That(h.State.WriteCount, Is.EqualTo(hasOld ? 2 : 0));
    }

    [Test]
    public async Task EndFoldAdmission_ends_only_the_named_fold()
    {
        var h = CreateHarness();
        SealSlots(h, 1);
        await h.Grain.AdmitFoldAsync("fold-1", [1], VirtualShardCount);

        await h.Grain.EndFoldAdmissionAsync("fold-0");
        AssertAdmission(h, "fold-1", 1);

        await h.Grain.EndFoldAdmissionAsync("fold-1");
        await h.Grain.EndFoldAdmissionAsync("fold-1");
        Assert.That(h.State.State.FoldAdmission, Is.Null);
        Assert.That(h.State.WriteCount, Is.EqualTo(2));
    }

    [Test]
    public async Task An_admission_whose_write_failed_is_written_again()
    {
        var h = CreateHarness();
        SealSlots(h, 1);

        h.State.ThrowOnWrite = new IOException("shard state write failed");
        Assert.ThrowsAsync<IOException>(() => h.Grain.AdmitFoldAsync("fold-1", [1], VirtualShardCount));
        Assert.That(h.State.State.FoldAdmission, Is.Null);
        await h.Grain.AdmitFoldAsync("fold-1", [1], VirtualShardCount);

        h.State.ThrowOnWrite = new IOException("shard state write failed");
        Assert.ThrowsAsync<IOException>(() => h.Grain.EndFoldAdmissionAsync("fold-1"));
        AssertAdmission(h, "fold-1", 1);
        await h.Grain.EndFoldAdmissionAsync("fold-1");
        Assert.That(h.State.State.FoldAdmission, Is.Null);
    }

    [Test]
    public async Task ReclaimSlots_ends_the_admission_in_its_own_write_and_repeats_both_after_a_failure()
    {
        var h = CreateHarness();
        SealSlots(h, 1, 3);
        await h.Grain.AdmitFoldAsync("fold-1", [1], VirtualShardCount);
        h.State.ThrowOnWrite = new IOException("shard state write failed");

        Assert.ThrowsAsync<IOException>(() => h.Grain.ReclaimSlotsAsync([1], VirtualShardCount));
        AssertAdmission(h, "fold-1", 1);
        var writes = h.State.WriteCount;

        await h.Grain.ReclaimSlotsAsync([1], VirtualShardCount);
        Assert.That(h.State.State.FoldAdmission, Is.Null);
        Assert.That(h.State.WriteCount, Is.EqualTo(writes + 1));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task ReclaimSlots_ends_the_admission_also_when_it_finds_no_seal(bool otherSlotSealed)
    {
        var h = CreateHarness();
        if (otherSlotSealed) SealSlots(h, 3);
        h.State.State.FoldAdmission = new FoldAdmission { OperationId = "fold-1", Slots = [1], VirtualShardCount = VirtualShardCount };

        Assert.That(await h.Grain.ReclaimSlotsAsync([1], VirtualShardCount), Is.Zero);

        Assert.That(h.State.State.FoldAdmission, Is.Null);
        Assert.That(h.State.WriteCount, Is.EqualTo(1));
    }

    [Test]
    public async Task ReclaimSlots_keeps_the_admission_of_a_fold_of_other_slots()
    {
        var h = CreateHarness();
        SealSlots(h, 1, 3);
        await h.Grain.AdmitFoldAsync("fold-1", [3], VirtualShardCount);

        await h.Grain.ReclaimSlotsAsync([1], VirtualShardCount);

        AssertAdmission(h, "fold-1", 3);
    }

    /// <summary>
    /// A prepare admitted before the end can still be on its way to the log, which refuses it only
    /// once the routing generation has been raised.
    /// </summary>
    [Test]
    public async Task The_end_of_an_admission_raises_the_routing_generation_once_and_a_failed_raise_is_repeated([Values] bool byReclaim)
    {
        var gate = Substitute.For<IWalAppendFenceGate>();
        gate.IsOpen.Returns(true);
        var h = CreateHarness(fenceGate: gate);
        var storage = new EnumerableMemoryGrainStorage();
        h.Grain.UseHandOffStorageForTesting(storage);
        var failing = false;
        var wal = Substitute.For<IWalShardGrain>();
        wal.ClaimRoutingGenerationAsync(Arg.Any<WalRoutingInitiator>(), Arg.Any<long>(), Arg.Any<CancellationToken>())
            .Returns(_ => failing
                ? Task.FromException<WalAppendFenceClaimResult>(new TimeoutException())
                : Task.FromResult(WalAppendFenceClaimResult.Accept(9)));
        h.Factory.GetGrain<IWalShardGrain>(Arg.Any<string>(), Arg.Any<string?>()).Returns(wal);
        SealSlots(h, 1);
        Task EndAsync() => byReclaim
            ? h.Grain.ReclaimSlotsAsync([1], VirtualShardCount)
            : h.Grain.EndFoldAdmissionAsync("fold-1");
        async Task<long> GenerationAsync() =>
            (await HandOffMarkerRows.ReadShardAsync(storage, TreeId, SurvivorShardIndex)).State?.RoutingGeneration ?? 0;

        await h.Grain.AdmitFoldAsync("fold-1", [1], VirtualShardCount);
        await h.Grain.AdmitFoldAsync("fold-1", [1], VirtualShardCount);
        var before = await GenerationAsync();
        Assert.That(wal.ReceivedCalls(), Is.Empty, "an admission that begins takes nothing away");

        failing = true;
        Assert.ThrowsAsync<TimeoutException>(EndAsync);
        failing = false;
        await EndAsync();
        var after = await GenerationAsync();
        wal.ClearReceivedCalls();
        await EndAsync();

        Assert.That(after, Is.GreaterThan(before));
        Assert.That(wal.ReceivedCalls(), Is.Empty, "raised once");
    }

    [Test]
    public void The_admission_calls_validate_their_arguments()
    {
        var h = CreateHarness();

        Assert.ThrowsAsync<ArgumentException>(() => h.Grain.AdmitFoldAsync("", [1], VirtualShardCount));
        Assert.ThrowsAsync<ArgumentNullException>(() => h.Grain.AdmitFoldAsync("fold-1", null!, VirtualShardCount));
        Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => h.Grain.AdmitFoldAsync("fold-1", [1], 0));
        Assert.ThrowsAsync<ArgumentException>(() => h.Grain.EndFoldAdmissionAsync(""));
    }

    private static void AssertAdmission(Harness h, string operationId, params int[] slots)
    {
        var admission = h.State.State.FoldAdmission;
        Assert.That(admission, Is.Not.Null);
        Assert.Multiple(() =>
        {
            Assert.That(admission!.OperationId, Is.EqualTo(operationId));
            Assert.That(admission.Slots, Is.EqualTo(slots));
            Assert.That(admission.VirtualShardCount, Is.EqualTo(VirtualShardCount));
        });
    }
}
