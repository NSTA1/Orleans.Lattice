using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issue #6914 (epic #6907): the replay gate's GC share yields first. While any
/// storage target sheds estate load the share is one slot, the sweep's
/// reserved slot, and the storage-pressure governor's withheld permits come out
/// of the GC share before the foreground's. With no shedding and no governor
/// withholding, admission is exactly as before.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class StarvationReplayShareCapTests
{
    private const BPlusLeafGrain.StarvationDriveOrigin Sweep = BPlusLeafGrain.StarvationDriveOrigin.WalGcSweep;
    private const BPlusLeafGrain.StarvationDriveOrigin Timer = BPlusLeafGrain.StarvationDriveOrigin.CoverageLagTimer;

    [TearDown]
    public void Reset() => BPlusLeafGrain.ResetReplayConcurrencyGateForTest();

    [TestCase(1, 0, 0)]
    [TestCase(4, 0, 0)]
    [TestCase(6, 2, 1)]
    [TestCase(32, 0, 0)]
    [TestCase(32, 4, 4)]
    public void StarvationReplayShare_is_one_slot_while_any_target_sheds(int ceiling, int withheld, int storageWithheld)
        => Assert.That(BPlusLeafGrain.StarvationReplayShare(ceiling, withheld, storageWithheld, shedding: true), Is.EqualTo(1));

    /// <summary>
    /// The expected widths are spelled out, not read back from the code: the GC
    /// share loses the governor's permits, and the foreground keeps what it would
    /// have had without them, until the share reaches its floor of one.
    /// </summary>
    [TestCase(5, 1, 1, 1, 3)]
    [TestCase(6, 2, 2, 1, 3)]
    [TestCase(8, 2, 2, 2, 4)]
    [TestCase(8, 3, 1, 2, 3)]
    [TestCase(32, 4, 4, 12, 16)]
    [TestCase(6, 5, 5, 1, 0)]
    public void StarvationReplayShare_takes_the_governors_withholding_from_the_gc_share_first(
        int ceiling, int withheld, int storageWithheld, int share, int foreground)
    {
        var actual = BPlusLeafGrain.StarvationReplayShare(ceiling, withheld, storageWithheld, shedding: false);
        Assert.Multiple(() =>
        {
            Assert.That(actual, Is.EqualTo(share), "the GC share must lose the governor's permits first");
            Assert.That(BPlusLeafGrain.CirculatingReplayPermits(ceiling, withheld) - actual, Is.EqualTo(foreground),
                "the foreground keeps its half of the permits that circulate without the governor's withholding");
        });
    }

    [Test]
    public void StarvationReplayShare_without_shedding_or_governor_withholding_is_the_share_before_estate_load_shedding()
    {
        for (var ceiling = 1; ceiling <= 64; ceiling++)
        {
            for (var withheld = 0; withheld <= ceiling; withheld++)
            {
                Assert.That(
                    BPlusLeafGrain.StarvationReplayShare(ceiling, withheld, storageWithheld: 0, shedding: false),
                    Is.EqualTo(BPlusLeafGrain.StarvationReplayLimit(
                        BPlusLeafGrain.CirculatingReplayPermits(ceiling, withheld), Sweep)),
                    $"ceiling {ceiling}, withheld {withheld}: a Normal silo with no governor withholding must size the share as before");
            }
        }
    }

    [TestCase(1, 1, 1)]
    [TestCase(2, 2, 1)]
    [TestCase(3, 3, 2)]
    public void StarvationReplayLimitForShare_keeps_the_last_slot_from_the_timer_unless_the_share_is_one_slot(
        int share, int sweepLimit, int timerLimit)
    {
        Assert.Multiple(() =>
        {
            Assert.That(BPlusLeafGrain.StarvationReplayLimitForShare(share, Sweep), Is.EqualTo(sweepLimit));
            Assert.That(BPlusLeafGrain.StarvationReplayLimitForShare(share, Timer), Is.EqualTo(timerLimit),
                "at a one-slot share the timer's limit is the slot itself, not zero");
        });
    }

    /// <summary>
    /// The SheddingShareCap property of the WalGcStarvationDrive model: while a
    /// target sheds, a drive of either origin is admitted only into an empty
    /// share, and a coverage-lag timer drive yields the slot to a refused sweep
    /// drive although five permits are free.
    /// </summary>
    [Test]
    public void While_shedding_a_drive_is_admitted_only_into_an_empty_share_and_a_timer_yields_to_a_refused_sweep()
    {
        BPlusLeafGrain.SeedReplayAdmissionStateForTest(ceiling: 6, queued: 0);
        BPlusLeafGrain.SeedEstateLoadGateForTest(Gate(enabled: true, shedding: true));
        using var gate = new SemaphoreSlim(6, 6);

        Assert.That(BPlusLeafGrain.SweepStarvationShare, Is.EqualTo(1), "the WAL GC scheduler's fan-out is one touch while shedding");
        Assert.That(BPlusLeafGrain.TryAcquireStarvationReplayPermit(gate, Sweep), Is.True, "an empty share admits the sweep");
        try
        {
            Assert.Multiple(() =>
            {
                Assert.That(BPlusLeafGrain.TryAcquireStarvationReplayPermit(gate, Sweep, out var sweepReserve), Is.False,
                    "a second sweep drive is refused: the share is one slot although five permits are free");
                Assert.That(sweepReserve, Is.False, "a full share, not the timer's reservation");
                Assert.That(BPlusLeafGrain.TryAcquireStarvationReplayPermit(gate, Timer), Is.False,
                    "a timer drive is refused while the share is held");
            });
        }
        finally
        {
            BPlusLeafGrain.ReleaseStarvationReplayPermit(gate);
        }

        Assert.Multiple(() =>
        {
            Assert.That(BPlusLeafGrain.TryAcquireStarvationReplayPermit(gate, Timer, out var yielded), Is.False,
                "the slot is free, but a sweep drive was refused it: the timer leaves it for the sweep's retry");
            Assert.That(yielded, Is.True, "the yield is the sweep's reservation");
        });

        Assert.That(BPlusLeafGrain.TryAcquireStarvationReplayPermit(gate, Sweep), Is.True, "the sweep's retry takes the slot");
        BPlusLeafGrain.ReleaseStarvationReplayPermit(gate);

        Assert.That(BPlusLeafGrain.TryAcquireStarvationReplayPermit(gate, Timer), Is.True,
            "with no sweep refusal outstanding a timer drive is admitted into the empty one-slot share");
        try
        {
            Assert.That(BPlusLeafGrain.TryAcquireStarvationReplayPermit(gate, Sweep), Is.False,
                "and then the share is full for the sweep too");
        }
        finally
        {
            BPlusLeafGrain.ReleaseStarvationReplayPermit(gate);
        }

        Assert.That(gate.CurrentCount, Is.EqualTo(6), "every permit must come back");
    }

    [Test]
    public void When_shedding_ends_the_share_is_sized_from_the_permits_in_circulation_again()
    {
        BPlusLeafGrain.SeedReplayAdmissionStateForTest(ceiling: 6, queued: 0);
        var estate = Gate(enabled: true, shedding: true);
        BPlusLeafGrain.SeedEstateLoadGateForTest(estate);
        Assert.That(BPlusLeafGrain.SweepStarvationShare, Is.EqualTo(1), "precondition: shedding caps the share");

        estate.IsAnyTargetShedding.Returns(false);
        using var gate = new SemaphoreSlim(6, 6);
        var timers = 0;
        while (BPlusLeafGrain.TryAcquireStarvationReplayPermit(gate, Timer))
            timers++;

        try
        {
            Assert.Multiple(() =>
            {
                Assert.That(BPlusLeafGrain.SweepStarvationShare, Is.EqualTo(3), "six circulate, so the share is three again");
                Assert.That(timers, Is.EqualTo(2), "and the timer stops one short of it, as before");
            });
        }
        finally
        {
            for (var i = 0; i < timers; i++)
                BPlusLeafGrain.ReleaseStarvationReplayPermit(gate);
        }
    }

    /// <summary>
    /// The governor-first rule at the gate: five configured, one withheld by the
    /// storage governor, four circulating. Before #6914 the GC drives could hold
    /// two of the four, leaving the foreground two; now they hold one, and the
    /// foreground keeps the three it would have had without the governor.
    /// </summary>
    [Test]
    public void Governor_withholding_comes_out_of_the_gc_share_before_the_foreground_share()
    {
        const int Ceiling = 5;
        BPlusLeafGrain.SeedReplayAdmissionStateForTest(Ceiling, queued: 0);
        BPlusLeafGrain.SeedWithheldReplayPermitsForTest(1);
        BPlusLeafGrain.SeedStorageWithheldReplayPermitsForTest(1);
        BPlusLeafGrain.SeedEstateLoadGateForTest(Gate(enabled: true, shedding: false));
        using var gate = new SemaphoreSlim(Ceiling - 1, Ceiling);

        var sweeps = AcquireAll(gate, Sweep);
        try
        {
            Assert.Multiple(() =>
            {
                Assert.That(sweeps, Is.EqualTo(1), "the governor's permit comes out of the GC share");
                Assert.That(gate.CurrentCount, Is.EqualTo(3), "the foreground keeps three of the four circulating");
            });
        }
        finally
        {
            for (var i = 0; i < sweeps; i++)
                BPlusLeafGrain.ReleaseStarvationReplayPermit(gate);
        }

        Assert.That(gate.CurrentCount, Is.EqualTo(Ceiling - 1), "every permit must come back");
    }

    /// <summary>
    /// <see cref="LatticeOptions.EstateLoadSheddingEnabled"/> off, or no gate
    /// published at all, sizes the share exactly as before #6914, whatever the
    /// gate reports and whatever the governor withholds.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public void Without_an_enabled_estate_load_gate_the_share_is_sized_as_before(bool publishDisabledGate)
    {
        const int Ceiling = 5;
        BPlusLeafGrain.SeedReplayAdmissionStateForTest(Ceiling, queued: 0);
        BPlusLeafGrain.SeedWithheldReplayPermitsForTest(1);
        BPlusLeafGrain.SeedStorageWithheldReplayPermitsForTest(1);
        BPlusLeafGrain.SeedEstateLoadGateForTest(publishDisabledGate ? Gate(enabled: false, shedding: true) : null);
        using var gate = new SemaphoreSlim(Ceiling - 1, Ceiling);

        var sweeps = AcquireAll(gate, Sweep);
        try
        {
            Assert.Multiple(() =>
            {
                Assert.That(sweeps, Is.EqualTo(2), "half of the four circulating, as before");
                Assert.That(BPlusLeafGrain.SweepStarvationShare, Is.EqualTo(2));
            });
        }
        finally
        {
            for (var i = 0; i < sweeps; i++)
                BPlusLeafGrain.ReleaseStarvationReplayPermit(gate);
        }
    }

    [Test]
    public void ResetReplayConcurrencyGateForTest_clears_the_published_estate_load_gate()
    {
        BPlusLeafGrain.SeedReplayAdmissionStateForTest(ceiling: 6, queued: 0);
        BPlusLeafGrain.SeedEstateLoadGateForTest(Gate(enabled: true, shedding: true));
        Assert.That(BPlusLeafGrain.SweepStarvationShare, Is.EqualTo(1), "precondition");

        BPlusLeafGrain.ResetReplayConcurrencyGateForTest();
        BPlusLeafGrain.SeedReplayAdmissionStateForTest(ceiling: 6, queued: 0);

        Assert.That(BPlusLeafGrain.SweepStarvationShare, Is.EqualTo(3),
            "a gate left published would cap every later fixture's share in this process");
    }

    private static int AcquireAll(SemaphoreSlim gate, BPlusLeafGrain.StarvationDriveOrigin origin)
    {
        var acquired = 0;
        while (BPlusLeafGrain.TryAcquireStarvationReplayPermit(gate, origin))
            acquired++;
        return acquired;
    }

    private static IEstateLoadGate Gate(bool enabled, bool shedding)
    {
        var gate = Substitute.For<IEstateLoadGate>();
        gate.IsEnabled.Returns(enabled);
        gate.IsAnyTargetShedding.Returns(shedding);
        return gate;
    }
}
