using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Issues #6863 and #6865: the shard root's leaf-dispatch retry covered a bare
/// <see cref="TimeoutException"/> or <see cref="IOException"/> from the WAL path.
/// Now that the WAL path surfaces those as typed refusals, the retry must still
/// cover them, except a host shutdown, which the caller should abandon.
/// </summary>
[TestFixture]
public class ShardRootGrainStorageFaultRetryTests
{
    [TestCase(LatticeSaturationSource.WalStorageFault)]
    [TestCase(LatticeSaturationSource.WalShardRefusal)]
    [TestCase(LatticeSaturationSource.WalAdmission)]
    [TestCase(LatticeSaturationSource.ReplayPermitAdmission)]
    public void A_wal_deadline_refusal_is_retried_as_its_timeout_was(LatticeSaturationSource source)
        => Assert.That(
            ShardRootGrain.IsRetriedStorageFault(new LatticeSaturatedException("refused", "t", source, new TimeoutException("deadline"))),
            Is.True);

    [Test]
    public void A_storage_fault_carrying_an_io_fault_is_retried_as_the_io_fault_was()
        => Assert.That(
            ShardRootGrain.IsRetriedStorageFault(new LatticeSaturatedException(
                "refused", "t", LatticeSaturationSource.WalStorageFault, new IOException("500"))),
            Is.True);

    [Test]
    public void Refusals_the_retry_did_not_cover_before_are_not_retried()
        => Assert.Multiple(() =>
        {
            // The writer's saturation gate refusal has no deadline inside it; retrying it
            // would re-fan a batch into a saturated tree (#3348).
            Assert.That(ShardRootGrain.IsRetriedStorageFault(
                new LatticeSaturatedException("refused", "t", LatticeSaturationSource.WalAdmission)), Is.False);
            Assert.That(ShardRootGrain.IsRetriedStorageFault(
                new LatticeSaturatedException("refused", "t", LatticeSaturationSource.ReplayPermitAdmission)), Is.False,
                "a replay admission refusal with no deadline inside is retried by the shard-dispatch envelope, not here");
            Assert.That(ShardRootGrain.IsRetriedStorageFault(
                new LatticeShuttingDownException("shutting down", new TimeoutException("drain"))), Is.False);
            Assert.That(ShardRootGrain.IsRetriedStorageFault(new LatticeSaturatedException(
                "refused", "t", LatticeSaturationSource.WalStorageFault, new InvalidDataException("400"))), Is.False);
        });
}
