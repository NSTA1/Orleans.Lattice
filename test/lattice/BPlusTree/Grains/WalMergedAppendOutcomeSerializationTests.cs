using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Serialization;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A merged dispatch's outcomes cross silos: each part's offsets, stamped result and
/// exception must arrive as a direct call's result or fault would, so the caller's
/// fenced dispatch classifies them exactly as before.
/// </summary>
[TestFixture]
public class WalMergedAppendOutcomeSerializationTests
{
    private ServiceProvider _services = null!;

    [OneTimeSetUp]
    public void SetUp() => _services = new ServiceCollection().AddSerializer().BuildServiceProvider();

    [OneTimeTearDown]
    public void TearDown() => _services.Dispose();

    [Test]
    public void Outcomes_round_trip_with_their_exception_types_and_results()
    {
        var serializer = _services.GetRequiredService<Serializer<WalMergedAppendOutcome[]>>();
        WalMergedAppendOutcome[] outcomes =
        [
            new([3, 4], null, null),
            new(null, new WalStampedBatchResult([WalStampedBatchResult.Rejected], 0, 7, WalAppendFenceOutcome.StaleEpoch), null),
            new(null, null, new LatticeWalQuiescingException("partition quiesced for a move")),
            new(null, null, new InvalidOperationException("provider failed")),
        ];

        var decoded = serializer.Deserialize(serializer.SerializeToArray(outcomes))
            ?? throw new InvalidOperationException("Round-trip produced null.");

        Assert.Multiple(() =>
        {
            Assert.That(decoded[0].Offsets, Is.EqualTo(new long[] { 3, 4 }));
            Assert.That(decoded[1].Stamped!.Value.Outcome, Is.EqualTo(WalAppendFenceOutcome.StaleEpoch));
            Assert.That(decoded[1].Stamped!.Value.UnstampedWatermark, Is.EqualTo(7));
            Assert.That(decoded[2].Error, Is.TypeOf<LatticeWalQuiescingException>().With.Message.EqualTo("partition quiesced for a move"));
            Assert.That(decoded[3].Error, Is.TypeOf<InvalidOperationException>().With.Message.EqualTo("provider failed"));
        });
    }

    [Test]
    public void A_same_silo_copy_hands_back_the_same_exception()
    {
        var copier = _services.GetRequiredService<DeepCopier<WalMergedAppendOutcome>>();
        var error = new InvalidOperationException("provider failed");

        var copy = copier.Copy(new WalMergedAppendOutcome(null, null, error));

        Assert.That(copy.Error, Is.SameAs(error), "the outcome is immutable, so a local call is not deep-copied");
    }
}
