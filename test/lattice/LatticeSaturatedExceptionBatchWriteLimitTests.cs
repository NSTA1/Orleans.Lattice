using Microsoft.Extensions.DependencyInjection;
using Orleans.Serialization;
using Orleans.Serialization.Cloning;

namespace Orleans.Lattice.Tests;

/// <summary>
/// Issue #7068: the refusal of a full shard on the wire. A silo of v10.6.0 does not know
/// <see cref="LatticeSaturationSource.ShardBatchWrites"/>.
/// </summary>
[TestFixture]
public sealed class LatticeSaturatedExceptionBatchWriteLimitTests
{
    private ServiceProvider _services = null!;

    [OneTimeSetUp]
    public void OneTimeSetUp() => _services = new ServiceCollection().AddSerializer().BuildServiceProvider();

    [OneTimeTearDown]
    public void OneTimeTearDown() => _services.Dispose();

    [Test]
    public void A_silo_that_does_not_know_the_source_reads_the_refusal_and_its_message()
    {
        const string Message = "Shard 0 of tree 'tree' has 4096 batch writes open.";
        var bytes = _services.GetRequiredService<Serializer<LatticeSaturatedException>>().SerializeToArray(
            new LatticeSaturatedException(Message, "tree", LatticeSaturationSource.ShardBatchWrites));

        var read = _services.GetRequiredService<Serializer<OlderSaturatedException>>().Deserialize(bytes)!;

        Assert.Multiple(() =>
        {
            Assert.That(read.Message, Is.EqualTo(Message));
            Assert.That(read.TreeId, Is.EqualTo("tree"));
            Assert.That(read.SaturationSource, Is.Not.EqualTo(OlderSource.ReplayPermitAdmission), "the only one that silo repeats");
            Assert.That(read.SaturationSource.ToString(), Is.EqualTo("10"), "what its log shows");
        });
    }

    /// <summary>The sources of v10.6.0.</summary>
    public enum OlderSource
    {
        /// <summary>No source.</summary>
        Unspecified = 0,

        /// <summary>The source v10.6.0 repeats.</summary>
        ReplayPermitAdmission = 4,

        /// <summary>The last source v10.6.0 knows.</summary>
        WalShardRefusal = 9,
    }

    /// <summary><see cref="LatticeSaturatedException"/> with the sources of v10.6.0.</summary>
    [GenerateSerializer]
    [Alias("test.pre7068.LatticeSaturatedException")]
    public sealed class OlderSaturatedException(string message) : InvalidOperationException(message)
    {
        [Id(0)]
        public string TreeId { get; set; } = "";

        [Id(1)]
        public OlderSource SaturationSource { get; set; }
    }

    /// <summary>The same-silo copier the contract requires of a BCL-derived exception.</summary>
    [RegisterCopier]
    internal sealed class OlderSaturatedExceptionCopier : IDeepCopier<OlderSaturatedException>
    {
        public OlderSaturatedException? DeepCopy(OlderSaturatedException? input, CopyContext context) => input;
    }
}
