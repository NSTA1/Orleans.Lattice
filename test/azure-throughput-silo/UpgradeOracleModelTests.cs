using Orleans.Lattice;
using Orleans.Lattice.Benchmark.UpgradeOracle;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>Pins what the rolling-upgrade oracle (#6949) accepts, since a lenient oracle passes every upgrade.</summary>
[TestFixture]
public class UpgradeOracleModelTests
{
    private OracleModel _model = null!;

    [SetUp]
    public void SetUp() => _model = new OracleModel();

    private static OracleCall Call(string? fault) => new("op", DateTime.UnixEpoch, DateTime.UnixEpoch, fault);

    private List<string> Violations(params (string Key, int Version)[] content) =>
        _model.Violations(content.ToDictionary(static c => c.Key, static c => c.Version)).ToList();

    [Test]
    public void An_acknowledged_write_must_be_there_with_its_own_value()
    {
        _model.Record("k", 1, Call(null));
        _model.Record("k", 2, Call(null));

        Assert.Multiple(() =>
        {
            Assert.That(Violations(("k", 2)), Is.Empty);
            Assert.That(Violations(("k", 1)), Has.Count.EqualTo(1));
            Assert.That(Violations(), Has.Count.EqualTo(1));
        });
    }

    [Test]
    public void An_acknowledged_delete_must_stay_absent()
    {
        _model.Record("k", 1, Call(null));
        _model.Record("k", OracleModel.Absent, Call(null));

        Assert.That(Violations(), Is.Empty);
        Assert.That(Violations(("k", 1)), Is.EqualTo(new[] { "k: found version 1, may be absent; history: version 1 by op 00:00:00.000-00:00:00.000 ok; absent by op 00:00:00.000-00:00:00.000 ok" }));
    }

    [Test]
    public void An_unknown_outcome_allows_both_values_even_after_a_later_acknowledgement()
    {
        _model.Record("k", 1, Call(null));
        _model.Record("k", 2, Call("TimeoutException"));

        Assert.That(_model.IsRetired("k"), Is.True);
        Assert.That(Violations(("k", 1)).Concat(Violations(("k", 2))), Is.Empty);
        Assert.That(Violations(), Has.Count.EqualTo(1));

        _model.Record("k", OracleModel.Absent, Call(null));

        Assert.That(Violations(), Is.Empty);
        Assert.That(Violations(("k", 2)), Is.Empty, "the call of unknown outcome may still land after the delete");
    }

    [Test]
    public void A_write_and_a_delete_at_the_same_time_allow_either_until_one_was_read()
    {
        _model.Record("k", 1, Call(null));
        _model.RecordOverlap("k", 2, Call(null), Call(null));

        Assert.That(Violations().Concat(Violations(("k", 2))), Is.Empty);
        Assert.That(Violations(("k", 1)), Has.Count.EqualTo(1), "both came after version 1");

        Assert.That(_model.Settle("k", 1), Is.False);
        Assert.That(_model.Settle("k", 2), Is.True);
        Assert.That(Violations(), Has.Count.EqualTo(1), "a value that was read may not go away again");
    }

    [Test]
    public void An_overlap_of_unknown_outcome_is_never_settled()
    {
        _model.Record("k", 1, Call(null));
        _model.RecordOverlap("k", 2, Call(null), Call("TimeoutException"));

        Assert.That(_model.Settle("k", 2), Is.True);
        Assert.That(_model.IsRetired("k"), Is.True);
        Assert.That(Violations(), Is.Empty, "the delete may still land");
    }

    [Test]
    public void A_counter_has_its_amount_as_version_and_an_unreadable_one_is_corrupt()
    {
        var counter = new GCounter();
        counter.Increment("a", 2);
        counter.Increment("b", 3);

        Assert.Multiple(() =>
        {
            Assert.That(OracleModel.VersionOf("c00/1", JsonLatticeSerializer<GCounter>.Default.Serialize(counter)), Is.EqualTo(5));
            Assert.That(OracleModel.VersionOf("c00/1", null), Is.EqualTo(OracleModel.Absent));
            Assert.That(OracleModel.VersionOf("c00/1", [1, 2, 3]), Is.EqualTo(-1));
        });
    }

    [Test]
    public void A_saved_model_accepts_exactly_what_the_original_did()
    {
        _model.Record("written", 2, Call(null));
        _model.Record("unknown", 1, Call("TimeoutException"));
        var restored = new OracleModel();

        restored.Import(_model.Export());

        Assert.Multiple(() =>
        {
            Assert.That(restored.Allowed("written"), Is.EqualTo(new[] { 2 }));
            Assert.That(restored.Allowed("unknown"), Is.EqualTo(new[] { OracleModel.Absent, 1 }));
            Assert.That(restored.IsRetired("unknown"), Is.True);
        });
    }

    [Test]
    public void A_key_that_nobody_wrote_is_a_violation() => Assert.That(Violations(("stray", 1)), Has.Count.EqualTo(1));

    [Test]
    public void A_value_reads_back_its_version_only_when_it_is_whole_and_its_own()
    {
        var value = OracleModel.Value("k", 7, 64);
        var damaged = (byte[])value.Clone();
        damaged[^1] ^= 1;

        Assert.Multiple(() =>
        {
            Assert.That(OracleModel.VersionOf("k", value), Is.EqualTo(7));
            Assert.That(OracleModel.VersionOf("k", null), Is.EqualTo(OracleModel.Absent));
            Assert.That(OracleModel.VersionOf("other", value), Is.EqualTo(-1));
            Assert.That(OracleModel.VersionOf("k", damaged), Is.EqualTo(-1));
            Assert.That(OracleModel.VersionOf("k", [1, 2]), Is.EqualTo(-1));
        });
    }

    [TestCase("v10.6.0-s2-g4", "v10.6.0")]
    [TestCase("main-s1-g1", "main")]
    public void A_silo_name_carries_its_version(string name, string version) =>
        Assert.That(OracleObserver.VersionOf(name), Is.EqualTo(version));
}
