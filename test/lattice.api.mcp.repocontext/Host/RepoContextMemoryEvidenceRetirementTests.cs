using Orleans.Lattice.Api.Mcp.RepoContext.Host;

namespace Orleans.Lattice.Api.Mcp.RepoContext.Tests.Host;

/// <summary>
/// Covers the operator-driven retirement of recorded heap-exhaustion evidence added for
/// issue #6873: an exact-match, one-shot way to stop a stale exhaustion from refusing
/// startup, without leaving <see cref="RepoContextMemoryAdmission.OverrideKey"/> set for
/// ever and without ever expiring evidence on its own.
/// </summary>
[TestFixture]
public sealed class RepoContextMemoryEvidenceRetirementTests
{
    private const long FifteenGiB = 16_106_127_360;
    private const long SixGiB = 6_442_450_944;
    private const string HistoryPath = "/data/heap-history.txt";

    private static readonly DateTimeOffset Observed = new(2026, 3, 4, 5, 6, 7, TimeSpan.Zero);

    private static RepoContextMemoryObservation Exhausted(long? retiredAt = null) =>
        new(Observed, RepoContextMemoryOutcome.Completed, SixGiB, 2_000_000_000, 0, FifteenGiB, FifteenGiB)
        {
            RetiredAtLimitBytes = retiredAt,
        };

    private static RepoContextMemoryAdmissionDecision Evaluate(
        RepoContextMemoryObservation? previous,
        string? overrideValue = null) =>
        RepoContextMemoryAdmission.Evaluate(SixGiB, previous, overrideValue, HistoryPath);

    [Test]
    public void Retiring_with_the_exact_recorded_ceiling_admits_without_the_override()
    {
        var retirement = RepoContextMemoryAdmission.RetireEvidence(Exhausted(), "16106127360");

        var decision = Evaluate(retirement.Effective);

        Assert.Multiple(() =>
        {
            Assert.That(retirement.Outcome, Is.EqualTo(RepoContextMemoryRetirementOutcome.Retired));
            Assert.That(retirement.RetiredBytes, Is.EqualTo(FifteenGiB));
            Assert.That(retirement.Effective!.Value.ExhaustedAtLimitBytes, Is.Null);
            Assert.That(retirement.Effective.Value.OverriddenAtLimitBytes, Is.Null);
            Assert.That(retirement.Effective.Value.RetiredAtLimitBytes, Is.EqualTo(FifteenGiB));
            Assert.That(retirement.Message, Does.Contain(FifteenGiB.ToString()), "names what was retired");
            Assert.That(decision.Verdict, Is.EqualTo(RepoContextMemoryVerdict.Admit));
            Assert.That(decision.HonouredOverrideBytes, Is.Null);
        });
    }

    [TestCase("16106127361")]
    [TestCase("true")]
    [TestCase("1")]
    public void Retiring_with_any_other_value_is_declined_and_the_refusal_stands(string value)
    {
        var previous = Exhausted();

        var retirement = RepoContextMemoryAdmission.RetireEvidence(previous, value);

        Assert.Multiple(() =>
        {
            Assert.That(retirement.Outcome, Is.EqualTo(RepoContextMemoryRetirementOutcome.Declined));
            Assert.That(retirement.Effective, Is.EqualTo(previous), "the evidence is kept unchanged");
            Assert.That(retirement.RetiredBytes, Is.Null);
            Assert.That(retirement.Message, Does.Contain(FifteenGiB.ToString()), "names the value that would match");
            Assert.That(Evaluate(retirement.Effective).Verdict, Is.EqualTo(RepoContextMemoryVerdict.Refuse));
        });
    }

    [TestCase(null)]
    [TestCase("")]
    [TestCase("   ")]
    public void Without_a_retirement_the_refusal_is_unchanged(string? value)
    {
        var previous = Exhausted();

        var retirement = RepoContextMemoryAdmission.RetireEvidence(previous, value);

        Assert.Multiple(() =>
        {
            Assert.That(retirement.Outcome, Is.EqualTo(RepoContextMemoryRetirementOutcome.NotRequested));
            Assert.That(retirement.Effective, Is.EqualTo(previous));
            Assert.That(retirement.Message, Is.Null);
            Assert.That(Evaluate(retirement.Effective).Verdict, Is.EqualTo(RepoContextMemoryVerdict.Refuse));
        });
    }

    [Test]
    public void A_spent_token_cannot_retire_a_later_exhaustion_at_the_same_ceiling()
    {
        // The evidence was retired at 15 GiB once, and the deployment has since run out
        // of heap at 15 GiB again. A setting left in place must not erase that silently.
        var previous = Exhausted(retiredAt: FifteenGiB);

        var retirement = RepoContextMemoryAdmission.RetireEvidence(previous, "16106127360");

        Assert.Multiple(() =>
        {
            Assert.That(retirement.Outcome, Is.EqualTo(RepoContextMemoryRetirementOutcome.Declined));
            Assert.That(retirement.Effective, Is.EqualTo(previous));
            Assert.That(Evaluate(retirement.Effective).Verdict, Is.EqualTo(RepoContextMemoryVerdict.Refuse));
        });
    }

    [Test]
    public void Retiring_when_nothing_is_on_record_is_declined_as_inert()
    {
        var previous = Exhausted() with { ExhaustedAtLimitBytes = null, RetiredAtLimitBytes = FifteenGiB };

        var retirement = RepoContextMemoryAdmission.RetireEvidence(previous, "16106127360");

        Assert.Multiple(() =>
        {
            Assert.That(retirement.Outcome, Is.EqualTo(RepoContextMemoryRetirementOutcome.Declined));
            Assert.That(retirement.Effective, Is.EqualTo(previous));
            Assert.That(retirement.Message, Does.Contain("already retired"));
            Assert.That(Evaluate(retirement.Effective).Verdict, Is.EqualTo(RepoContextMemoryVerdict.Admit));
        });
    }

    [Test]
    public void The_retirement_marker_round_trips_through_the_history_format()
    {
        var retired = RepoContextMemoryAdmission.RetireEvidence(Exhausted(), "16106127360").Effective!.Value;

        var read = RepoContextMemoryHistory.Parse(
            RepoContextMemoryHistory.Render(retired).Split(Environment.NewLine));

        Assert.That(read, Is.EqualTo(retired));
    }

    [Test]
    public void A_refusal_names_the_retirement_setting_and_the_value_it_needs()
    {
        var decision = Evaluate(Exhausted());

        Assert.That(
            decision.Message,
            Does.Contain(RepoContextMemoryAdmission.RetireEvidenceKey + "=" + FifteenGiB.ToString()));
    }
}
