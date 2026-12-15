using System.Text.RegularExpressions;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.SelfTests;

/// <summary>
/// C1's establish budget against the guards that wrap it (#6626): it must cover what a healthy
/// C1 needs, and every enclosing guard must outlast it, or the budget can never be reached and
/// an overrun kills the testhost instead of failing named.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class C1EstablishBudgetSelfTests
{
    /// <summary>
    /// The chapters a C3 or C4 case establishes around C1, as an upper estimate: about 12 minutes
    /// ran before C1 in isolated-c4 (#6630) and C2 to C4 need about 10 more.
    /// </summary>
    private static readonly TimeSpan OtherChapters = TimeSpan.FromMinutes(30);

    /// <summary>The budget leaves headroom over the establish time a healthy C1 needed.</summary>
    [Test]
    public void The_budget_covers_a_healthy_establish_with_headroom()
    {
        Assert.That(C1Contract.EstablishBudget, Is.GreaterThanOrEqualTo(C1Contract.ObservedEstablishNeed * 1.4));
    }

    /// <summary>The conformance leg runs C1 as one test, so its blame guard must outlast the budget.</summary>
    [Test]
    public void The_conformance_blame_guard_outlasts_the_budget()
    {
        var workflow = Read("explorer-journeys.yml");
        var step = workflow.IndexOf("contract conformance self-test", StringComparison.Ordinal);
        Assert.That(step, Is.GreaterThanOrEqualTo(0), "The conformance step was not found in explorer-journeys.yml.");
        var match = Regex.Match(workflow[step..], @"--blame-hang-timeout (\d+)m");
        Assert.That(match.Success, Is.True, "The conformance step's blame guard was not found.");

        Assert.That(TimeSpan.FromMinutes(int.Parse(match.Groups[1].Value)), Is.GreaterThan(C1Contract.EstablishBudget));
    }

    /// <summary>A C3 or C4 case establishes C1 with the other chapters in one test, inside the leg's hang budget.</summary>
    [Test]
    public void The_contract_leg_hang_budget_outlasts_the_budget_and_the_other_chapters()
    {
        var match = Regex.Match(Read("explorer-journeys-plan.py"), @"^HANGS = \{[^}]*""contract"":\s*(\d+)", RegexOptions.Multiline);
        Assert.That(match.Success, Is.True, "HANGS[\"contract\"] was not found in explorer-journeys-plan.py.");

        Assert.That(TimeSpan.FromMinutes(int.Parse(match.Groups[1].Value)), Is.GreaterThan(C1Contract.EstablishBudget + OtherChapters));
    }

    private static string Read(string workflow) =>
        File.ReadAllText(Path.Combine(Estate.JourneyPaths.RepositoryRoot, ".github", "workflows", workflow));
}
