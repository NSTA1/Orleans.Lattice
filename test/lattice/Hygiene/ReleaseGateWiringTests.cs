using System.Text.RegularExpressions;
using Orleans.Lattice.Testing.Hygiene;

namespace Orleans.Lattice.Tests.Hygiene;

/// <summary>
/// Pins the release-gate contract between <c>ci.yml</c> and <c>publish.yml</c>
/// (#6849). The durable active-active Azurite suite is release-wide, so it runs
/// once per release-line commit as a <c>ci.yml</c> job, and every package's
/// <c>Publish</c> run verifies that job by name on the exact tag SHA instead of
/// re-running it. The job name is the contract: renaming it on one side alone
/// would make every publish refuse, and removing the check would let a tag
/// publish without the gate.
/// </summary>
[TestFixture]
public sealed class ReleaseGateWiringTests
{
    private const string GateName = "Durable active-active release gate";

    [Test]
    public void Ci_runs_the_release_gate_only_on_release_line_pushes()
    {
        var job = Job(Read(".github/workflows/ci.yml"), "release-gate");

        Assert.That(job, Does.Contain($"name: {GateName}"));
        Assert.That(
            job,
            Does.Contain("if: github.event_name == 'push' && startsWith(github.ref, 'refs/heads/release/')"));
        Assert.That(job, Does.Contain("TestCategory=AzureStorageEmulator&TestCategory!=Chaos"));
    }

    [Test]
    public void Publish_verifies_the_release_gate_instead_of_running_it()
    {
        var publish = Read(".github/workflows/publish.yml");

        Assert.That(publish, Does.Not.Contain("  release-gate:"), "publish must not re-run the gate per package");
        Assert.That(publish, Does.Not.Contain("needs.release-gate"));

        var verify = Job(publish, "verify-release-ci");
        Assert.That(verify, Does.Contain(GateName), "publish must require the gate job on the tag's SHA");
        Assert.That(verify, Does.Contain("build-and-test"));
        Assert.That(Job(publish, "publish"), Does.Match(@"needs:\s*\[[^\]]*verify-release-ci"));
    }

    private static string Job(string workflow, string id)
    {
        var match = Regex.Match(
            workflow,
            $@"^  {Regex.Escape(id)}:\r?\n(?<body>(?:(?:    .*|\s*)\r?\n)+)",
            RegexOptions.Multiline);
        Assert.That(match.Success, Is.True, $"expected job '{id}'");
        return match.Groups["body"].Value;
    }

    private static string Read(string relativePath) =>
        File.ReadAllText(Path.Combine(
            HygieneRepository.FindRepoRoot(),
            relativePath.Replace('/', Path.DirectorySeparatorChar)));
}
