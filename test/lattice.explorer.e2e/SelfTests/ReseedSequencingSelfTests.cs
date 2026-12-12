using System.Diagnostics;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.SelfTests;

/// <summary>
/// Pins C1's sequencing of the re-migration behind the re-seed the remediation's cutover
/// induces (#6545): the re-seed starts only after a delay, so the step that follows must not
/// settle on the quiet interval before it begins.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class ReseedSequencingSelfTests
{
    [Test]
    public async Task A_delayed_reseed_is_observed_before_the_settle_runs()
    {
        var clock = Stopwatch.StartNew();
        var onset = TimeSpan.FromSeconds(2);
        TimeSpan? settledAt = null;

        await C1Contract.AwaitInducedReseedAsync(
            () => Task.FromResult(clock.Elapsed >= onset),
            () =>
            {
                settledAt = clock.Elapsed;
                return Task.CompletedTask;
            },
            TimeSpan.FromSeconds(30),
            "the remediation");

        Assert.That(settledAt, Is.Not.Null.And.GreaterThanOrEqualTo(onset));
    }

    [Test]
    public async Task No_reseed_within_the_window_still_settles()
    {
        var settled = false;

        await C1Contract.AwaitInducedReseedAsync(
            () => Task.FromResult(false),
            () =>
            {
                settled = true;
                return Task.CompletedTask;
            },
            TimeSpan.FromSeconds(1),
            "the remediation");

        Assert.That(settled, Is.True);
    }

    [TestCase("idle", true)]
    [TestCase("RejectOldShards:65/67", false)]
    [TestCase("Snapshot:0/?:bootstrap=120", false)]
    [TestCase("unreadable (RpcException)", false)]
    public void A_region_settles_only_with_no_resize_in_flight(string resize, bool expected)
    {
        Assert.That(C1Contract.IsRegionSettled(hasOutbound: true, held: true, linksSettled: true, resize), Is.EqualTo(expected));
    }
}
