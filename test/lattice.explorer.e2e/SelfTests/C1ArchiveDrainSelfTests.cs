using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Contoso;
using Names = Orleans.Lattice.Explorer.EndToEnd.Tests.Story.StoryNames.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.SelfTests;

/// <summary>
/// C1 reads its recovered archive in full straight after recovering it (#6731), so each leaf's
/// deferred WAL replay drains while the cluster is idle rather than at verify, after the
/// factory-orders cutovers have saturated the WAL.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class C1ArchiveDrainSelfTests
{
    /// <summary>The archive is read in full immediately after it is recovered.</summary>
    [Test]
    public async Task The_archive_is_read_right_after_recovery()
    {
        var steps = new List<string>();

        await C1Contract.RecoverAndDrainArchiveAsync(
            () =>
            {
                steps.Add("recover");
                return Task.CompletedTask;
            },
            () =>
            {
                steps.Add("count");
                return Task.FromResult(Names.Files.ArchiveRows);
            });

        Assert.That(steps, Is.EqualTo(new[] { "recover", "count" }));
    }

    /// <summary>A recovered archive missing entries fails at recovery, not later at verify.</summary>
    [Test]
    public void A_short_archive_fails_the_recovery_step()
    {
        Assert.That(
            () => C1Contract.RecoverAndDrainArchiveAsync(
                () => Task.CompletedTask,
                () => Task.FromResult(Names.Files.ArchiveRows - 1)),
            Throws.InstanceOf<AssertionException>());
    }

    /// <summary>A recovery that fails is not followed by a read of the archive.</summary>
    [Test]
    public void A_failed_recovery_does_not_read_the_archive()
    {
        var counted = false;

        Assert.That(
            () => C1Contract.RecoverAndDrainArchiveAsync(
                () => throw new InvalidOperationException("recovery failed"),
                () =>
                {
                    counted = true;
                    return Task.FromResult(Names.Files.ArchiveRows);
                }),
            Throws.InvalidOperationException);
        Assert.That(counted, Is.False);
    }
}
