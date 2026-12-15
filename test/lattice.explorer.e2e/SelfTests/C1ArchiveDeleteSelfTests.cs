using Grpc.Core;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts.Contoso;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.SelfTests;

/// <summary>
/// C1's archive delete confirms before it retries (#6665): a delete whose deadline runs out
/// under a brownout leaves its outcome unknown, so the next pass reads the deletion status and
/// re-issues the delete only when it did not land.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class C1ArchiveDeleteSelfTests
{
    private static readonly TimeSpan Stall = TimeSpan.FromSeconds(2);

    private static RpcException Timeout() =>
        new(new Status(StatusCode.DeadlineExceeded, "the cluster did not answer in time"));

    /// <summary>A delete that landed but timed out is confirmed by the next read, not re-issued.</summary>
    [Test]
    public async Task A_timed_out_delete_that_landed_is_confirmed_not_reissued()
    {
        var deleted = false;
        var deletes = 0;

        await C1Contract.DeleteArchiveAsync(
            () => Task.FromResult(deleted),
            () =>
            {
                deletes++;
                deleted = true;
                throw Timeout();
            },
            Stall,
            TimeSpan.FromMinutes(1));

        Assert.That(deletes, Is.EqualTo(1));
    }

    /// <summary>A delete that timed out without landing is issued again.</summary>
    [Test]
    public async Task A_timed_out_delete_that_did_not_land_is_retried()
    {
        var deleted = false;
        var deletes = 0;

        await C1Contract.DeleteArchiveAsync(
            () => Task.FromResult(deleted),
            () =>
            {
                deletes++;
                if (deletes == 1)
                {
                    throw Timeout();
                }

                deleted = true;
                return Task.CompletedTask;
            },
            Stall,
            TimeSpan.FromMinutes(1));

        Assert.That(deletes, Is.EqualTo(2));
    }

    /// <summary>An already-deleted archive is not deleted again.</summary>
    [Test]
    public async Task An_already_deleted_archive_is_not_deleted_again()
    {
        var deletes = 0;

        await C1Contract.DeleteArchiveAsync(
            () => Task.FromResult(true),
            () =>
            {
                deletes++;
                return Task.CompletedTask;
            },
            Stall,
            TimeSpan.FromMinutes(1));

        Assert.That(deletes, Is.Zero);
    }
}
