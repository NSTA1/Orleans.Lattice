using Grpc.Core;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.SelfTests;

/// <summary>
/// The progress-based read's contract (#6636): a page refused with back-pressure is read again
/// from its own continuation token, keeping the pages already read, and a read that reads no page
/// for the stall window fails naming how far it got.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class ContractReadSelfTests
{
    private static readonly TimeSpan Stall = TimeSpan.FromSeconds(2);

    /// <summary>A refused page is retried from its token and the pages already read are kept.</summary>
    [Test]
    public async Task A_refused_page_is_read_again_from_its_own_token()
    {
        var requested = new List<string?>();
        var refusals = 0;

        var entries = await ContractRead.WhileAdvancingAsync<int>(
            "the self-test",
            token =>
            {
                requested.Add(token);
                if (token == "2" && refusals++ < 3)
                {
                    throw new RpcException(new Status(StatusCode.ResourceExhausted, "tree is busy (storage back-pressure)"));
                }

                var index = token is null ? 0 : int.Parse(token);
                IReadOnlyList<int> page = [index * 2, (index * 2) + 1];
                return Task.FromResult((page, index < 3 ? (index + 1).ToString() : null));
            },
            Stall,
            TimeSpan.FromMinutes(1));

        Assert.That(entries, Is.EqualTo(Enumerable.Range(0, 8)));
        Assert.That(requested, Is.EqualTo(new string?[] { null, "1", "2", "2", "2", "2", "3" }));
    }

    /// <summary>A read that reads no page for the stall window fails naming its progress.</summary>
    [Test]
    public void A_read_that_reads_no_page_fails_at_the_stall_window()
    {
        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractRead.WhileAdvancingAsync<int>(
            "the self-test",
            token => token is null
                ? Task.FromResult<(IReadOnlyList<int>, string?)>(([1], "1"))
                : throw new RpcException(new Status(StatusCode.ResourceExhausted, "busy")),
            Stall,
            TimeSpan.FromMinutes(1)));

        Assert.That(ex!.Message, Does.Contain("1 pages (1 entries) read"));
    }
}
