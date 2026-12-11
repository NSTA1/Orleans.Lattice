using Grpc.Core;
using Orleans.Lattice.Explorer.EndToEnd.Tests.Contracts;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.SelfTests;

/// <summary>
/// The progress-based seed's contract (#6634): a chunk that fails transiently is confirmed by its
/// read-back and only the unconfirmed entries are written again, and a seed that confirms nothing
/// for the stall window fails naming how far it got.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class ContractSeedSelfTests
{
    private static readonly TimeSpan Stall = TimeSpan.FromSeconds(2);

    private static StoryEntry[] Entries(int count) =>
        Enumerable.Range(0, count).Select(i => new StoryEntry($"k/{i:D3}", "{}")).ToArray();

    /// <summary>
    /// A failing chunk whose entries partly landed is confirmed through its read-back, and the next
    /// pass writes only what is still unconfirmed.
    /// </summary>
    [Test]
    public async Task A_partly_landed_chunk_is_rewritten_only_for_its_unconfirmed_entries()
    {
        var landed = new HashSet<string>(StringComparer.Ordinal);
        var writes = new List<string[]>();
        var failures = 0;

        await ContractSeed.WhileAdvancingAsync(
            "the self-test",
            Entries(10),
            4,
            chunk =>
            {
                writes.Add(chunk.Select(entry => entry.Key).ToArray());
                landed.Add(chunk[0].Key);
                if (chunk.Length > 1 && failures++ < 3)
                {
                    throw new RpcException(new Status(StatusCode.Internal, "The data-API request failed"));
                }

                foreach (var entry in chunk)
                {
                    landed.Add(entry.Key);
                }

                return Task.CompletedTask;
            },
            chunk => Task.FromResult(chunk.Select(entry => entry.Key).Where(landed.Contains)),
            Stall,
            TimeSpan.FromMinutes(1));

        Assert.That(landed, Has.Count.EqualTo(10));
        Assert.That(writes[3], Does.Not.Contain("k/000"));
    }

    /// <summary>A seed that confirms nothing for the stall window fails naming its progress.</summary>
    [Test]
    public void A_seed_that_confirms_nothing_fails_at_the_stall_window()
    {
        var ex = Assert.ThrowsAsync<TimeoutException>(() => ContractSeed.WhileAdvancingAsync(
            "the self-test",
            Entries(3),
            2,
            _ => throw new RpcException(new Status(StatusCode.Unavailable, "down")),
            _ => Task.FromResult(Enumerable.Empty<string>()),
            Stall,
            TimeSpan.FromMinutes(1)));

        Assert.That(ex!.Message, Does.Contain("0 of 3 entries confirmed"));
    }
}
