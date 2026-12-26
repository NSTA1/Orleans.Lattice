using Microsoft.Extensions.Logging.Abstractions;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests;

/// <summary>What one scan or count spends on waiting for committed values that have not come yet.</summary>
[TestFixture]
public sealed class MissingValueWaitTests
{
    [Test]
    public async Task RunAsync_page_is_answered_after_a_refusal_returns_that_answer()
    {
        var asked = 0;
        var answer = await Wait(TimeSpan.FromSeconds(10)).RunAsync(() =>
            asked++ == 0 ? throw Refusal() : Task.FromResult(LatticeMissingValueContext.IsActive));

        Assert.That((asked, answer), Is.EqualTo((2, true)));
        Assert.That(LatticeMissingValueContext.IsActive, Is.False, "the mark ends with the call");
    }

    [Test]
    public async Task RunAsync_budget_is_used_up_asks_this_page_and_later_ones_without_the_mark()
    {
        var wait = Wait(TimeSpan.FromMilliseconds(50));
        var first = await wait.RunAsync(RefusedWhileMarked);

        var marked = false;
        var second = await wait.RunAsync(() =>
        {
            marked |= LatticeMissingValueContext.IsActive;
            return RefusedWhileMarked();
        });

        Assert.That((first, second, marked), Is.EqualTo(("own rows", "own rows", false)));
    }

    [Test]
    public void RunAsync_refusal_names_a_slot_is_passed_on() =>
        Assert.That(async () => await Wait(TimeSpan.FromSeconds(10)).RunAsync<int>(() => throw new StaleShardRoutingException(3, 0, 1)),
            Throws.TypeOf<StaleShardRoutingException>());

    private static MissingValueWait Wait(TimeSpan budget) => new(budget, "tree", NullLogger.Instance);

    private static Task<string> RefusedWhileMarked() =>
        LatticeMissingValueContext.IsActive ? throw Refusal() : Task.FromResult("own rows");

    private static StaleShardRoutingException Refusal() => new(-1, -1, -1);
}
