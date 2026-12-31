using Microsoft.Extensions.Logging.Abstractions;
using Orleans.Lattice.BPlusTree;
using Orleans.Runtime;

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

    /// <summary>A scan marks the first pages of all shards at once. That must not hold for one that is not asked again, nor for what the scan does besides.</summary>
    [Test]
    public async Task BeginScope_marks_what_is_started_in_it_and_no_page_that_is_not_asked_for_again()
    {
        var wait = Wait(TimeSpan.Zero);
        Task<bool> marked;
        Task<string> given;
        using (LatticeMissingValueContext.BeginScope())
        {
            marked = Wait(TimeSpan.FromSeconds(10)).RunAsync(async () =>
            {
                await Task.Yield();
                return LatticeMissingValueContext.IsActive;
            });
            given = wait.RunAsync(RefusedWhileMarked);
        }

        Assert.That(LatticeMissingValueContext.IsActive, Is.False, "after the scope");
        Assert.That((await marked, await given), Is.EqualTo((true, "own rows")));
    }

    /// <summary>Each entry that is set in the request context copies all of them, so the pages of a scan take the mark over instead of each setting it.</summary>
    [Test]
    public async Task RunAsync_started_in_a_scope_does_not_copy_the_callers_context_per_page()
    {
        for (var i = 0; i < 40; i++)
            RequestContext.Set($"caller-{i}", i);
        try
        {
            var wait = Wait(TimeSpan.FromSeconds(10));
            var answer = Task.FromResult(1);
            await wait.RunAsync(() => answer);
            var alone = Allocated();
            long inScope;
            using (LatticeMissingValueContext.BeginScope())
                inScope = Allocated();

            Assert.That(alone, Is.GreaterThan(100 * 1024), "precondition: setting the mark copies the caller's 40 entries");
            Assert.That(inScope, Is.LessThan(alone / 2));

            long Allocated()
            {
                var before = GC.GetAllocatedBytesForCurrentThread();
                for (var i = 0; i < 100; i++)
                    wait.RunAsync(() => answer).GetAwaiter().GetResult();
                return GC.GetAllocatedBytesForCurrentThread() - before;
            }
        }
        finally
        {
            RequestContext.Clear();
        }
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
