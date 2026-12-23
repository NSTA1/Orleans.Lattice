using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>Unit tests for <see cref="RefusedWriteRetry"/>.</summary>
[TestFixture]
public sealed class RefusedWriteRetryTests
{
    /// <summary>Each attempt logs the write's keys again on the shards that accept them.</summary>
    [Test]
    public void A_refusal_that_lasts_for_the_whole_budget_costs_a_bounded_number_of_attempts([Values] bool forwardRefusal)
    {
        var retry = new RefusedWriteRetry();
        var left = TimeSpan.FromMinutes(1);
        var attempts = 1;
        for (; left > TimeSpan.Zero && attempts < 1000; attempts++)
        {
            var pause = retry.NextPause("t", mapVersion: 7, forwardRefusal, left);
            Assert.That(pause, Is.LessThanOrEqualTo(left));
            left -= pause;
        }

        Assert.That(attempts, Is.LessThanOrEqualTo(70));
    }

    [Test]
    public void Only_a_map_that_did_not_change_since_the_last_refusal_costs_a_pause()
    {
        var retry = new RefusedWriteRetry();
        TimeSpan Next(long? version) => retry.NextPause("t", version, isForwardRefusal: false, TimeSpan.FromMinutes(1));

        Assert.That(new[] { Next(1), Next(2), Next(3), Next(3), Next(3), Next(4), Next(4) }.Select(p => p.TotalMilliseconds),
            Is.EqualTo(new[] { 0d, 0, 0, 10, 20, 0, 40 }));
    }

    [Test]
    public void A_pause_never_overflows_and_is_nothing_once_the_budget_is_spent()
    {
        var retry = new RefusedWriteRetry();
        for (var i = 0; i < 100; i++) retry.NextPause("t", 1, isForwardRefusal: false, TimeSpan.MaxValue);

        Assert.That(retry.NextPause("t", 1, isForwardRefusal: false, TimeSpan.MaxValue), Is.EqualTo(RefusedWriteRetry.MaxPause));
        Assert.That(retry.NextPause("t", 1, isForwardRefusal: false, TimeSpan.FromTicks(-1)), Is.EqualTo(TimeSpan.Zero));
    }

    /// <summary>
    /// A finished resize may leave the new copy with a map of the same version, so the copy is
    /// compared as well.
    /// </summary>
    [Test]
    public void Only_a_copy_that_refused_the_last_attempt_too_costs_a_pause()
    {
        var retry = new RefusedWriteRetry();
        TimeSpan Tree(string id) => retry.NextPause(id, TimeSpan.FromMinutes(1));
        TimeSpan Shard(string id) => retry.NextPause(id, mapVersion: 1, isForwardRefusal: false, TimeSpan.FromMinutes(1));

        Assert.That(new[] { Tree("a"), Tree("b"), Tree("b"), Shard("b"), Shard("b"), Tree("b"), Shard("c"), Tree("c") }.Select(p => p.TotalMilliseconds),
            Is.EqualTo(new[] { 0d, 0, 10, 0, 20, 40, 0, 80 }), "one count for both refusals");
    }
}
