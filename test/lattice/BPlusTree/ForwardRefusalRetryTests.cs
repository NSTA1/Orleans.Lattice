using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>Unit tests for <see cref="ForwardRefusalRetry"/>.</summary>
[TestFixture]
public sealed class ForwardRefusalRetryTests
{
    /// <summary>Each attempt logs a prepare on the migration's source.</summary>
    [Test]
    public void A_refusal_that_lasts_for_the_whole_budget_costs_a_bounded_number_of_attempts()
    {
        var left = TimeSpan.FromMinutes(1);
        var attempts = 1;
        for (var retry = 0; left > TimeSpan.Zero; retry++, attempts++)
        {
            var pause = ForwardRefusalRetry.Pause(retry, left);
            Assert.That(pause, Is.GreaterThan(TimeSpan.Zero).And.LessThanOrEqualTo(left));
            left -= pause;
        }

        Assert.That(attempts, Is.LessThanOrEqualTo(70));
    }

    [Test]
    public void A_pause_never_overflows_and_is_nothing_once_the_budget_is_spent()
    {
        Assert.That(ForwardRefusalRetry.Pause(int.MaxValue, TimeSpan.MaxValue), Is.EqualTo(ForwardRefusalRetry.MaxPause));
        Assert.That(ForwardRefusalRetry.Pause(3, TimeSpan.FromTicks(-1)), Is.EqualTo(TimeSpan.Zero));
    }
}
