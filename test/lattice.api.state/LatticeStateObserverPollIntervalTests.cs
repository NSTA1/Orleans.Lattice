namespace Orleans.Lattice.Api.State.Tests;

/// <summary>
/// Regression tests for the change feed's idle poll interval. A configured
/// <see cref="LatticeApiStateOptions.ChangeObservationPollInterval"/> past the timer
/// ceiling made every idle subscription throw from <see cref="Task.Delay(TimeSpan, CancellationToken)"/>.
/// </summary>
[TestFixture]
[Category("Unit")]
public sealed class LatticeStateObserverPollIntervalTests
{
    [Test]
    public void EffectivePollInterval_beyondTheTimerCeiling_isClampedToAWaitableDelay()
    {
        var interval = LatticeStateObserver.EffectivePollInterval(TimeSpan.MaxValue);

        Assert.Multiple(() =>
        {
            Assert.That(interval, Is.EqualTo(LatticeStateObserver.MaxPollInterval));
            Assert.That(Task.Delay(interval, new CancellationToken(canceled: true)).IsCanceled, Is.True);
        });
    }

    [Test]
    public void EffectivePollInterval_nonPositive_takesTheDefault()
    {
        Assert.Multiple(() =>
        {
            Assert.That(LatticeStateObserver.EffectivePollInterval(TimeSpan.Zero), Is.EqualTo(TimeSpan.FromMilliseconds(250)));
            Assert.That(LatticeStateObserver.EffectivePollInterval(TimeSpan.FromSeconds(-1)), Is.EqualTo(TimeSpan.FromMilliseconds(250)));
        });
    }

    [Test]
    public void EffectivePollInterval_inRange_isUnchanged()
    {
        Assert.That(LatticeStateObserver.EffectivePollInterval(TimeSpan.FromSeconds(2)), Is.EqualTo(TimeSpan.FromSeconds(2)));
    }
}
