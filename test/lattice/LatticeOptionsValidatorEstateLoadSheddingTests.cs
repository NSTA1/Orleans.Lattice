using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests;

/// <summary>
/// Validation rules and defaults for the four estate load-shedding knobs
/// (epic #6907, item #6910). An illegal value is rejected at startup rather than
/// clamped, and every rejection points the operator at the kill switch.
/// </summary>
public sealed class LatticeOptionsValidatorEstateLoadSheddingTests
{
    private static ValidateOptionsResult Validate(Action<LatticeOptions> configure)
    {
        var options = new LatticeOptions();
        configure(options);
        return new LatticeOptionsValidator().Validate(null, options);
    }

    [Test]
    public void Defaults_are_on_10s_stall_30s_recovery_and_15min_deferral()
    {
        var options = new LatticeOptions();

        Assert.Multiple(() =>
        {
            Assert.That(options.EstateLoadSheddingEnabled, Is.True, "estate load shedding is on by default (user decision, epic #6907)");
            Assert.That(options.EstateStorageStallThreshold, Is.EqualTo(TimeSpan.FromSeconds(10)));
            Assert.That(options.EstateLoadSheddingRecoveryWindow, Is.EqualTo(TimeSpan.FromSeconds(30)));
            Assert.That(options.EstateLoadSheddingMaxDeferral, Is.EqualTo(TimeSpan.FromMinutes(15)));
            Assert.That(Validate(_ => { }).Succeeded, Is.True);
        });
    }

    [TestCase(true)]
    [TestCase(false)]
    public void EstateLoadSheddingEnabled_accepts_both_states(bool value)
        => Assert.That(Validate(o => o.EstateLoadSheddingEnabled = value).Succeeded, Is.True);

    [TestCase(nameof(LatticeOptions.EstateStorageStallThreshold), 0)]
    [TestCase(nameof(LatticeOptions.EstateStorageStallThreshold), -1)]
    [TestCase(nameof(LatticeOptions.EstateLoadSheddingRecoveryWindow), 0)]
    [TestCase(nameof(LatticeOptions.EstateLoadSheddingRecoveryWindow), -1)]
    [TestCase(nameof(LatticeOptions.EstateLoadSheddingMaxDeferral), 0)]
    [TestCase(nameof(LatticeOptions.EstateLoadSheddingMaxDeferral), -1)]
    public void A_non_positive_estate_window_is_rejected_and_names_the_kill_switch(string option, int seconds)
    {
        var result = Validate(o => typeof(LatticeOptions).GetProperty(option)!.SetValue(o, TimeSpan.FromSeconds(seconds)));

        Assert.Multiple(() =>
        {
            Assert.That(result.Failed, Is.True);
            Assert.That(result.FailureMessage, Does.Contain(option));
            Assert.That(result.FailureMessage, Does.Contain(nameof(LatticeOptions.EstateLoadSheddingEnabled)),
                "a non-positive window is not how estate load shedding is turned off");
        });
    }

    [TestCase(nameof(LatticeOptions.EstateStorageStallThreshold))]
    [TestCase(nameof(LatticeOptions.EstateLoadSheddingRecoveryWindow))]
    [TestCase(nameof(LatticeOptions.EstateLoadSheddingMaxDeferral))]
    public void A_positive_estate_window_is_accepted(string option)
        => Assert.That(
            Validate(o => typeof(LatticeOptions).GetProperty(option)!.SetValue(o, TimeSpan.FromMilliseconds(1))).Succeeded,
            Is.True);
}
