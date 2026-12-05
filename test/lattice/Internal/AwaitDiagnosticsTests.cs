namespace Orleans.Lattice.Tests.Internal;

/// <summary>
/// Covers <see cref="AwaitDiagnostics"/>, the benchmark-only slow-await diagnostic.
/// The test host never sets <c>LATTICE_BENCH_AWAIT_DIAG_MS</c>, so these tests also
/// pin the disabled path that production pays for.
/// </summary>
[TestFixture]
[Category("Unit")]
public sealed class AwaitDiagnosticsTests
{
    [TestCase(null)]
    [TestCase("")]
    [TestCase("0")]
    [TestCase("-5")]
    [TestCase("abc")]
    [TestCase("1.5")]
    public void ParseThresholdMs_disables_on_anything_but_a_positive_integer(string? value)
    {
        Assert.That(AwaitDiagnostics.ParseThresholdMs(value), Is.EqualTo(0));
    }

    [Test]
    public void ParseThresholdMs_accepts_a_positive_integer()
    {
        Assert.That(AwaitDiagnostics.ParseThresholdMs("5000"), Is.EqualTo(5000));
    }

    [Test]
    public void FormatLine_renders_state_region_duration_grain_and_detail()
    {
        var line = AwaitDiagnostics.FormatLine("done", "leaf.replay", 6123.4, "leaf/abc", "keys=12");

        Assert.That(line, Is.EqualTo("[await-diag] state=done region=leaf.replay ms=6123 grain=leaf/abc keys=12"));
    }

    [Test]
    public void FormatLine_uses_a_dash_for_a_missing_grain_and_omits_an_empty_detail()
    {
        var line = AwaitDiagnostics.FormatLine("suppressed", "shard.serial-turn", 0, null, null);

        Assert.That(line, Is.EqualTo("[await-diag] state=suppressed region=shard.serial-turn ms=0 grain=-"));
    }

    [Test]
    public void Diagnostic_is_disabled_in_the_test_host()
    {
        Assert.That(AwaitDiagnostics.Enabled, Is.False);
    }

    [Test]
    public void Begin_returns_a_no_op_scope_when_disabled()
    {
        var scope = AwaitDiagnostics.Begin("leaf.split", default, "keys=1");

        Assert.That(scope, Is.EqualTo(default(AwaitDiagnostics.Scope)));
        Assert.DoesNotThrow(() =>
        {
            scope.Dispose();
            scope.Dispose();
        });
    }

    [Test]
    public void Time_returns_the_same_task_instance_when_disabled()
    {
        var source = new TaskCompletionSource<int>();

        var timed = AwaitDiagnostics.Time(source.Task, "tx.terminal-hlc-leaf", default);

        Assert.That(timed, Is.SameAs(source.Task));
    }

    [Test]
    public void MarkPhase_returns_zero_for_a_zero_start()
    {
        Assert.That(AwaitDiagnostics.MarkPhaseMicroseconds("phase.us", 0L), Is.EqualTo(0L));
        Assert.That(AwaitDiagnostics.MarkPhaseMilliseconds("phase.ms", 0L), Is.EqualTo(0L));
    }

    [Test]
    public void MarkPhase_returns_a_fresh_timestamp_for_a_nonzero_start()
    {
        var start = System.Diagnostics.Stopwatch.GetTimestamp();

        Assert.That(AwaitDiagnostics.MarkPhaseMicroseconds("phase.us", start), Is.GreaterThanOrEqualTo(start));
        Assert.That(AwaitDiagnostics.MarkPhaseMilliseconds("phase.ms", start), Is.GreaterThanOrEqualTo(start));
    }

    [Test]
    public void A_census_report_writes_only_the_names_whose_count_moved()
    {
        var moving = AwaitDiagnostics.NewCensusCell();
        var idle = AwaitDiagnostics.NewCensusCell();
        var census = new Dictionary<string, long[]> { ["moving"] = moving, ["idle"] = idle };
        moving[0] = 3;
        var lines = new List<string>();

        AwaitDiagnostics.WriteChangedCensus(census, lines.Add);
        Assert.That(lines, Has.Count.EqualTo(2), "the first report writes every name, idle ones at zero");

        lines.Clear();
        moving[0] = 5;
        AwaitDiagnostics.WriteChangedCensus(census, lines.Add);
        Assert.That(lines, Has.Count.EqualTo(1));
        Assert.That(lines[0], Does.Contain("region=moving").And.Contain("count=5"), "a line still carries the cumulative total");

        lines.Clear();
        AwaitDiagnostics.WriteChangedCensus(census, lines.Add);
        Assert.That(lines, Is.Empty);
    }
}
