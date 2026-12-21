using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.Storage;

/// <summary>
/// The WAL-saturation input (epic #6907, item #6911): a partition whose own
/// acute input crossed trips only the account its placement names, the
/// retention and pipelining causes never trip, and several inputs on one target
/// name the most specific.
/// </summary>
public sealed partial class EstateLoadInputEvaluatorTests
{
    [TestCase(WalSaturationCause.DispatchTimeouts, "dispatch_timeouts")]
    [TestCase(WalSaturationCause.ProviderFailures, "provider_failures")]
    [TestCase(WalSaturationCause.FlushLatency, "flush_latency")]
    public async Task An_acute_wal_partition_trips_only_the_account_it_is_placed_on(WalSaturationCause cause, string tag)
    {
        var input = new RecordingInput();
        var ledger = new WalAcutePartitionLedger();
        ledger.Enable();
        using var evaluator = Create(
            input, [Tally(AccountA), Tally(AccountB)], await PlacedResolverAsync(Identity("a"), Identity("b")), ledger);
        ledger.Note(Tree, 1, cause);

        evaluator.EvaluateWindow();

        Assert.Multiple(() =>
        {
            Assert.That(input.Trips, Is.EqualTo(new[]
            {
                (AccountB, EstateLoadCause.WalSaturation,
                    (string?)$"WAL partition 1 of tree '{Tree}' crossed its {tag} saturation threshold"),
            }));
            Assert.That(input.Cleans, Is.EqualTo(new[] { AccountA }));
        });
    }

    [Test]
    public async Task A_saturated_partition_trips_its_account_even_with_no_call_recorded_against_it()
    {
        var input = new RecordingInput();
        var ledger = new WalAcutePartitionLedger();
        ledger.Enable();
        using var evaluator = Create(input, [], await PlacedResolverAsync(Identity("a"), Identity("b")), ledger);
        ledger.Note(Tree, 0, WalSaturationCause.ProviderFailures);
        ledger.Note(Tree, 1, WalSaturationCause.DispatchTimeouts);

        evaluator.EvaluateWindow();

        Assert.That(input.Trips.Select(trip => (trip.Target, trip.Cause)), Is.EquivalentTo(new[]
        {
            (AccountA, EstateLoadCause.WalSaturation),
            (AccountB, EstateLoadCause.WalSaturation),
        }));
    }

    [TestCase(WalSaturationCause.MaterialiserDrainLag)]
    [TestCase(WalSaturationCause.MaterialiserPinLatency)]
    [TestCase(WalSaturationCause.AdmissionDepth)]
    [TestCase(WalSaturationCause.None)]
    public async Task Retention_and_pipelining_causes_never_trip(WalSaturationCause cause)
    {
        var input = new RecordingInput();
        var ledger = new WalAcutePartitionLedger();
        ledger.Enable();
        using var evaluator = Create(input, [Tally(AccountA)], await PlacedResolverAsync(Identity("a")), ledger);
        ledger.Note(Tree, 0, cause);

        evaluator.EvaluateWindow();

        Assert.That(input.Trips, Is.Empty);
        Assert.That(input.Cleans, Is.EqualTo(new[] { AccountA }));
    }

    [Test]
    public async Task A_partition_this_silo_has_not_placed_trips_nothing()
    {
        var input = new RecordingInput();
        var ledger = new WalAcutePartitionLedger();
        ledger.Enable();
        using var evaluator = Create(input, [Tally(AccountA)], await PlacedResolverAsync(), ledger);
        ledger.Note(Tree, 0, WalSaturationCause.DispatchTimeouts);

        evaluator.EvaluateWindow();

        Assert.That(input.Trips, Is.Empty, "no placement pin has been read for the tree, so no account can be named");
    }

    [Test]
    public async Task When_several_inputs_hold_the_trip_names_the_most_specific()
    {
        var c = Account("c");
        var d = Account("d");
        var input = new RecordingInput();
        var ledger = new WalAcutePartitionLedger();
        ledger.Enable();
        var a = Tally(AccountA);
        var b = Tally(AccountB);
        var cTally = Tally(c);
        var dTally = Tally(d);
        using var evaluator = Create(input, [a, b, cTally, dTally], await PlacedResolverAsync(Identity("a"), Identity("b")), ledger);

        // A: everything. B: all but throttling. C: a failed, stalled background
        // call. D: a stall alone.
        for (var i = 0; i < 100; i++)
            a.Record(StorageCallKind.Request, Fast, failed: false);
        a.NoteRetry(429);
        ledger.Note(Tree, 0, WalSaturationCause.DispatchTimeouts);
        ledger.Note(Tree, 1, WalSaturationCause.DispatchTimeouts);
        foreach (var tally in new[] { a, b, cTally })
            tally.Record(StorageCallKind.Background, Stall, failed: true);
        dTally.Record(StorageCallKind.Foreground, Stall, failed: false);

        evaluator.EvaluateWindow();

        Assert.That(input.Trips.Select(trip => (trip.Target, trip.Cause)), Is.EqualTo(new[]
        {
            (AccountA, EstateLoadCause.Throttle),
            (AccountB, EstateLoadCause.WalSaturation),
            (c, EstateLoadCause.BackgroundStall),
            (d, EstateLoadCause.StorageStall),
        }), "one report per target, naming the most specific input");
    }
}
