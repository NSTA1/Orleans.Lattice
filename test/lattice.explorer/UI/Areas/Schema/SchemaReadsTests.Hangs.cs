using Orleans.Lattice.Explorer.UI.Areas.Schema;

namespace Orleans.Lattice.Explorer.Tests.UI.Areas.Schema;

/// <summary>
/// The directory's row reads against grains that never answer (#6480): a silo still
/// replaying its write-ahead log after a restart can leave a schema read pending
/// indefinitely, and the listing must settle on a failed row rather than wait on it.
/// </summary>
public sealed partial class SchemaReadsTests
{
    [Test]
    public async Task A_policy_read_that_never_answers_fails_its_row_and_is_not_remembered()
    {
        UseTrees("orders");
        Schema.Versions["orders"] = new(2, 1);
        Schema.Hangs.Add("GetPolicy");

        var pending = Directory.GetAsync(refresh: false, CancellationToken.None);
        await CalledAsync("GetPolicy", 1);
        Time.Advance(SchemaDirectory.RowReadTimeout);
        var row = (await pending).Find("orders")!;

        Schema.Hangs.Clear();
        Schema.Policies["orders"] = SchemaTestData.Policy();
        var again = (await Directory.GetAsync(refresh: false, CancellationToken.None)).Find("orders")!;

        Assert.Multiple(() =>
        {
            Assert.That(row.PolicyState, Is.EqualTo(SchemaReadState.Failed));
            Assert.That(row.VersionState, Is.EqualTo(SchemaReadState.Read));
            Assert.That(Schema.CountOf("GetPolicy"), Is.EqualTo(2));
            Assert.That(again.PolicyState, Is.EqualTo(SchemaReadState.Read));
            Assert.That(again.IsGoverned, Is.True);
        });
    }

    [Test]
    public async Task A_grants_probe_that_never_answers_fails_its_row_closed()
    {
        UseTrees("orders");
        Schema.Policies["orders"] = SchemaTestData.Policy();
        Schema.Hangs.Add("ProbeCapabilities");

        var pending = Directory.GetAsync(refresh: false, CancellationToken.None);
        await CalledAsync("ProbeCapabilities", 1);
        Time.Advance(SchemaDirectory.RowReadTimeout);
        var row = (await pending).Find("orders")!;

        Assert.Multiple(() =>
        {
            Assert.That(row.CanScanCompliance, Is.False);
            Assert.That(row.PolicyState, Is.EqualTo(SchemaReadState.Failed));
            Assert.That(row.VersionState, Is.EqualTo(SchemaReadState.Failed));
        });
    }

    private async Task CalledAsync(string verb, int count)
    {
        // The reads are dispatched without awaiting the clock, so this settles in a
        // handful of turns; the bound only turns a wiring mistake into a failure.
        for (var turn = 0; turn < 10_000 && Schema.CountOf(verb) < count; turn++)
        {
            await Task.Yield();
        }

        Assert.That(Schema.CountOf(verb), Is.GreaterThanOrEqualTo(count), $"{verb} was never called.");
    }
}
