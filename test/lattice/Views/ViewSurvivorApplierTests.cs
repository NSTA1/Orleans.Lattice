using NSubstitute;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Views;

namespace Orleans.Lattice.Tests.Views;

/// <summary>
/// Covers <see cref="ViewSurvivorApplier"/>: a coalesced drain batch sends its
/// non-expiring upserts as one <see cref="ILattice.SetManyAsync"/> call and
/// keeps the per-key path only for writes the batch API cannot express.
/// </summary>
public class ViewSurvivorApplierTests
{
    private static readonly HybridLogicalClock Ts = new() { WallClockTicks = 1 };

    [Test]
    public async Task NonExpiringUpserts_AreAppliedAsOneSetManyCall()
    {
        var tree = Substitute.For<ILattice>();
        List<KeyValuePair<string, byte[]>>? sent = null;
        tree.SetManyAsync(Arg.Do<List<KeyValuePair<string, byte[]>>>(l => sent = l), Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);
        var survivors = Enumerable.Range(0, 5)
            .Select(i => ViewWrite.Upsert($"k{i}", [(byte)i], Ts))
            .ToList();

        var applied = await ViewSurvivorApplier.ApplyAsync(tree, survivors, CancellationToken.None);

        Assert.That(applied, Is.EqualTo(5));
        await tree.Received(1).SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<CancellationToken>());
        await tree.DidNotReceive().SetAsync(Arg.Any<string>(), Arg.Any<byte[]>(), Arg.Any<CancellationToken>());
        Assert.That(sent!.Select(e => e.Key), Is.EqualTo(new[] { "k0", "k1", "k2", "k3", "k4" }));
        Assert.That(sent![3].Value, Is.EqualTo(new byte[] { 3 }));
    }

    [Test]
    public async Task ExpiringUpsertsAndDeletes_KeepPerKeyCalls_AlongsideTheBatch()
    {
        var tree = Substitute.For<ILattice>();
        var future = DateTime.UtcNow.AddHours(1).Ticks;
        var past = DateTime.UtcNow.AddHours(-1).Ticks;
        var survivors = new List<ViewWrite>
        {
            ViewWrite.Upsert("a", [1], Ts),
            ViewWrite.Upsert("b", [2], Ts),
            ViewWrite.Upsert("ttl", [3], Ts, future),
            ViewWrite.Upsert("expired", [4], Ts, past),
            ViewWrite.Delete("gone", Ts),
        };

        var applied = await ViewSurvivorApplier.ApplyAsync(tree, survivors, CancellationToken.None);

        Assert.That(applied, Is.EqualTo(5));
        await tree.Received(1).SetManyAsync(
            Arg.Is<List<KeyValuePair<string, byte[]>>>(l => l.Count == 2 && l[0].Key == "a" && l[1].Key == "b"),
            Arg.Any<CancellationToken>());
        await tree.Received(1).SetAsync("ttl", Arg.Any<byte[]>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>());
        await tree.Received(1).DeleteAsync("expired", Arg.Any<CancellationToken>());
        await tree.Received(1).DeleteAsync("gone", Arg.Any<CancellationToken>());
        await tree.DidNotReceive().SetAsync(Arg.Any<string>(), Arg.Any<byte[]>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task SingleNonExpiringUpsert_UsesPlainSet()
    {
        var tree = Substitute.For<ILattice>();

        await ViewSurvivorApplier.ApplyAsync(tree, [ViewWrite.Upsert("only", [9], Ts)], CancellationToken.None);

        await tree.Received(1).SetAsync("only", Arg.Is<byte[]>(v => v[0] == 9), Arg.Any<CancellationToken>());
        await tree.DidNotReceive().SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<CancellationToken>());
    }
}
