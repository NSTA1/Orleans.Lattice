using NSubstitute;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Views;

namespace Orleans.Lattice.Tests.Views;

/// <summary>
/// Covers <see cref="ViewRebuildWriteBuffer"/>: a rebuild's point writes are
/// collapsed to the last write per view key and landed in one batch, while a
/// range delete keeps its position relative to the buffered writes.
/// </summary>
public class ViewRebuildWriteBufferTests
{
    private static readonly HybridLogicalClock Ts = new() { WallClockTicks = 1 };

    [Test]
    public async Task PointWrites_AreDedupedLastWins_AndFlushedAsOneSetMany()
    {
        var tree = Substitute.For<ILattice>();
        List<KeyValuePair<string, byte[]>>? sent = null;
        tree.SetManyAsync(Arg.Do<List<KeyValuePair<string, byte[]>>>(l => sent = [.. l]), Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);
        var buffer = new ViewRebuildWriteBuffer(tree);

        await buffer.AddAsync(ViewWrite.Upsert("a", [1], Ts), CancellationToken.None);
        await buffer.AddAsync(ViewWrite.Upsert("b", [2], Ts), CancellationToken.None);
        await buffer.AddAsync(ViewWrite.Delete("c", Ts), CancellationToken.None);
        await buffer.AddAsync(ViewWrite.Upsert("a", [3], Ts), CancellationToken.None);
        await buffer.AddAsync(ViewWrite.Upsert("c", [4], Ts), CancellationToken.None);
        Assert.That(buffer.Count, Is.EqualTo(3));
        await tree.DidNotReceiveWithAnyArgs().SetManyAsync(default!, default);

        await buffer.FlushAsync(CancellationToken.None);

        Assert.That(buffer.Count, Is.Zero);
        Assert.That(sent!.Select(e => (e.Key, e.Value[0])), Is.EqualTo(new[] { ("a", (byte)3), ("b", (byte)2), ("c", (byte)4) }));
        await tree.DidNotReceiveWithAnyArgs().DeleteAsync(default!, default);
        await tree.DidNotReceive().SetAsync(Arg.Any<string>(), Arg.Any<byte[]>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task RangeDelete_FlushesBufferedWritesFirst()
    {
        var tree = Substitute.For<ILattice>();
        var order = new List<string>();
        tree.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask).AndDoes(_ => order.Add("setmany"));
        tree.DeleteRangeAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(0).AndDoes(_ => order.Add("range"));
        var buffer = new ViewRebuildWriteBuffer(tree);

        await buffer.AddAsync(ViewWrite.Upsert("a", [1], Ts), CancellationToken.None);
        await buffer.AddAsync(ViewWrite.Upsert("b", [2], Ts), CancellationToken.None);
        await buffer.AddAsync(ViewWrite.RangeDelete("a", "z", Ts), CancellationToken.None);

        Assert.That(order, Is.EqualTo(new[] { "setmany", "range" }));
        Assert.That(buffer.Count, Is.Zero);
    }

    [Test]
    public async Task ReachingCapacity_FlushesTheWindow()
    {
        var tree = Substitute.For<ILattice>();
        var buffer = new ViewRebuildWriteBuffer(tree, capacity: 2);

        await buffer.AddAsync(ViewWrite.Upsert("a", [1], Ts), CancellationToken.None);
        await buffer.AddAsync(ViewWrite.Upsert("a", [2], Ts), CancellationToken.None);
        await tree.DidNotReceiveWithAnyArgs().SetManyAsync(default!, default);
        await buffer.AddAsync(ViewWrite.Upsert("b", [3], Ts), CancellationToken.None);

        await tree.Received(1).SetManyAsync(
            Arg.Is<List<KeyValuePair<string, byte[]>>>(l => l.Count == 2 && l[0].Value[0] == 2),
            Arg.Any<CancellationToken>());
        Assert.That(buffer.Count, Is.Zero);
    }

    [Test]
    public async Task TimedOutBatch_IsSplitAndEveryWriteLands_AndCapacityShrinks()
    {
        var tree = Substitute.For<ILattice>();
        var landed = new Dictionary<string, byte>();
        tree.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                var entries = call.Arg<List<KeyValuePair<string, byte[]>>>();
                if (entries.Count > 2)
                {
                    return Task.FromException(new TimeoutException("Response did not arrive on time"));
                }

                foreach (var e in entries)
                {
                    landed[e.Key] = e.Value[0];
                }

                return Task.CompletedTask;
            });
        var buffer = new ViewRebuildWriteBuffer(tree, capacity: 8);

        for (var i = 0; i < 8; i++)
        {
            await buffer.AddAsync(ViewWrite.Upsert($"k{i}", [(byte)i], Ts), CancellationToken.None);
        }

        Assert.That(buffer.Count, Is.Zero);
        Assert.That(landed.Keys, Is.EquivalentTo(Enumerable.Range(0, 8).Select(i => $"k{i}")));
        Assert.That(landed.All(kv => kv.Key == $"k{kv.Value}"), Is.True);
        Assert.That(buffer.EffectiveCapacity, Is.LessThan(8));
    }

    [Test]
    public async Task TimedOutSingleWrite_IsSurfaced()
    {
        var tree = Substitute.For<ILattice>();
        tree.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromException(new TimeoutException("stuck")));
        tree.SetAsync(Arg.Any<string>(), Arg.Any<byte[]>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromException(new TimeoutException("stuck")));
        var buffer = new ViewRebuildWriteBuffer(tree, capacity: 4);

        await buffer.AddAsync(ViewWrite.Upsert("a", [1], Ts), CancellationToken.None);
        await buffer.AddAsync(ViewWrite.Upsert("b", [2], Ts), CancellationToken.None);

        Assert.ThrowsAsync<TimeoutException>(() => buffer.FlushAsync(CancellationToken.None));
        Assert.That(buffer.Count, Is.EqualTo(2));
    }

    [Test]
    public async Task CapacityRecovers_AfterSuccessfulFlushes()
    {
        var tree = Substitute.For<ILattice>();
        var timeOutNext = true;
        tree.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                if (timeOutNext && call.Arg<List<KeyValuePair<string, byte[]>>>().Count > 1)
                {
                    timeOutNext = false;
                    return Task.FromException(new TimeoutException());
                }

                return Task.CompletedTask;
            });
        var buffer = new ViewRebuildWriteBuffer(tree, capacity: 4);

        for (var i = 0; i < 4; i++)
        {
            await buffer.AddAsync(ViewWrite.Upsert($"k{i}", [1], Ts), CancellationToken.None);
        }

        Assert.That(buffer.EffectiveCapacity, Is.EqualTo(4));
    }
}
