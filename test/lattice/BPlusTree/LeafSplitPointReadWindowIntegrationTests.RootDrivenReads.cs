using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #6958: the serial reads a shard root lets run beside a leaf division it is
/// driving are served while the division is held, and each returns every acknowledged row.
/// </summary>
public sealed partial class LeafSplitPointReadWindowIntegrationTests
{
    // A first division held at its link is left out: the shard root already routes through
    // the new root, which is still being initialised, so every descent waits for it.
    [TestCase(SplitReadWindow.Transfer, Division.First)]
    [TestCase(SplitReadWindow.Transfer, Division.Later)]
    [TestCase(SplitReadWindow.Link, Division.Later)]
    [TestCase(SplitReadWindow.DivisionCall, Division.First)]
    [TestCase(SplitReadWindow.DivisionCall, Division.Later)]
    public async Task Serial_reads_run_beside_a_root_driven_division_and_a_count_waits(SplitReadWindow window, Division division)
    {
        var held = await HoldDivisionAsync("serial-reads", window, division, asyncCompletion: true, batchTrigger: true);
        var shard = held.Shard;
        var keys = Enumerable.Range(0, held.AcknowledgedCount).Select(Key).ToList();
        var values = Enumerable.Range(0, held.AcknowledgedCount).Select(Value).ToList();

        var single = new List<(byte[]? Value, bool Exists, VersionedValue Versioned, LwwEntry? Raw)>();
        foreach (var key in keys)
        {
            single.Add((
                await shard.GetAsync(key).WaitAsync(InWindowBudget),
                await shard.ExistsAsync(key).WaitAsync(InWindowBudget),
                await shard.GetWithVersionAsync(key).WaitAsync(InWindowBudget),
                await shard.GetRawEntryAsync(key).WaitAsync(InWindowBudget)));
        }

        var many = await shard.GetManyAsync(keys).WaitAsync(InWindowBudget);
        var raw = await shard.GetRawEntriesAsync(keys).WaitAsync(InWindowBudget);
        var visible = await shard.GetVisibleRawEntriesAsync(keys).WaitAsync(InWindowBudget);

        // Last, because a waiting serial turn holds the ones behind it.
        var count = shard.CountAsync();
        await Task.Delay(TimeSpan.FromMilliseconds(500));
        var countWaited = !count.IsCompleted;
        var stillHeld = !ReadWindowHold.Released;

        ReadWindowHold.Release();
        await held.Trigger;

        Assert.Multiple(() =>
        {
            Assert.That(stillHeld, Is.True, "precondition: every read was served while the division was held");
            Assert.That(countWaited, Is.True, "a count is not on the list, so it waits for the division");
            Assert.That(single.Select(s => s.Value), Is.EqualTo(values), "GetAsync");
            Assert.That(single.Select(s => s.Exists), Is.All.True, "ExistsAsync");
            Assert.That(single.Select(s => s.Versioned.Value), Is.EqualTo(values), "GetWithVersionAsync");
            Assert.That(single.Select(s => s.Raw?.Value), Is.EqualTo(values), "GetRawEntryAsync");
            Assert.That(keys.Select(k => many.GetValueOrDefault(k)), Is.EqualTo(values), "GetManyAsync");
            Assert.That(raw.Select(r => r?.Value), Is.EqualTo(values), "GetRawEntriesAsync");
            Assert.That(visible.Select(r => r?.Value), Is.EqualTo(values), "GetVisibleRawEntriesAsync");
        });
        Assert.That(await count, Is.EqualTo(keys.Count), "the count, once the division is linked");
        await AssertLinksAndReadsAsync(held, "after the serial reads");
    }
}
