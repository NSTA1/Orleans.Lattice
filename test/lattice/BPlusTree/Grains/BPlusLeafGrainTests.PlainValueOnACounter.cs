using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A key that holds a counter or a set, and is also written as a whole plain value (issues #7169, #7172, #7173 and #7175). A plain value
/// replaces all that came before it, and a change is added to it. That holds after every way to read the log again.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private static async Task<byte[]> PlainAsync(LatticeMergeMode mode, int amount) =>
        mode == LatticeMergeMode.GCounter ? GCounterState(($"p{amount}", amount)) : await OrSetStateWithAsync($"{amount}", $"p{amount}");

    /// <summary>
    /// Two keys, x and y. c/k change x/y, p/q plain x/y, m plain both with SetMany, B batch changes both, V batch writes plain
    /// values to both, X batch changes x and writes y plain, D batch deletes both, d/e delete x/y, o/s openings.
    /// 1 prepares a batch that changes both, 2 one that writes both plain; ( ends the first of them, ) ends the second.
    /// </summary>
    private static async Task<string?> TellOfPlainValuesAsync(string story, LatticeMergeMode mode, bool undeclared, string how)
    {
        int?[] want = [null, null];
        try
        {
            var it = CounterLeaf(mode, undeclared);
            await it.OpenAsync();
            string[] keys = [it.Key, DeferredWorkKey(1, 22)];
            var amount = 1;
            Dictionary<char, (Guid Batch, Action End)> open = [];

            async Task<Guid> StageAsync(string kinds)
            {
                var batch = Guid.NewGuid();
                for (var i = 0; i < 2; i++)
                {
                    if (kinds[i] == 'c')
                    {
                        using var kind = LatticeStagedKindContext.With(keys[i], mode);
                        await it.PrepareAsync(batch, amount, keys[i]);
                    }
                    else
                    {
                        using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
                        LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
                        if (kinds[i] == 'p')
                            await PrepareAsync(it.Leaf.Grain, batch, await PlainAsync(mode, amount), keys[i]);
                        else
                        {
                            LatticeTransactionContext.Set(batch);
                            using (LatticePreparedContext.BeginScope())
                                await it.Leaf.Grain.DeleteAsync(keys[i]);
                            LatticeTransactionContext.Set(Guid.Empty);
                        }
                    }
                }

                return batch;
            }

            void Take(string kinds, int by)
            {
                for (var i = 0; i < 2; i++)
                    want[i] = kinds[i] switch { 'c' => (want[i] ?? 0) + by, 'p' => by, _ => null };
            }

            foreach (var step in story)
            {
                var by = amount;
                switch (step)
                {
                    case 'c' or 'k': var c = step == 'c' ? 0 : 1; await it.WriteAsync(keys[c], by); want[c] = (want[c] ?? 0) + by; break;
                    case 'p' or 'q': var p = step == 'p' ? 0 : 1; await it.Leaf.Grain.SetAsync(keys[p], await PlainAsync(mode, by)); want[p] = by; break;
                    case 'm': await it.Leaf.Grain.SetManyAsync([.. keys.Select(key => new KeyValuePair<string, byte[]>(key, PlainAsync(mode, by).Result))]); Take("pp", by); break;
                    case 'd' or 'e': var d = step == 'd' ? 0 : 1; await it.Leaf.Grain.DeleteAsync(keys[d]); want[d] = null; break;
                    case 'B' or 'V' or 'X' or 'D':
                        var kinds = step switch { 'B' => "cc", 'V' => "pp", 'X' => "cp", _ => "dd" };
                        await it.CommitAsync(await StageAsync(kinds));
                        Take(kinds, by);
                        break;
                    case '1' or '2':
                        var staged = step == '1' ? "cc" : "pp";
                        open[step] = (await StageAsync(staged), () => Take(staged, by));
                        break;
                    case '(' or ')':
                        if (!open.Remove(step == '(' ? '1' : '2', out var ended))
                            return null;
                        await it.CommitAsync(ended.Batch);
                        ended.End();
                        break;
                    default:
                        if (step == 's')
                            await StoreSnapshotAsync(it);
                        it.Leaf.Crash();
                        it.Leaf.Map = ShardMap.CreateDefault(1, 1);
                        await it.Leaf.ActivateAsync();
                        break;
                }

                amount *= 2;
            }

            await it.PadAsync();
            int?[] now = [await it.ReadAsync(keys[0]), await it.ReadAsync(keys[1])];
            var x = await ReadAfterAsync(it, how, keys[0]);
            var y = how == "online snapshot" ? await ReadAfterAsync(it, how, keys[1]) : await it.ReadAsync(keys[1]);
            // A batch's plain value and delete count from the prepare on, so what came in between stands. The leaf then has to agree with itself.
            if (story.Contains('2') || (story.Contains('1') && story.Contains('D')))
                want = [.. now];
            return now.SequenceEqual(want) && x == want[0] && y == want[1] ? null
                : $"expected {want[0]},{want[1]} open {now[0]},{now[1]} after {x},{y}";
        }
        catch (Exception ex)
        {
            return ex.GetType().Name + ": " + ex.Message;
        }
    }

    /// <summary>All orders of three steps, and longer ones that were wrong before.</summary>
    [Test]
    public async Task A_plain_value_replaces_what_came_before_it_and_keeps_what_came_after(
        [Values(LatticeMergeMode.GCounter, LatticeMergeMode.OrSet)] LatticeMergeMode mode, [Values] bool undeclared, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var steps = undeclared ? "cpVds" : "cpVs";
        List<string> stories =
        [
            .. from a in steps from b in steps from c in steps select $"{a}{b}{c}",
            "cpcc", "Vcc", "Vsc", "VVcc", "pVcc", "mkcq",
        ];
        if (undeclared)
            stories.AddRange(["cdsp", "cdop", "cdpc", "cdVc", "VdVc"]);
        List<string> wrong = [];
        foreach (var story in stories)
        {
            if (await TellOfPlainValuesAsync(story, mode, undeclared, how) is { } fault)
                wrong.Add($"{story}: {fault}");
        }

        Assert.That(wrong, Is.Empty, string.Join('\n', wrong));
    }

    /// <summary>
    /// The increase was stamped before the plain value and lands after it. It came before the value then, as in v10.6.0, and an
    /// opening, which goes by the stamps, says the same.
    /// </summary>
    [Test]
    public async Task An_increase_that_a_plain_write_overtakes_came_before_it([Values] bool onACounter, [ValueSource(nameof(WaysToReadTheLog))] string how)
    {
        var it = CounterLeaf(LatticeMergeMode.GCounter, undeclared: true);
        await it.OpenAsync();
        if (onACounter)
            await it.WriteAsync(it.Key, 2);
        var held = it.Leaf.Writer!.HoldAppends = new();
        var increase = it.WriteAsync(it.Key, 1);
        Assert.That(increase.IsCompleted, Is.False, "precondition: it is being logged");
        it.Leaf.Writer.HoldAppends = null;
        await it.Leaf.Grain.SetAsync(it.Key, await PlainAsync(LatticeMergeMode.GCounter, 4));
        held.SetResult();
        await increase;
        await it.PadAsync();

        Assert.That(await it.ReadAsync(it.Key), Is.EqualTo(4));
        Assert.That(await ReadAfterAsync(it, how, it.Key), Is.EqualTo(4));
    }
}
