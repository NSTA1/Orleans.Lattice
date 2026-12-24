using System.Collections.Concurrent;
using System.Globalization;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// The writes that meet a range delete: counters that are increased again after one or during one (#7021,
/// #7022), keys that are written while one runs over them, and atomic batches that commit around one (#7006).
/// </summary>
internal sealed partial class OracleWorkload
{
    private const int CountersPerWindow = 6;
    private const int RacedKeys = 24;
    private const int RacedWindows = 6;
    private static readonly TimeSpan RacePause = TimeSpan.FromSeconds(15);
    private readonly ConcurrentDictionary<string, string> _named = new(StringComparer.Ordinal);

    private async Task RaceAsync(int worker, Task mayStart, CancellationToken stop)
    {
        await mayStart.ConfigureAwait(false);
        await AllOrFirstFaultAsync([
            CountersAsync(worker, trees.First, trees.FirstModel, stop),
            CountersAsync(worker, trees.Second, trees.SecondModel, stop),
            RacesAsync(worker, stop)]).ConfigureAwait(false);
    }

    /// <summary>
    /// Increases counters, deletes them, by range or one by one, and increases them again. Every increase has a replica of
    /// its own, so what it adds does not depend on what was read before, and an amount that a delete removed
    /// and that comes back is seen.
    /// </summary>
    private async Task CountersAsync(int worker, string tree, OracleModel model, CancellationToken stop)
    {
        var lattice = grains.GetGrain<ILattice>(tree);
        var amounts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var random = new Random(0x100 + worker);
        string Key(int index) => string.Create(CultureInfo.InvariantCulture, $"c{worker:x2}/{index:x8}");

        async Task AddAsync(string key)
        {
            watch.Touch(tree, key);
            var call = await TryAsync("count-add", () => lattice.GCounter(key).IncrementAsync(Guid.NewGuid().ToString("N"))).ConfigureAwait(false);
            Book(key, amounts.GetValueOrDefault(key) + 1, call);
        }

        void Book(string key, int amount, OracleCall call)
        {
            model.Record(key, amount, call);
            Settled(key, amount);
        }

        void Settled(string key, int amount)
        {
            amounts[key] = amount;
            if (!model.IsRetired(key))
            {
                watch.Acknowledge(tree, key, amount);
            }
        }

        for (var round = 0; !stop.IsCancellationRequested; round++)
        {
            // A few windows, each used often enough that its counters go through many deletes.
            var from = random.Next(4) * CountersPerWindow;
            var usable = Enumerable.Range(from, CountersPerWindow).Select(Key).Where(key => !model.IsRetired(key)).ToArray();
            for (var times = random.Next(1, 3); times > 0 && !stop.IsCancellationRequested; times--)
            {
                await Task.WhenAll(usable.Where(_ => random.Next(3) > 0).ToArray().Select(AddAsync)).ConfigureAwait(false);
            }

            foreach (var key in usable) watch.Touch(tree, key);
            if (round % 3 == 1)
            {
                // One by one: a single delete goes only to the shard that owns the key, a range delete to every shard.
                await Task.WhenAll(usable.Select(async key => Book(key, OracleModel.Absent, await TryAsync("count-delete", () => lattice.DeleteAsync(key)).ConfigureAwait(false)))).ConfigureAwait(false);
                await Task.WhenAll(usable.Where(key => !model.IsRetired(key)).ToArray().Select(AddAsync)).ConfigureAwait(false);
                await PauseAsync(stop).ConfigureAwait(false);
                continue;
            }

            var deleting = TryAsync("count-delete", () => lattice.DeleteRangeAsync(Key(from), Key(from + CountersPerWindow)));
            if (round % 3 == 2)
            {
                // Some are increased while the delete runs. The others show what the delete alone does.
                var during = usable.Where((_, i) => i % 2 == 0).ToArray();
                await Task.Delay(random.Next(30), CancellationToken.None).ConfigureAwait(false);
                var adding = during.Select(key => TryAsync("count-add", () => lattice.GCounter(key).IncrementAsync(Guid.NewGuid().ToString("N")))).ToArray();
                var deleted = await deleting.ConfigureAwait(false);
                foreach (var (key, added) in during.Zip(await Task.WhenAll(adding).ConfigureAwait(false)))
                {
                    model.RecordOverlap(key, 1, added, deleted);
                    if (model.IsRetired(key))
                    {
                        model.Record(key, amounts.GetValueOrDefault(key) + 1, added);
                    }
                }

                foreach (var key in usable.Except(during, StringComparer.Ordinal)) Book(key, OracleModel.Absent, deleted);
                foreach (var (key, found) in await SettleAsync("count-overlap", lattice, model, during).ConfigureAwait(false)) Settled(key, found);
            }
            else
            {
                var deleted = await deleting.ConfigureAwait(false);
                foreach (var key in usable) Book(key, OracleModel.Absent, deleted);
                // Without an answer it is open whether an older amount is still there, or an older increase still to come.
                await Task.WhenAll(usable.Where((key, i) => i % 2 == 0 && !model.IsRetired(key)).ToArray().Select(AddAsync)).ConfigureAwait(false);
            }

            await PauseAsync(stop).ConfigureAwait(false);
            await SettleAsync("count", lattice, model, Enumerable.Range(0, 4 * CountersPerWindow).Select(Key)).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Writes keys while a range delete runs over them: with a plain batch, with an atomic batch, and with an
    /// atomic batch across both trees of which only the second is being deleted. Then once in order.
    /// </summary>
    private async Task RacesAsync(int worker, CancellationToken stop)
    {
        var (first, second) = (grains.GetGrain<ILattice>(trees.First), grains.GetGrain<ILattice>(trees.Second));
        var random = new Random(0x200 + worker);
        string Key(int index) => string.Create(CultureInfo.InvariantCulture, $"r{worker:x2}/{index:x8}");
        for (var version = 1; !stop.IsCancellationRequested; version++)
        {
            var written = version;
            var from = random.Next(RacedWindows) * RacedKeys;
            var keys = Enumerable.Range(from, RacedKeys).Select(Key).Where(key => !trees.SecondModel.IsRetired(key) && !trees.FirstModel.IsRetired(key)).ToArray();
            if (keys.Length < RacedKeys / 2)
            {
                continue;
            }

            var raced = version % 4 == 0 ? keys : keys.Where((_, i) => i % 4 == 0).ToArray();
            foreach (var key in keys)
            {
                watch.Touch(trees.Second, key);
                watch.Touch(trees.First, key);
            }

            Task<OracleCall> DeleteAsync() => TryAsync("race-delete", () => second.DeleteRangeAsync(Key(from), Key(from + RacedKeys)));
            Task<OracleCall> WriteAsync() => (written % 4) switch
            {
                0 => TryAsync("race-set", () => second.SetManyAsync(Entries(raced, written, valueBytes))),
                1 => TryAsync("race-saga-cross-tree", async () =>
                {
                    var batch = grains.BeginAtomicWrite(Guid.NewGuid().ToString("N")).ForTree(trees.First);
                    foreach (var key in raced) batch.Set(key, OracleModel.Value(key, written, 64));
                    batch.ForTree(trees.Second);
                    foreach (var key in raced) batch.Set(key, OracleModel.Value(key, written, 64));
                    if (await batch.CommitAsync().ConfigureAwait(false) != CrossTreeAtomicWriteOutcome.Committed)
                    {
                        throw new InvalidOperationException("The batch did not commit.");
                    }
                }),
                _ => TryAsync("race-saga", () => second.SetManyAtomicAsync(Entries(raced, written, 64))),
            };

            var inOrder = version % 4 == 3;
            OracleCall deleted, wrote;
            if (inOrder)
            {
                deleted = await DeleteAsync().ConfigureAwait(false);
                wrote = await WriteAsync().ConfigureAwait(false);
            }
            else
            {
                // Either may begin first. A batch takes longer than a delete, so it gets the longer lead.
                var lead = random.Next(-40, 120);
                var writing = AfterAsync(-lead, WriteAsync);
                deleted = await AfterAsync(lead, DeleteAsync).ConfigureAwait(false);
                wrote = await writing.ConfigureAwait(false);
            }

            foreach (var key in keys)
            {
                var isRaced = Array.IndexOf(raced, key) >= 0;
                if (isRaced && version % 4 == 1)
                {
                    trees.FirstModel.Record(key, version, wrote);
                }

                if (isRaced && !inOrder)
                {
                    trees.SecondModel.RecordOverlap(key, version, wrote, deleted);
                    continue;
                }

                trees.SecondModel.Record(key, OracleModel.Absent, deleted);
                if (isRaced)
                {
                    trees.SecondModel.Record(key, version, wrote);
                }
            }

            var all = Enumerable.Range(0, RacedWindows * RacedKeys).Select(Key).ToArray();
            foreach (var (key, found) in await SettleAsync("race", second, trees.SecondModel, all).ConfigureAwait(false)) watch.Acknowledge(trees.Second, key, found);
            foreach (var (key, found) in await SettleAsync("race", first, trees.FirstModel, all).ConfigureAwait(false)) watch.Acknowledge(trees.First, key, found);
            await PauseAsync(stop).ConfigureAwait(false);
        }
    }

    /// <summary>Keeps these writers small beside the steady load, which must stay comparable to that of earlier runs.</summary>
    private static async Task PauseAsync(CancellationToken stop) =>
        await Task.Delay(RacePause, stop).ContinueWith(static _ => { }, CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default).ConfigureAwait(false);

    private static async Task<OracleCall> AfterAsync(int milliseconds, Func<Task<OracleCall>> call)
    {
        if (milliseconds > 0)
        {
            await Task.Delay(milliseconds).ConfigureAwait(false);
        }

        return await call().ConfigureAwait(false);
    }

    /// <summary>
    /// Reads keys that nothing writes now, names each wrong one, and settles those that an overlap left open.
    /// Returns what each key that is not wrong or retired holds.
    /// </summary>
    private async Task<IReadOnlyList<(string Key, int Found)>> SettleAsync(string operation, ILattice lattice, OracleModel model, IEnumerable<string> keys)
    {
        var asked = keys.ToList();
        IReadOnlyDictionary<string, byte[]> read = new Dictionary<string, byte[]>();
        if (!(await TryAsync("settle", async () => read = await lattice.GetManyAsync(asked).ConfigureAwait(false)).ConfigureAwait(false)).IsAcknowledged)
        {
            return [];
        }

        var settled = new List<(string, int)>();
        foreach (var key in asked)
        {
            var found = OracleModel.VersionOf(key, read.GetValueOrDefault(key));
            var named = $"{operation[..4]} {lattice.GetPrimaryKeyString()} {key}";
            if (!model.Settle(key, found))
            {
                // Once for each state of the key: a wrong value that stays is one fault, however often it is read.
                var state = $"{found} {model.History(key)}";
                if (_named.TryGetValue(named, out var before) && before == state)
                {
                    continue;
                }

                _named[named] = state;
                counters.Add($"live:{operation}-{(found == OracleModel.Absent ? "absent" : "wrong-value")}");
                Console.WriteLine($"[oracle] live-wrong at={DateTime.UtcNow:HH:mm:ss.fff} by={operation} {lattice.GetPrimaryKeyString()} {key}: found version {found}, may be {string.Join(',', model.Allowed(key))}; {model.History(key)}");
            }
            else if (!model.IsRetired(key))
            {
                if (_named.TryRemove(named, out _))
                {
                    Console.WriteLine($"[oracle] right again at={DateTime.UtcNow:HH:mm:ss.fff} by={operation} {lattice.GetPrimaryKeyString()} {key}: found version {found}; {model.History(key)}");
                }

                settled.Add((key, found));
            }
        }

        return settled;
    }
}
