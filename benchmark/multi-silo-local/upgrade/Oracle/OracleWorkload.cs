using System.Collections.Concurrent;
using System.Globalization;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Benchmark.UpgradeOracle;

/// <summary>
/// The operations that run while the silos are replaced. Each writer owns its keys and makes one
/// operation at a time on them, so <see cref="OracleModel"/> always knows what they must hold.
/// </summary>
internal sealed partial class OracleWorkload(IGrainFactory grains, OracleTrees trees, OracleCounters counters, OracleRestartWatch watch, int valueBytes, OraclePace? pace = null)
{
    private const int BatchKeys = 32;
    private const int SagaKeys = 6;
    private const int SweptKeys = 64;
    private const int FirstBatchWriter = 0x80;
    private const int FirstRefillWriter = 0xc0;
    private const int RefilledKeys = 40;

    private readonly ConcurrentBag<(string[] InFirst, string[] InSecond)> _groups = [];

    /// <summary>The keys of every atomic batch: those of one group must all have the same version.</summary>
    public IEnumerable<(string[] InFirst, string[] InSecond)> Groups => _groups;

    /// <summary>Whether <paramref name="key"/> is one that only atomic batches write.</summary>
    public static bool IsBatchKey(string key) => key.StartsWith('g');

    /// <summary>Runs until <paramref name="stop"/>, then waits for the calls in flight.</summary>
    public Task RunAsync(int writers, int batchWriters, int refillWriters, int sagaWriters, int racingWriters, Task racesMayStart, CancellationToken stop) =>
        AllOrFirstFaultAsync(Enumerable.Range(0, writers).Select(w => new Writer(this, w, trees.First, trees.FirstModel).RunAsync(stop))
            .Concat(Enumerable.Range(FirstBatchWriter, batchWriters).Select(w => new Writer(this, w, trees.First, trees.FirstModel).RunBatchesAsync(stop)))
            .Concat(Enumerable.Range(FirstRefillWriter, refillWriters).Select(w => new Writer(this, w, trees.Second, trees.SecondModel).RunRefillsAsync(stop)))
            .Concat(Enumerable.Range(0, sagaWriters).Select(w => SagasAsync(w, stop)))
            .Concat(Enumerable.Range(0, racingWriters).Select(w => RaceAsync(w, racesMayStart, stop))));

    /// <summary>
    /// Waits for all of <paramref name="tasks"/>, or fails with the first that fails. They run until the
    /// load stops, so one that ended early would otherwise leave its part of the load out unseen.
    /// </summary>
    private static async Task AllOrFirstFaultAsync(IEnumerable<Task> tasks)
    {
        await foreach (var task in Task.WhenEach(tasks).ConfigureAwait(false))
        {
            await task.ConfigureAwait(false);
        }
    }

    /// <summary>Makes one call, counts it, and says when it ran and whether it was acknowledged.</summary>
    private async Task<OracleCall> TryAsync(string operation, Func<Task> call)
    {
        if (pace is not null && OracleWriteRate.Counts(operation))
        {
            await pace.WaitAsync().ConfigureAwait(false);
        }

        var started = DateTime.UtcNow;
        try
        {
            await call().ConfigureAwait(false);
            counters.Add("ok:" + operation);
            return new OracleCall(operation, started, DateTime.UtcNow, Fault: null);
        }
        catch (Exception ex)
        {
            counters.Add("failed:" + operation);
            counters.Add($"class:{operation}:{ex.GetType().Name}");
            var failed = new OracleCall(operation, started, DateTime.UtcNow, ex.GetType().Name);
            await Task.Delay(500).ConfigureAwait(false);
            return failed;
        }
    }

    private async Task SagasAsync(int worker, CancellationToken stop)
    {
        var first = grains.GetGrain<ILattice>(trees.First);
        for (var n = 0; !stop.IsCancellationRequested; n++)
        {
            // The keys of one batch are far apart, so that they fall in different leaves.
            var keys = Enumerable.Range(0, SagaKeys).Select(k => string.Create(CultureInfo.InvariantCulture, $"g{k}/{worker:x2}/{n:x8}")).ToArray();
            // First of all, so that they are written while the leaves of the second tree still open.
            var isCrossTree = n % 5 is 0 or 1;
            var inFirst = isCrossTree ? keys[..(SagaKeys / 2)] : keys;
            var inSecond = isCrossTree ? keys[(SagaKeys / 2)..] : [];
            _groups.Add((inFirst, inSecond));
            if (n % 5 == 4)
            {
                await AbortedAsync(first, keys, viaDeletedTree: n % 15 == 4).ConfigureAwait(false);
                continue;
            }

            for (var version = 1; version <= 2 && !stop.IsCancellationRequested; version++)
            {
                foreach (var key in inFirst) watch.Touch(trees.First, key);
                foreach (var key in inSecond) watch.Touch(trees.Second, key);
                var committed = true;
                var landed = isCrossTree
                    ? await TryAsync("saga-cross-tree", async () =>
                    {
                        var batch = grains.BeginAtomicWrite(Guid.NewGuid().ToString("N")).ForTree(trees.First);
                        foreach (var key in inFirst) batch.Set(key, OracleModel.Value(key, version, 64));
                        batch.ForTree(trees.Second);
                        foreach (var key in inSecond) batch.Set(key, OracleModel.Value(key, version, 64));
                        committed = await batch.CommitAsync().ConfigureAwait(false) == CrossTreeAtomicWriteOutcome.Committed;
                    }).ConfigureAwait(false)
                    : await TryAsync("saga", () => first.SetManyAtomicAsync(Entries(keys, version, 64))).ConfigureAwait(false);
                if (landed.IsAcknowledged && !committed)
                {
                    counters.Add("live:saga-refused");
                    break;
                }

                foreach (var key in inFirst) trees.FirstModel.Record(key, version, landed);
                foreach (var key in inSecond) trees.SecondModel.Record(key, version, landed);
                if (!landed.IsAcknowledged)
                {
                    break;
                }

                foreach (var key in inFirst) watch.Acknowledge(trees.First, key, version);
                foreach (var key in inSecond) watch.Acknowledge(trees.Second, key, version);
            }
        }
    }

    /// <summary>An atomic batch that must not commit: its keys stay absent whatever the call reports.</summary>
    private async Task AbortedAsync(ILattice first, string[] keys, bool viaDeletedTree)
    {
        if (viaDeletedTree)
        {
            // Its half on the live tree is prepared, and must be taken back.
            await TryAsync("saga-abort-deleted-tree", async () =>
            {
                var batch = grains.BeginAtomicWrite(Guid.NewGuid().ToString("N")).ForTree(trees.First);
                foreach (var key in keys) batch.Set(key, OracleModel.Value(key, 1, 64));
                batch.ForTree(trees.Deleted).Set("x", [1]);
                if (await batch.CommitAsync().ConfigureAwait(false) == CrossTreeAtomicWriteOutcome.Committed)
                {
                    counters.Add("live:saga-committed-to-deleted-tree");
                }
            }).ConfigureAwait(false);
            return;
        }

        await TryAsync("saga-abort-precondition", async () =>
        {
            var outcome = await first.SetManyAtomicWhereAsync(Entries(keys, 1, 64), LatticePredicateNode.TypeOf(null, LatticeValueKind.Object)).ConfigureAwait(false);
            if (outcome != AtomicWriteOutcome.PreconditionFailed)
            {
                counters.Add("live:saga-ignored-precondition");
            }
        }).ConfigureAwait(false);
    }

    private static List<KeyValuePair<string, byte[]>> Entries(IEnumerable<string> keys, int version, int bytes) =>
        keys.Select(key => new KeyValuePair<string, byte[]>(key, OracleModel.Value(key, version, bytes))).ToList();


    /// <summary>One writer: batches of new keys, then overwrites, deletes, range deletes and read-backs of its own keys.</summary>
    private sealed class Writer(OracleWorkload owner, int number, string tree, OracleModel model)
    {
        private readonly ILattice _tree = owner.Grains.GetGrain<ILattice>(tree);
        private readonly OracleModel _model = model;
        private readonly SortedDictionary<int, int> _live = [];
        private readonly Random _random = new(number);
        private bool _anyUnknown;
        private int _next;

        public async Task RunAsync(CancellationToken stop)
        {
            for (var round = 0; !stop.IsCancellationRequested; round++)
            {
                await BatchAsync().ConfigureAwait(false);
                await ReadBackAsync().ConfigureAwait(false);
                await GetOrSetAsync().ConfigureAwait(false);
                await PointAsync("set", static version => version + 1, (key, version) => _tree.SetAsync(key, OracleModel.Value(key, version, owner.ValueBytes))).ConfigureAwait(false);
                await PointAsync("delete", static _ => OracleModel.Absent, (key, _) => _tree.DeleteAsync(key)).ConfigureAwait(false);
                await SweepAsync().ConfigureAwait(false);
                if (round % 4 == 3)
                {
                    var from = Window();
                    await DeleteRangesAsync("range-delete", (from, from + 40)).ConfigureAwait(false);
                }

                if (round % 7 == 6)
                {
                    var from = Window();
                    await DeleteRangesAsync("range-delete-overlapping", (from, from + 40), (from + 20, from + 60)).ConfigureAwait(false);
                }

                if (round % 11 == 10)
                {
                    await CursorDeleteAsync(Window()).ConfigureAwait(false);
                }

                if (round % 5 == 4)
                {
                    await CountAndScanAsync().ConfigureAwait(false);
                }
            }
        }

        /// <summary>
        /// Only batches of new keys and reads of them. The other writers spend minutes waiting for a
        /// cold leaf after a silo is replaced, which is when leaves have to go on dividing.
        /// </summary>
        public async Task RunBatchesAsync(CancellationToken stop)
        {
            while (!stop.IsCancellationRequested)
            {
                await BatchAsync().ConfigureAwait(false);
                await SweepAsync().ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Deletes a range and writes its keys again, over and over. A write that follows a range delete
        /// while its slot is moving to another shard is what a merge of two shards can lose (#6976).
        /// </summary>
        public async Task RunRefillsAsync(CancellationToken stop)
        {
            for (var version = 2; !stop.IsCancellationRequested; version++)
            {
                if (_live.Count < RefilledKeys * 4)
                {
                    await BatchAsync().ConfigureAwait(false);
                }

                var from = _random.Next(Math.Max(1, _next - RefilledKeys));
                await DeleteRangesAsync("refill-delete", (from, from + RefilledKeys)).ConfigureAwait(false);
                var refilled = Enumerable.Range(from, RefilledKeys).Where(i => i < _next && !_model.IsRetired(Key(i))).ToArray();
                if (refilled.Length > 0)
                {
                    var written = version;
                    Touch(refilled);
                    Book(refilled, written, await owner.TryAsync("refill", () => _tree.SetManyAsync(Entries(refilled.Select(Key), written, owner.ValueBytes))).ConfigureAwait(false));
                }

                await GetOrSetAsync().ConfigureAwait(false);
                await SweepAsync().ConfigureAwait(false);
            }
        }

        private string Key(int index) => string.Create(CultureInfo.InvariantCulture, $"w{number:x2}/{index:x8}");

        private int Window() => _random.Next(Math.Max(1, _next - 60));

        private async Task BatchAsync()
        {
            var indexes = Enumerable.Range(_next, BatchKeys).ToArray();
            _next += BatchKeys;
            Book(indexes, 1, await owner.TryAsync("batch", () => _tree.SetManyAsync(Entries(indexes.Select(Key), 1, owner.ValueBytes))).ConfigureAwait(false));
        }

        private async Task PointAsync(string operation, Func<int, int> next, Func<string, int, Task> call)
        {
            if (Pick(_live.Count) is { } index)
            {
                var version = next(_live[index]);
                Touch([index]);
                Book([index], version, await owner.TryAsync(operation, () => call(Key(index), version)).ConfigureAwait(false));
            }
        }

        /// <summary>Reads a key of the last batches. An absent one is counted apart: until #6951 is fixed it can be a passing wrong answer.</summary>
        private async Task ReadBackAsync()
        {
            if (Pick(BatchKeys * 4) is { } index)
            {
                byte[]? value = null;
                if ((await owner.TryAsync("get", async () => value = await _tree.GetAsync(Key(index)).ConfigureAwait(false)).ConfigureAwait(false)).IsAcknowledged)
                {
                    Judge("get", OracleModel.VersionOf(Key(index), value), _live[index]);
                }
            }
        }

        /// <summary>
        /// Reads keys from all over this writer's range, deleted ones and ones with an unknown outcome
        /// included, and names every wrong answer. Nothing else writes these keys, so the model knows
        /// what each may hold. This is what sees a wrong answer in the minutes after a shard map or an
        /// alias changed, when the final checks may still be waiting for a cold leaf.
        /// </summary>
        private async Task SweepAsync()
        {
            var keys = Enumerable.Range(0, SweptKeys).Select(_ => Key(_random.Next(_next))).Distinct(StringComparer.Ordinal).ToList();
            IReadOnlyDictionary<string, byte[]> read = new Dictionary<string, byte[]>();
            if (!(await owner.TryAsync("sweep", async () => read = await _tree.GetManyAsync(keys).ConfigureAwait(false)).ConfigureAwait(false)).IsAcknowledged)
            {
                return;
            }

            owner.Counters.Add("swept", keys.Count);
            Name("sweep", keys.Where(key => !_model.Allowed(key).Contains(OracleModel.VersionOf(key, read.GetValueOrDefault(key))))
                .Select(key => (key, OracleModel.VersionOf(key, read.GetValueOrDefault(key)))));
        }

        /// <summary>Counts wrong answers, and prints each with its key's history, so that it can be explained later.</summary>
        private void Name(string operation, IEnumerable<(string Key, int Found)> wrong)
        {
            foreach (var (key, found) in wrong)
            {
                owner.Counters.Add($"live:{operation}-{(found == OracleModel.Absent ? "absent" : "wrong-value")}");
                Console.WriteLine($"[oracle] live-wrong at={DateTime.UtcNow:HH:mm:ss.fff} by={operation} {key}: found version {found}, may be {string.Join(',', _model.Allowed(key))}; {_model.History(key)}");
            }
        }

        private async Task GetOrSetAsync()
        {
            if (Pick(BatchKeys * 4) is not { } index)
            {
                return;
            }

            var version = _live[index];
            byte[]? existing = null;
            Touch([index]);
            var call = await owner.TryAsync("get-or-set", async () => existing = await _tree.GetOrSetAsync(Key(index), OracleModel.Value(Key(index), version + 1, owner.ValueBytes)).ConfigureAwait(false)).ConfigureAwait(false);
            if (!call.IsAcknowledged)
            {
                Book([index], version + 1, call);
                return;
            }

            Judge("get-or-set", OracleModel.VersionOf(Key(index), existing), version);
            if (existing is null)
            {
                // It wrote over an acknowledged value; from here on, its own value is the right one.
                Book([index], version + 1, call);
            }
            else
            {
                owner.Watch.Acknowledge(tree, Key(index), version);
            }
        }

        private void Judge(string operation, int found, int expected)
        {
            if (found != expected)
            {
                owner.Counters.Add($"live:{operation}-{(found == OracleModel.Absent ? "absent" : "wrong-value")}");
            }
        }

        private async Task DeleteRangesAsync(string operation, params (int From, int To)[] ranges)
        {
            foreach (var (from, to) in ranges)
            {
                Touch(Enumerable.Range(from, to - from));
            }

            var results = await Task.WhenAll(ranges.Select(r => owner.TryAsync(operation, () => _tree.DeleteRangeAsync(Key(r.From), Key(r.To))))).ConfigureAwait(false);
            foreach (var (range, call) in ranges.Zip(results).OrderBy(static p => p.Second.IsAcknowledged))
            {
                BookRange(range.From, range.To, call);
            }
        }

        private async Task CursorDeleteAsync(int from)
        {
            Touch(Enumerable.Range(from, 60));
            var call = await owner.TryAsync("cursor-delete", async () =>
            {
                var cursor = await _tree.OpenDeleteRangeCursorAsync(Key(from), Key(from + 60)).ConfigureAwait(false);
                while (!(await _tree.DeleteRangeStepAsync(cursor, 10).ConfigureAwait(false)).IsComplete)
                {
                }

                await _tree.CloseCursorAsync(cursor).ConfigureAwait(false);
            }).ConfigureAwait(false);
            BookRange(from, from + 60, call);
        }

        /// <summary>Counts and scans this writer's keys. Only while every outcome is known is the answer known too.</summary>
        private async Task CountAndScanAsync()
        {
            var (low, high) = ($"w{number:x2}/", $"w{number:x2}0");
            var count = 0;
            if ((await owner.TryAsync("count", async () => count = await _tree.CountAsync(low, high).ConfigureAwait(false)).ConfigureAwait(false)).IsAcknowledged && !_anyUnknown && count != _live.Count)
            {
                owner.Counters.Add("live:count-wrong");
                Console.WriteLine($"[oracle] live-wrong at={DateTime.UtcNow:HH:mm:ss.fff} by=count writer={number} found={count} expected={_live.Count}");
            }

            var keys = new List<string>();
            if ((await owner.TryAsync("scan", async () =>
            {
                await foreach (var key in _tree.ScanKeysAsync(low, high).ConfigureAwait(false)) keys.Add(key);
            }).ConfigureAwait(false)).IsAcknowledged && !_anyUnknown && !keys.SequenceEqual(_live.Keys.Select(Key), StringComparer.Ordinal))
            {
                owner.Counters.Add("live:scan-wrong");
                var expected = _live.Keys.Select(Key).ToHashSet(StringComparer.Ordinal);
                Name("scan", keys.Where(key => !expected.Contains(key)).Select(static key => (key, -1))
                    .Concat(expected.Except(keys, StringComparer.Ordinal).Select(static key => (key, OracleModel.Absent))));
            }
        }

        /// <summary>One of the newest <paramref name="among"/> live keys.</summary>
        private int? Pick(int among) => _live.Count == 0 ? null : _live.Keys.ElementAt(_live.Count - 1 - _random.Next(Math.Min(among, _live.Count)));

        private void BookRange(int from, int to, OracleCall call) => Book(Enumerable.Range(from, to - from).Where(i => i < _next), OracleModel.Absent, call);

        private void Touch(IEnumerable<int> indexes)
        {
            foreach (var index in indexes)
            {
                owner.Watch.Touch(tree, Key(index));
            }
        }

        private void Book(IEnumerable<int> indexes, int version, OracleCall call)
        {
            _anyUnknown |= !call.IsAcknowledged;
            foreach (var index in indexes)
            {
                _model.Record(Key(index), version, call);
                if (call.IsAcknowledged && !_model.IsRetired(Key(index)))
                {
                    owner.Watch.Acknowledge(tree, Key(index), version);
                }

                if (call.IsAcknowledged && version != OracleModel.Absent && !_model.IsRetired(Key(index)))
                {
                    _live[index] = version;
                }
                else
                {
                    _live.Remove(index);
                }
            }
        }
    }

    private IGrainFactory Grains => grains;

    private int ValueBytes => valueBytes;

    private OracleTrees Trees => trees;

    private OracleCounters Counters => counters;

    private OracleRestartWatch Watch => watch;
}
