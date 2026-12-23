using System.Text;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// One leaf, its log, its row and its snapshot store, under writes, range deletes and atomic
/// batches in a random order, while openings are cut short, stores fail, the log is trimmed as far
/// as the leaf's pins allow, and the registry forgets settled batches. Whatever the order, the leaf
/// serves every acknowledged change and nothing else.
/// </summary>
public partial class BPlusLeafGrainTests
{
    private sealed class RandomisedReopen
    {
        private const int Attempts = 12;

        /// <summary>
        /// Range deletes reach the keys from here on, and unless this is 0 batches only those below:
        /// the older seeds were found that way.
        /// </summary>
        private readonly int _firstRangeDeletedKey;
        private readonly Random _random;
        private readonly DeferredWorkLeaf _leaf;
        private readonly Dictionary<string, HashSet<string?>> _allowed = [];
        private readonly Dictionary<Guid, (string[] Keys, string Value)> _open = [];
        private readonly Dictionary<Guid, (bool Committed, string[] Keys, string Value)> _undelivered = [];
        private readonly Dictionary<Guid, TxStatus> _decided = [];
        private readonly long[] _pins = [-1, -1];
        private readonly StringBuilder _story = new();
        private int _version;
        private int _faultAfter = -1;
        private string? _fault;

        private readonly DividingPair? _pair;
        private readonly char _prefix;

        /// <param name="seed">The run.</param>
        /// <param name="born">A division bears the leaf, and most of its snapshots are refused: its log is trimmed to its birth pins (#7003).</param>
        /// <param name="mixed">Batches and range deletes touch the same keys (#7006).</param>
        internal RandomisedReopen(int seed, bool born = false, bool mixed = false)
        {
            _firstRangeDeletedKey = mixed ? 0 : 4;
            _random = new Random(seed);
            _story.AppendLine($"seed {seed}");
            _leaf = new DeferredWorkLeaf
            {
                WritesLog = true,
                Cap = _random.Next(1, 5),
                PersistInterval = _random.Next(2) == 0 ? TimeSpan.Zero : TimeSpan.FromHours(1),
                Unborn = born,
                DetectsTrim = born,
            };
            _prefix = born ? 'n' : 'k';
            if (mixed)
                _leaf.EditRow(row => row.ShardIndex = 0);
            _pair = born ? new DividingPair(_leaf) : null;
            foreach (var wal in _leaf.Wal)
            {
                wal.MaxRecordsPerSlice = _random.Next(1, 6);
                wal.OnRead = () => Fails("read") ? throw new OperationCanceledException("the read is cut short") : Task.CompletedTask;
            }

            _leaf.Registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(call => Fails("registry")
                ? throw new OperationCanceledException("the registry call is cut short")
                : Task.FromResult(_decided.GetValueOrDefault(call.ArgAt<Guid>(0), TxStatus.InFlight)));
            _leaf.Registry.GetStatusAsync(Arg.Any<Guid>())
                .Returns(call => Task.FromResult(_decided.GetValueOrDefault(call.ArgAt<Guid>(0), TxStatus.InFlight)));
            _leaf.Reporter.FlushDurableMaterialiserFrontierAsync(Arg.Any<string>(), Arg.Any<IReadOnlyList<MaterialiserPinReport>>(), Arg.Any<CancellationToken>())
                .Returns(call =>
                {
                    var reports = call.ArgAt<IReadOnlyList<MaterialiserPinReport>>(1);
                    for (var p = 0; p < reports.Count; p++)
                        _pins[p] = Math.Max(_pins[p], reports[p].CheckpointOffset);
                    return Task.FromResult(true);
                });
            _leaf.OnSave = blob =>
            {
                if (_pair is not null && _random.Next(3) != 0)
                    return LeafSnapshotSaveOutcome.Declined;
                if (!Fails("save"))
                    return LeafSnapshotSaveOutcome.Kept;
                switch (_random.Next(3))
                {
                    case 0:
                        return LeafSnapshotSaveOutcome.Declined;
                    case 1:
                        _leaf.Stored = blob;
                        break;
                }

                throw new IOException("the save's reply was lost");
            };
        }

        internal async Task RunAsync(int steps)
        {
            if (_pair is null)
                await _leaf.ActivateAsync();
            else
                await BearAsync(_pair);
            for (var step = 0; step < steps; step++)
            {
                try
                {
                    await StepAsync();
                }
                catch (Exception ex) when (ex is not (AssertionException or ReplayFailedException))
                {
                    _story.AppendLine($"  failed: {ex.GetType().Name}");
                }

                if (_random.Next(6) == 0)
                    await CheckAsync();
            }

            Heal();
            await CheckAsync();
            foreach (var cleanly in new[] { true, false, true })
            {
                _story.AppendLine(cleanly ? "restart" : "crash");
                await EndAsync(cleanly);
                await _leaf.ActivateAsync();
                await CheckAsync();
            }
        }

        private async Task BearAsync(DividingPair pair)
        {
            await pair.WriteAsync();
            await pair.DivideAsync();
            pair.BirthPins.CopyTo(_pins, 0);
            foreach (var (key, value) in pair.MovedRows())
                _allowed[key] = [value];
            _story.AppendLine($"born with {string.Join(',', _allowed.Keys)}, pins {string.Join(',', _pins)}");
        }

        private async Task StepAsync()
        {
            switch (_random.Next(16))
            {
                case 0 or 1 or 2:
                    await SetAsync();
                    break;
                case 3:
                    await DeleteRangeAsync();
                    break;
                case 4 or 5 or 6:
                    await PrepareBatchAsync();
                    break;
                case 7 or 8 or 9:
                    await DecideAsync();
                    break;
                case 10:
                    _story.AppendLine("drive");
                    await _leaf.Grain.DriveStarvedCheckpointAsync();
                    break;
                case 11:
                    _story.AppendLine("tick");
                    await _leaf.Grain.OnCoverageLagTimerTickAsync(CancellationToken.None);
                    break;
                case 12:
                    TrimAndForget();
                    break;
                default:
                    await ReopenAsync();
                    break;
            }
        }

        private string[] FreeKeys() =>
            [.. Enumerable.Range(0, 8).Select(i => $"{_prefix}{i}").Where(key => !_open.Values.Any(b => b.Keys.Contains(key)) && !_undelivered.Values.Any(b => b.Keys.Contains(key)))];

        private HashSet<string?> Allowed(string key) => _allowed.TryGetValue(key, out var values) ? values : _allowed[key] = [null];

        private async Task ChangeAsync(string story, string[] keys, string? value, Func<Task> change)
        {
            _story.AppendLine(story);
            foreach (var key in keys)
                Allowed(key).Add(value);
            await change();
            foreach (var key in keys)
                _allowed[key] = [value];
        }

        private async Task SetAsync()
        {
            if (FreeKeys() is not { Length: > 0 } free)
                return;
            var (key, value) = (free[_random.Next(free.Length)], $"v{++_version}");
            await ChangeAsync($"set {key}={value}", [key], value, () => _leaf.Grain.SetAsync(key, DeferredWorkValue(value)));
        }

        private async Task DeleteRangeAsync()
        {
            var from = _random.Next(_firstRangeDeletedKey, 8);
            var to = _random.Next(from, 8);
            string[] keys = [.. Enumerable.Range(from, to - from + 1).Select(i => $"{_prefix}{i}")];
            if (keys.Except(FreeKeys()).Any())
                return;
            await ChangeAsync($"delete {keys[0]}..{keys[^1]}", keys, null, () => _leaf.Grain.DeleteRangeAsync(keys[0], keys[^1] + "\0"));
        }

        private async Task PrepareBatchAsync()
        {
            string[] keys = [.. FreeKeys().Where(key => _firstRangeDeletedKey == 0 || key[1] - '0' < _firstRangeDeletedKey).OrderBy(_ => _random.Next()).Take(_random.Next(1, 4))];
            if (keys.Length == 0)
                return;
            var (batch, value) = (Guid.NewGuid(), $"v{++_version}");
            _open[batch] = (keys, value);
            _story.AppendLine($"prepare {batch.ToString()[..4]} {string.Join(',', keys)}={value}");
            try
            {
                // As the router does, so that the leaf knows the stamp for its own.
                using var route = LatticeOriginalPrepareStampContext.WithoutPreparedRoute();
                if (_firstRangeDeletedKey == 0)
                    LatticeOriginalPrepareStampContext.StampPreparedRoute($"{MaterialiserTreeId}/0");
                await PrepareAsync(_leaf.Grain, batch, DeferredWorkValue(value), keys);
            }
            catch
            {
                Decide(batch, committed: false);
                throw;
            }
        }

        private async Task DecideAsync()
        {
            if (_open.Count > 0 && _random.Next(3) != 0)
                Decide(_open.Keys.ElementAt(_random.Next(_open.Count)), committed: _random.Next(4) != 0);
            foreach (var batch in _undelivered.Keys.ToArray())
                await DeliverAsync(batch);
        }

        /// <summary>The batch is decided and its record is logged; the leaf has not heard of it.</summary>
        private void Decide(Guid batch, bool committed)
        {
            _open.Remove(batch, out var pending);
            _story.AppendLine($"{(committed ? "commit" : "abort")} {batch.ToString()[..4]}");
            _decided[batch] = committed ? TxStatus.Committed : TxStatus.Aborted;
            _leaf.Wal[0].GrowTo(Math.Max(1, _leaf.Wal[0].NewestOffset + 1), _ => BuildTerminal(batch, committed));
            _undelivered[batch] = (committed, pending.Keys, pending.Value);
            if (committed)
            {
                foreach (var key in pending.Keys)
                    Allowed(key).Add(pending.Value);
            }
        }

        private async Task DeliverAsync(Guid batch)
        {
            var (committed, keys, value) = _undelivered[batch];
            _story.AppendLine($"deliver {batch.ToString()[..4]}");
            await _leaf.Grain.ApplyTxTerminalAsync(
                batch, committed, committed ? keys.ToDictionary(key => key, _ => DeferredWorkValue(value)) : null);
            _undelivered.Remove(batch);
            if (committed)
            {
                foreach (var key in keys)
                    _allowed[key] = [value];
            }
        }

        private void TrimAndForget()
        {
            for (var p = 0; p < _pins.Length; p++)
            {
                if (_pins[p] > (_leaf.Wal[p].TrimWatermark ?? -1))
                    _leaf.Wal[p].TrimThrough(Math.Min(_pins[p], _leaf.Wal[p].NewestOffset));
            }

            foreach (var batch in _decided.Keys.Where(b => !_undelivered.ContainsKey(b)).ToArray())
                _decided.Remove(batch);
            _story.AppendLine($"trim {_leaf.Wal[0].TrimWatermark},{_leaf.Wal[1].TrimWatermark}; forget");
        }

        private async Task ReopenAsync()
        {
            var cleanly = _random.Next(2) == 0;
            Heal();
            ArmFault();
            _story.AppendLine($"{(cleanly ? "restart" : "crash")}, then {_fault ?? "nothing"} fails after {_faultAfter}");
            await EndAsync(cleanly);
            try
            {
                await _leaf.ActivateAsync();
            }
            catch (Exception ex) when (ex is not AssertionException)
            {
                _story.AppendLine($"  the opening failed: {ex.GetType().Name}");
            }
        }

        private async Task EndAsync(bool cleanly)
        {
            if (cleanly)
            {
                try
                {
                    await ((IGrainBase)_leaf.Grain).OnDeactivateAsync(
                        new DeactivationReason(DeactivationReasonCode.ShuttingDown, "restart"), CancellationToken.None);
                }
                catch (Exception ex)
                {
                    _story.AppendLine($"  the close failed: {ex.GetType().Name}");
                }
            }
            else
            {
                _leaf.Crash();
            }
        }

        private void ArmFault()
        {
            _fault = _random.Next(6) switch { 0 => "read", 1 or 2 => "registry", 3 => "save", 4 => "row", _ => null };
            _faultAfter = _random.Next(4);
            _leaf.FailRowWrites = _fault == "row";
        }

        private void Heal()
        {
            (_fault, _faultAfter) = (null, -1);
            _leaf.FailRowWrites = false;
        }

        /// <summary>The armed fault strikes once its countdown is over, and may go on for a while.</summary>
        private bool Fails(string what)
        {
            if (_fault != what || _faultAfter-- > 0)
                return false;
            if (_random.Next(2) == 0)
            {
                // The next one may be another store, in the same attempt.
                _fault = _random.Next(3) switch { 0 => "save", 1 => "registry", _ => null };
                _faultAfter = _random.Next(3);
            }

            return true;
        }

        private async Task CheckAsync()
        {
            foreach (var key in Enumerable.Range(0, 8).Select(i => $"{_prefix}{i}").Union(_allowed.Keys).ToArray())
            {
                var found = await ReadAsync(key);
                if (!Allowed(key).Contains(found))
                    Assert.Fail($"{key} is {found ?? "absent"}, may be {string.Join(" or ", Allowed(key).Select(v => v ?? "absent"))}\n{_story}");
            }
        }

        private async Task<string?> ReadAsync(string key)
        {
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    return await _leaf.Grain.GetAsync(key) is { } value ? Encoding.UTF8.GetString(value) : null;
                }
                catch (Exception ex) when (ex is not LeafProjectionStaleException && attempt < Attempts)
                {
                    if (attempt == Attempts / 2)
                        Heal();
                }
                catch (Exception ex)
                {
                    throw new ReplayFailedException($"{key} cannot be read: {ex.GetType().Name} {ex.Message}\n{_story}");
                }
            }
        }
    }

    private sealed class ReplayFailedException(string message) : Exception(message);

    /// <summary>
    /// Runs that lost or brought back a value while a retried replay kept what it knew about the
    /// rows it had replaced; then a block of others. Set LATTICE_REOPEN_SEEDS for longer blocks.
    /// </summary>
    [TestCase(1940, 1)]
    [TestCase(2013, 1)]
    [TestCase(444, 1)]
    [TestCase(1045, 1)]
    [TestCase(2490, 1)]
    [TestCase(3004, 1)]
    [TestCase(4060, 1)]
    [TestCase(4997, 1)]
    [TestCase(0, 0)]
    [TestCase(1, 0)]
    [TestCase(2, 0)]
    [TestCase(3, 0)]
    public Task Leaf_serves_every_acknowledged_change_whatever_cuts_its_openings_short(int first, int runs) => RunRandomisedAsync(first, runs, born: false);

    [TestCase(0, 0)]
    [TestCase(1, 0)]
    public Task Leaf_born_by_a_division_serves_every_acknowledged_change_whatever_cuts_its_openings_short(int first, int runs) => RunRandomisedAsync(first, runs, born: true);

    [TestCase(0, 0)]
    [TestCase(1, 0)]
    public Task Leaf_serves_every_acknowledged_change_when_range_deletes_reach_the_keys_of_batches(int first, int runs) => RunRandomisedAsync(first, runs, born: false, mixed: true);

    [TestCase(0, 0)]
    public Task Leaf_born_by_a_division_serves_every_acknowledged_change_when_range_deletes_reach_the_keys_of_batches(int first, int runs) => RunRandomisedAsync(first, runs, born: true, mixed: true);

    private static async Task RunRandomisedAsync(int first, int runs, bool born, bool mixed = false)
    {
        if (runs == 0)
        {
            runs = int.TryParse(Environment.GetEnvironmentVariable("LATTICE_REOPEN_SEEDS"), out var asked) ? asked : 25;
            first = 10_000 + (first * runs);
        }

        List<string> failures = [];
        for (var seed = first; seed < first + runs; seed++)
        {
            try
            {
                await new RandomisedReopen(seed, born, mixed).RunAsync(steps: 40);
            }
            catch (Exception ex)
            {
                failures.Add(ex.Message);
            }
        }

        Assert.That(failures, Is.Empty, () => $"{failures.Count} of {runs}: {failures.MinBy(story => story.Length)}");
    }
}
