using System.Collections.Concurrent;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Atomic batches and direct increments overlap on four counters of a declared tree while that grows, is resized and shrinks,
/// leaves divide and close, and storage writes fail (issue #7209). Each batch increases two counters. Every confirmed increase
/// counts once. One whose outcome the caller does not know counts once or not at all, and a batch never in part. A copy and a
/// consistent snapshot at the end read as the tree does.
/// </summary>
[TestFixture]
[NonParallelizable]
[Category("Chaos")]
public class ChaosOverlappingCounterWritesIntegrationTests
{
    private readonly OverlappingWritesCluster _cluster = new();

    /// <summary>What a direct writer's replica has added to a key. Its last increase may have failed, and then the replica is not used again.</summary>
    private readonly ConcurrentDictionary<(string Key, string Replica), (long Confirmed, long Unknown)> _direct = new();
    private readonly ConcurrentDictionary<string, (string[] Keys, long Amount, bool IsConfirmed)> _batches = new();
    private int _number;

    [OneTimeSetUp]
    public Task OneTimeSetUp() => _cluster.InitializeAsync();

    [OneTimeTearDown]
    public Task OneTimeTearDown() => _cluster.DisposeAsync();

    [Test]
    public async Task Each_increase_counts_once_when_batches_and_direct_increments_overlap()
    {
        var seed = OverlappingWritesCluster.NewSeed();
        var (id, tree) = await _cluster.CreateTreeAsync(LatticeMergeMode.GCounter);
        var writers = Enumerable.Range(0, 4).SelectMany(_ => new[] { BatchWriter(id, tree), DirectWriter(tree) }).ToArray();

        await _cluster.RunAsync(id, seed, writers, async round => await CheckAsync(tree, $"seed {seed}, after round {round}"));

        var last = await CheckAsync(tree, $"seed {seed}, at the end");
        await OverlappingWritesCluster.TryUntilDoneAsync(() => _cluster.CloseAllAsync(id));
        Assert.That(await ReadAsync(tree), Is.EqualTo(last), $"seed {seed}, opened again");
        Assert.That(await ReadAsync(await _cluster.CopyAsync(id)), Is.EqualTo(last), $"seed {seed}, a copy");
        var snapshot = await OverlappingWritesCluster.TryUntilDoneAsync(() => OverlappingWritesCluster.ReadSnapshotAsync(tree));
        Assert.That(
            OverlappingWritesCluster.HotKeys.ToDictionary(key => key, key => JsonLatticeSerializer<GCounter>.Default.Deserialize(snapshot[key]).Increments),
            Is.EqualTo(last), $"seed {seed}, a consistent snapshot");
        Assert.That(_batches.Values.Count(static batch => batch.IsConfirmed), Is.GreaterThan(10), _cluster.Report);
        Assert.That(_direct.Values.Count(static one => one.Confirmed > 0), Is.GreaterThan(0), _cluster.Report);
    }

    private Func<Random, Task> BatchWriter(string id, ILattice tree) => async random =>
    {
        var (batch, amount) = ($"batch-{Interlocked.Increment(ref _number)}", random.Next(1, 10));
        var keys = random.GetItems(OverlappingWritesCluster.HotKeys, 4).Distinct().Take(2).ToArray();
        try
        {
            // Each batch has a replica of its own, as it does not see what another open batch has staged.
            var write = _cluster.Grains.BeginAtomicWrite($"{id}-{batch}").ForTree(id);
            foreach (var key in keys)
                write.Set(await tree.GCounter(key).StageIncrementAsync(batch, amount));
            _batches[batch] = (keys, amount, false);
            await write.CommitAsync();
            _batches[batch] = (keys, amount, true);
        }
        catch (Exception) { }
    };

    private Func<Random, Task> DirectWriter(ILattice tree)
    {
        var replica = NewReplica();
        return async random =>
        {
            var (key, amount) = (random.GetItems(OverlappingWritesCluster.HotKeys, 1)[0], random.Next(1, 10));
            var confirmed = _direct.GetValueOrDefault((key, replica)).Confirmed;
            _direct[(key, replica)] = (confirmed, amount);
            try
            {
                await tree.GCounter(key).IncrementAsync(replica, amount);
                _direct[(key, replica)] = (confirmed + amount, 0);
            }
            catch (Exception) { replica = NewReplica(); }
        };
    }

    private string NewReplica() => $"direct-{Interlocked.Increment(ref _number)}";

    /// <summary>A batch whose outcome is unknown may still be carried out, so a part of it is an error only if it stays one.</summary>
    private async Task<Dictionary<string, Dictionary<string, long>>> CheckAsync(ILattice tree, string when)
    {
        Dictionary<string, Dictionary<string, long>> read = [];
        List<string> wrong = [], inPart = [];
        await TestPoll.TryUntilAsync(
            async () =>
            {
                read = await ReadAsync(tree);
                (wrong, inPart) = Compare(read);
                return wrong.Count > 0 || inPart.Count == 0;
            },
            OverlappingWritesCluster.BatchEndsWithin, OverlappingWritesCluster.BatchCadence);
        Assert.That(wrong.Concat(inPart), Is.Empty, when);
        return read;
    }

    /// <summary>Compares every replica with what was written: what is wrong, and which batches are there in part.</summary>
    private (List<string> Wrong, List<string> InPart) Compare(Dictionary<string, Dictionary<string, long>> read)
    {
        var wrong = new List<string>();
        foreach (var ((key, replica), (confirmed, unknown)) in _direct)
        {
            var value = read[key].GetValueOrDefault(replica);
            if (value != confirmed && value != confirmed + unknown)
                wrong.Add($"{key}: {replica} has {value}, right is {confirmed}{(unknown > 0 ? $" or {confirmed + unknown}" : "")}");
            else if (value != confirmed)
                _direct[(key, replica)] = (value, 0);
        }

        foreach (var (key, replica) in read.SelectMany(static one => one.Value.Keys.Select(replica => (one.Key, replica))))
            if (!_direct.ContainsKey((key, replica)) && !(_batches.TryGetValue(replica, out var batch) && batch.Keys.Contains(key)))
                wrong.Add($"{key}: {replica} has never written it");
        var inPart = new List<string>();
        foreach (var (name, batch) in _batches)
        {
            var values = batch.Keys.Select(key => read[key].GetValueOrDefault(name)).ToArray();
            if (values.Any(value => value != batch.Amount && value != 0) || (batch.IsConfirmed && values.Contains(0)))
                wrong.Add($"{name}{(batch.IsConfirmed ? "" : " (outcome unknown)")} added {batch.Amount} to {string.Join(" and ", batch.Keys)}, they have {string.Join(" and ", values)}");
            else if (!batch.IsConfirmed && values.Contains(0) && values.Any(static value => value != 0))
                inPart.Add($"{name} (outcome unknown) is there in part: {string.Join(" and ", batch.Keys)} have {string.Join(" and ", values)}");
            else if (!values.Contains(0))
                _batches[name] = batch with { IsConfirmed = true };
        }

        return (wrong, inPart);
    }

    private static async Task<Dictionary<string, Dictionary<string, long>>> ReadAsync(ILattice tree)
    {
        var read = new Dictionary<string, Dictionary<string, long>>();
        foreach (var key in OverlappingWritesCluster.HotKeys)
            read[key] = (await OverlappingWritesCluster.TryUntilDoneAsync(() => tree.GCounter(key).GetAsync())).Increments;
        return read;
    }
}