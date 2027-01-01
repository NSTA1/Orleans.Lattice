using System.Diagnostics;
using System.Text;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Testing;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Atomic batches, direct writes and deletes overlap on four keys of a declared tree of plain values while that grows, is
/// resized and shrinks, leaves divide and close, and storage writes fail (issue #7209). Each batch writes or deletes two keys.
/// A key shows a write or delete that can have been the last one, so a deleted key does not come back and no batch is there in
/// part. A copy and a consistent snapshot at the end read as the tree does.
/// </summary>
[TestFixture]
[NonParallelizable]
[Category("Chaos")]
public class ChaosOverlappingValueWritesIntegrationTests
{
    private readonly OverlappingWritesCluster _cluster = new();
    private readonly List<Write> _writes = [];
    private int _number;

    [OneTimeSetUp]
    public Task OneTimeSetUp() => _cluster.InitializeAsync();

    [OneTimeTearDown]
    public Task OneTimeTearDown() => _cluster.DisposeAsync();

    [Test]
    public async Task Each_key_shows_a_last_write_when_batches_direct_writes_and_deletes_overlap()
    {
        var seed = OverlappingWritesCluster.NewSeed();
        var (id, tree) = await _cluster.CreateTreeAsync(LatticeMergeMode.LwwRegister);
        Func<Random, Task> batches = random => WriteAsync(random, 2, async parts =>
        {
            var batch = _cluster.Grains.BeginAtomicWrite($"{id}-{parts[0].Number}").ForTree(id);
            foreach (var part in parts)
                _ = part.Value is null ? batch.Delete(part.Key) : batch.Set(part.Key, Encoding.UTF8.GetBytes(part.Value));
            await batch.CommitAsync();
        });
        Func<Random, Task> direct = random => WriteAsync(random, 1, parts =>
            parts[0].Value is { } value ? tree.SetAsync(parts[0].Key, Encoding.UTF8.GetBytes(value)) : tree.DeleteAsync(parts[0].Key));

        await _cluster.RunAsync(id, seed, [batches, direct, batches, direct, batches, direct], round => CheckAsync(tree, $"seed {seed}, after round {round}"));

        await CheckAsync(tree, $"seed {seed}, at the end");
        var last = await ReadAsync(tree);
        await OverlappingWritesCluster.TryUntilDoneAsync(() => _cluster.CloseAllAsync(id));
        Assert.That(await ReadAsync(tree), Is.EqualTo(last), $"seed {seed}, opened again");
        Assert.That(await ReadAsync(await _cluster.CopyAsync(id)), Is.EqualTo(last), $"seed {seed}, a copy");
        var snapshot = await OverlappingWritesCluster.TryUntilDoneAsync(() => OverlappingWritesCluster.ReadSnapshotAsync(tree));
        Assert.That(
            OverlappingWritesCluster.HotKeys.ToDictionary(key => key, key => snapshot.TryGetValue(key, out var value) ? Encoding.UTF8.GetString(value) : null),
            Is.EqualTo(last), $"seed {seed}, a consistent snapshot");
        Assert.That(_writes.Count(static write => write.IsConfirmed && write.Parts == 2), Is.GreaterThan(10), _cluster.Report);
        Assert.That(_writes.Count(static write => write.IsConfirmed && write.Parts == 1), Is.GreaterThan(10), _cluster.Report);
    }

    private async Task WriteAsync(Random random, int keys, Func<Write[], Task> send)
    {
        var number = Interlocked.Increment(ref _number);
        var writes = random.GetItems(OverlappingWritesCluster.HotKeys, 8).Distinct().Take(keys)
            .Select(key => new Write(number, key, random.Next(3) == 0 ? null : $"{number}", keys) { Began = Stopwatch.GetTimestamp() }).ToArray();
        lock (_writes)
            _writes.AddRange(writes);
        try
        {
            await send(writes);
            var ended = Stopwatch.GetTimestamp();
            foreach (var write in writes)
                (write.Ended, write.IsConfirmed) = (ended, true);
        }
        catch (Exception) { }
    }

    /// <summary>
    /// A write can be the last one of its key unless a confirmed one began after it had ended. One whose outcome is unknown may
    /// be carried out later. Once its value has been read it is known to be there, and so is the other key's part of its batch.
    /// </summary>
    private async Task CheckAsync(ILattice tree, string when)
    {
        List<string> wrong = [];
        await TestPoll.TryUntilAsync(
            async () =>
            {
                (wrong, var mayFollow) = Compare(await ReadAsync(tree));
                return wrong.Count == 0 || !mayFollow;
            },
            OverlappingWritesCluster.BatchEndsWithin, OverlappingWritesCluster.BatchCadence);
        Assert.That(wrong, Is.Empty, when);
    }

    /// <summary>What is wrong, and whether the other part of a batch that is being carried out just now may follow.</summary>
    private (List<string> Wrong, bool MayFollow) Compare(Dictionary<string, string?> read)
    {
        var seen = read.Values.Where(static value => value is not null).ToHashSet();
        var wrong = new List<string>();
        var carriedOut = _writes.Where(write => write.IsConfirmed || seen.Contains($"{write.Number}")).ToLookup(static write => write.Key);
        foreach (var (key, value) in read)
        {
            var began = carriedOut[key].Select(static write => write.Began).Append(0).Max();
            if (!(value is null && began == 0) && !_writes.Any(write => write.Key == key && write.Value == value && write.Ended >= began))
                wrong.Add($"{key} shows {(value is null ? "nothing" : $"'{value}'")}. Its last writes: {string.Join("; ", _writes.Where(write => write.Key == key).OrderBy(static write => write.Began).TakeLast(12))}");
        }

        if (wrong.Count > 0)
            return (wrong, _writes.Any(write => !write.IsConfirmed && write.Parts == 2 && seen.Contains($"{write.Number}")));
        foreach (var write in _writes.Where(write => seen.Contains($"{write.Number}")))
            (write.IsConfirmed, write.Ended) = (true, Math.Min(write.Ended, Stopwatch.GetTimestamp()));
        return (wrong, false);
    }

    private static async Task<Dictionary<string, string?>> ReadAsync(ILattice tree)
    {
        var read = new Dictionary<string, string?>();
        foreach (var key in OverlappingWritesCluster.HotKeys)
            read[key] = await OverlappingWritesCluster.TryUntilDoneAsync(() => tree.GetAsync(key)) is { } value ? Encoding.UTF8.GetString(value) : null;
        return read;
    }

    /// <summary>One key of a batch, or a direct write. A delete has no value.</summary>
    private sealed record Write(int Number, string Key, string? Value, int Parts)
    {
        public long Began { get; init; }
        public long Ended { get; set; } = long.MaxValue;
        public bool IsConfirmed { get; set; }

        public override string ToString() =>
            $"{Number}{(Parts == 2 ? " in a batch" : "")} {(Value is null ? "deletes" : "writes")} from {Ms(Began)}{(Ended == long.MaxValue ? ", outcome unknown" : $" to {Ms(Ended)}")}";

        private static string Ms(long stamp) => $"{stamp * 1000 / Stopwatch.Frequency % 1_000_000} ms";
    }
}