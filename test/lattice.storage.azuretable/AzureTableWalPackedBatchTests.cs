using System.Globalization;
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Storage.AzureTable.Tests.Fakes;
using Orleans.Serialization;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// The packed form of a log batch (epic #7131): its manifest row carries its entries, so it is
/// stored and committed in one transaction. The other form keeps its entry rows in a partition
/// of their own.
/// </summary>
[TestFixture]
public sealed partial class AzureTableWalPackedBatchTests
{
    private const string Tree = "packed";
    private const int Shard = 3;
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);
    private static readonly string Manifest = AzureTableWalStorageProvider.BuildManifestPartitionKey(Tree, Shard);

    private ServiceProvider _services = null!;
    private InMemoryWalTable _table = null!;
    private List<AzureTableWalStorageProvider> _providers = null!;

    [SetUp]
    public void SetUp()
    {
        _services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        _table = new InMemoryWalTable();
        _providers = [];
    }

    [TearDown]
    public async Task TearDown()
    {
        foreach (var provider in _providers)
        {
            await provider.DisposeAsync();
        }

        await _services.DisposeAsync();
    }

    [Test]
    public async Task A_small_batch_is_stored_and_committed_in_one_transaction()
    {
        var provider = Create(packs: true);
        await AppendAsync(provider, 0, 3);

        Assert.That(_table.CommittedTransactions, Is.EqualTo(1));
        Assert.That(_table.Snapshot().Select(r => (r.PartitionKey, r.RowKey, r.Offset)), Is.EqualTo(new[]
        {
            (Manifest, "M0000000000000000000i", 2L),
            (Manifest, "TAIL", 2L),
        }));
        Assert.That(await ReadAsync(provider), Is.EqualTo(Records(0, 3)));
    }

    [Test]
    public async Task Without_a_cluster_that_reads_it_nothing_is_packed()
    {
        await AppendAsync(Create(packs: null), 0, 1);
        Assert.That(ManifestKeys(), Is.EqualTo(new[] { "M0000000000000000000" }));
    }

    [Test]
    public async Task While_commits_are_pipelined_nothing_is_packed()
    {
        var provider = Create(packs: true, pipelined: true);
        await AppendAsync(provider, 0, 1);
        await provider.FlushPhaseTwoAsync(CancellationToken.None);
        Assert.That(ManifestKeys(), Is.EqualTo(new[] { "M0000000000000000000" }));
    }

    [Test]
    public async Task A_batch_that_does_not_fit_one_column_keeps_its_rows()
    {
        var provider = Create(packs: true);
        const int Half = AzureTableWalStorageProvider.MaxPackedBatchBytes / 2;
        await provider.AppendBatchAsync(Tree, Shard, [Entry(0, Half), Entry(1, Half)], CancellationToken.None);
        await provider.AppendBatchAsync(Tree, Shard, [Entry(2, Half)], CancellationToken.None);

        Assert.That(ManifestKeys(), Is.EqualTo(new[] { "M0000000000000000000", "M0000000000000000002i" }));
        Assert.That(await ReadAsync(provider), Is.EqualTo(Records(0, 3)));
    }

    [Test]
    public void An_older_build_cannot_read_past_a_packed_row()
    {
        var key = AzureTableWalStorageProvider.BuildPackedManifestRowKey(42);

        // How v10.6.0 reads the start of every manifest row it meets.
        Assert.That(
            () => long.Parse(key.AsSpan(AzureTableWalStorageProvider.ManifestRowKeyPrefix.Length), NumberStyles.None, CultureInfo.InvariantCulture),
            Throws.InstanceOf<FormatException>());
        Assert.That(string.CompareOrdinal(key, AzureTableWalStorageProvider.BuildManifestRowKey(42)), Is.Positive);
        Assert.That(string.CompareOrdinal(key, AzureTableWalStorageProvider.BuildManifestRowKey(43)), Is.Negative);
        Assert.That(AzureTableWalStorageProvider.ParseManifestRowKey(key, out var packed), Is.EqualTo(42));
        Assert.That(packed, Is.True);
    }

    [Test]
    public async Task A_log_of_both_forms_reads_the_same_from_every_place(
        [Values(LatticeCompression.None, LatticeCompression.Zstd)] LatticeCompression compression)
    {
        var random = new Random(7131);
        var provider = Create(packs: true, compression: compression);
        var end = 0;
        while (end < 60)
        {
            provider.PackedBatchesForTesting = random.Next(2) == 0;
            var count = random.Next(1, 7);
            await AppendAsync(provider, end, count);
            end += count;
        }

        var forms = ManifestKeys().Select(k => k.EndsWith('i')).ToArray();
        Assert.That(forms, Does.Contain(true).And.Contain(false), "precondition: both forms are there");
        var reader = Create(packs: false, compression: compression);
        for (var from = -1; from < end - 1; from += 3)
        {
            foreach (var max in new[] { 1, 4, 100 })
            {
                var expected = Records(from + 1, Math.Min(max, end - from - 1));
                Assert.That(await ReadAsync(reader, from, max), Is.EqualTo(expected), $"from {from}, at most {max}");
                Assert.That(
                    (await reader.ReadEncodedAsync(Tree, Shard, from, max, Encoder(), CancellationToken.None)).Offsets.ToArray(),
                    Is.EqualTo(Enumerable.Range(from + 1, expected.Count).Select(o => (long)o)));
                var bounded = new List<string>();
                await foreach (var entry in reader.ReadFilteredAsync(Tree, Shard, from, from + 5, max, default, CancellationToken.None))
                {
                    bounded.Add($"{entry.Offset}:{entry.Mutation.Key}");
                }

                Assert.That(bounded, Is.EqualTo(expected.Take(5)), $"bounded, from {from}, at most {max}");
            }
        }

        Assert.That(await reader.GetHighestOffsetAsync(Tree, Shard, CancellationToken.None), Is.EqualTo(end - 1));
        Assert.That(await reader.GetLowestOffsetAsync(Tree, Shard, CancellationToken.None), Is.Zero);
    }

    /// <summary>The gate may be open on one silo and closed on another, and a shard moves between them.</summary>
    [Test]
    public async Task Silos_that_disagree_about_the_gate_keep_one_log()
    {
        var offset = 0;
        for (var silo = 0; silo < 6; silo++)
        {
            var provider = Create(packs: silo % 2 == 0);
            await provider.ReconcileAsync(Tree, Shard, CancellationToken.None);
            Assert.That(await provider.GetHighestOffsetAsync(Tree, Shard, CancellationToken.None), Is.EqualTo(offset - 1), $"silo {silo} takes over");
            var first = offset;
            await Task.WhenAll(Enumerable.Range(first, 5).Select(o => AppendAsync(provider, o, 1)));
            offset += 5;
        }

        Assert.That(await ReadAsync(Create(packs: false)), Is.EqualTo(Records(0, 30)));
    }

    [Test]
    public async Task Commits_of_both_forms_share_a_transaction()
    {
        var provider = await SeededAsync();
        var release = new TaskCompletionSource();
        var held = Hold(a => IsCommitOf(a, 1), release);
        var first = AppendAsync(provider, 1, 1);
        await held.WaitAsync(Limit);
        var before = _table.CommittedTransactions;
        var packed = AppendAsync(provider, 2, 1);
        provider.PackedBatchesForTesting = false;
        var rows = AppendAsync(provider, 3, 1);
        await UntilAsync(() => provider.GetOrCreatePhaseTwoWorker(Tree, Shard).AcceptedRangeCount == 1);
        release.SetResult();
        await Task.WhenAll(first, packed, rows).WaitAsync(Limit);

        Assert.That(_table.CommittedTransactions - before, Is.EqualTo(3), "the held commit, the rows, and one commit for both");
        Assert.That(await ReadAsync(provider), Is.EqualTo(Records(0, 4)));
    }

    [Test]
    public async Task One_transaction_takes_a_bounded_number_of_packed_bytes()
    {
        var provider = await SeededAsync();
        var release = new TaskCompletionSource();
        var held = Hold(a => IsCommitOf(a, 1), release);
        var largest = 0L;
        _table.BeforeTransaction = a => largest = Math.Max(largest, a.Sum(x => ((AzureTableWalEntity)x.Entity).Payload?.LongLength ?? 0L));
        var appends = new List<Task> { AppendAsync(provider, 1, 1) };
        await held.WaitAsync(Limit);
        for (var i = 2; i < 50; i++)
        {
            appends.Add(provider.AppendBatchAsync(Tree, Shard, [Entry(i, 60_000)], CancellationToken.None));
        }

        release.SetResult();
        await Task.WhenAll(appends).WaitAsync(Limit);

        Assert.That(largest, Is.LessThanOrEqualTo(PhaseTwoWorker.MaxPackedBytesPerTransaction).And.GreaterThan(1_000_000));
        Assert.That(await ReadAsync(provider), Is.EqualTo(Records(0, 50)));
    }

    /// <summary>Of a packed batch nothing is stored before its commit, so its offsets must not be reported yet.</summary>
    [Test]
    public async Task The_highest_offset_leaves_out_a_packed_batch_that_is_not_committed()
    {
        var provider = await SeededAsync();
        var release = new TaskCompletionSource();
        var held = Hold(a => IsCommitOf(a, 1), release);
        var append = AppendAsync(provider, 1, 1);
        await held.WaitAsync(Limit);
        provider.PackedBatchesForTesting = false;
        var above = AppendAsync(provider, 2, 1);
        await UntilAsync(() => provider.GetOrCreatePhaseTwoWorker(Tree, Shard).AcceptedRangeCount == 1);

        Assert.That(await provider.GetHighestOffsetAsync(Tree, Shard, CancellationToken.None), Is.Zero);
        var visible = provider.WaitForAppendVisibilityAsync(Tree, Shard, CancellationToken.None);
        Assert.That(visible.IsCompleted, Is.False, "who waits for visibility waits for the packed batch too");
        release.SetResult();
        await Task.WhenAll(append, above, visible).WaitAsync(Limit);
        Assert.That(await provider.GetHighestOffsetAsync(Tree, Shard, CancellationToken.None), Is.EqualTo(2));
    }

    [Test]
    public async Task Only_a_read_fetches_the_entries()
    {
        var provider = Create(packs: true);
        await AppendAsync(provider, 0, 5);
        await AppendAsync(provider, 5, 5);
        var other = Create(packs: true);

        await other.ReconcileAsync(Tree, Shard, CancellationToken.None);
        await other.GetHighestOffsetAsync(Tree, Shard, CancellationToken.None);
        await other.GetLowestOffsetAsync(Tree, Shard, CancellationToken.None);
        await other.GetRetainedByteSizeAsync(Tree, Shard, CancellationToken.None);
        await other.GetTrimWatermarkAsync(Tree, Shard, CancellationToken.None);
        await AppendAsync(other, 5, 5);
        Assert.That(() => AppendAsync(other, 7, 1), Throws.InvalidOperationException);
        await other.TrimAsync(Tree, Shard, 6, CancellationToken.None);
        await other.TrimAsync(Tree, Shard, 9, CancellationToken.None);

        Assert.That(_table.ManifestRowsReturned, Is.Positive, "precondition: the calls query the manifest");
        Assert.That(_table.ManifestPayloadBytesReturned, Is.Zero);
        Assert.That(ManifestKeys(), Is.Empty);
    }

    [Test]
    public async Task Both_forms_count_the_same_retained_bytes()
    {
        await AppendAsync(Create(packs: true), 0, 5);
        var retained = await Create(packs: true).GetRetainedByteSizeAsync(Tree, Shard, CancellationToken.None);
        _table = new InMemoryWalTable();
        await AppendAsync(Create(packs: false), 0, 5);

        Assert.That(retained, Is.Positive);
        Assert.That(await Create(packs: false).GetRetainedByteSizeAsync(Tree, Shard, CancellationToken.None), Is.EqualTo(retained));
    }

    [Test]
    public async Task A_trim_into_a_packed_batch_hides_its_start_from_every_silo()
    {
        var provider = Create(packs: true);
        await AppendAsync(provider, 0, 4);
        await AppendAsync(provider, 4, 4);
        await AppendAsync(provider, 8, 1);
        await provider.TrimAsync(Tree, Shard, 5, CancellationToken.None);

        Assert.That(ManifestKeys(), Is.EqualTo(new[] { "M0000000000000000004i", "M0000000000000000008i" }));
        foreach (var reader in new[] { provider, Create(packs: true) })
        {
            Assert.That(await ReadAsync(reader), Is.EqualTo(Records(6, 3)));
            Assert.That(await reader.GetLowestOffsetAsync(Tree, Shard, CancellationToken.None), Is.EqualTo(6));
            Assert.That(await reader.GetTrimWatermarkAsync(Tree, Shard, CancellationToken.None), Is.EqualTo(5));
        }

        Assert.That(
            (await Create(packs: true).ReadEncodedAsync(Tree, Shard, -1, 100, Encoder(), CancellationToken.None)).Offsets.ToArray(),
            Is.EqualTo(new[] { 6L, 7L, 8L }));
        await provider.TrimAsync(Tree, Shard, long.MaxValue, CancellationToken.None);
        Assert.That(ManifestKeys(), Is.Empty);
        Assert.That(await provider.GetHighestOffsetAsync(Tree, Shard, CancellationToken.None), Is.EqualTo(8), "a trim never lowers TAIL");
    }

    [Test]
    public async Task A_repeated_append_takes_the_form_that_is_there([Values] bool packedFirst)
    {
        await AppendAsync(Create(packs: packedFirst), 0, 3);
        var keys = ManifestKeys();
        var other = Create(packs: !packedFirst);
        await AppendAsync(other, 0, 3);

        Assert.That(ManifestKeys(), Is.EqualTo(keys));
        await AppendAsync(other, 3, 1);
        Assert.That(await ReadAsync(other), Is.EqualTo(Records(0, 4)));
    }

    [Test]
    public async Task Another_batch_at_the_place_of_a_packed_one_is_refused([Values(2, 3, 70)] int count)
    {
        await AppendAsync(Create(packs: true), 0, 3);
        var other = Create(packs: false);
        var entries = Enumerable.Range(0, count).Select(i => Entry(i, 1_000, "other")).ToList();

        Assert.That(() => other.AppendBatchAsync(Tree, Shard, entries, CancellationToken.None), Throws.InstanceOf<TimeoutException>());
        Assert.That(await ReadAsync(other), Is.EqualTo(Records(0, 3)));
        Assert.That(ManifestKeys(), Has.Length.EqualTo(1));
    }

    [Test]
    public async Task A_batch_that_overlaps_a_packed_one_is_refused([Values] bool packs)
    {
        await AppendAsync(Create(packs: true), 0, 4);
        var other = Create(packs);
        Assert.That(() => AppendAsync(other, 2, 5), Throws.InvalidOperationException.With.Message.Contains("offset 0"));
        Assert.That(await ReadAsync(other), Is.EqualTo(Records(0, 4)));
    }

    [Test]
    public void A_packed_row_that_does_not_hold_its_entries_is_reported()
    {
        static AzureTableWalEntity Row(long end, params byte[] payload) =>
            new() { PartitionKey = Manifest, RowKey = "M0000000000000000000i", Offset = end, Payload = payload };
        byte[] two = [1, 0, 0, 0, 0, 7, 1, 0, 0, 0, 0, 8];

        Assert.That(
            AzureTableWalStorageProvider.Unpack(Row(1, two), 0, 0, 100).Select(e => (e.Offset, e.Payload![0])),
            Is.EqualTo(new[] { (0L, (byte)7), (1L, (byte)8) }));
        Assert.That(AzureTableWalStorageProvider.Unpack(Row(1, two), 0, 1, 100).Single().Offset, Is.EqualTo(1));
        foreach (var bad in new[] { Row(0, two), Row(2, two), Row(1, two[..^1]), Row(1, [.. two, 9]), Row(1, 255, 255, 255, 255, 0), Row(0) })
        {
            Assert.That(() => AzureTableWalStorageProvider.Unpack(bad, 0, 0, 100), Throws.InstanceOf<InvalidDataException>());
        }
    }

    private string[] ManifestKeys() => [.. _table.Partition(Manifest).Select(r => r.RowKey).Where(k => k[0] == 'M')];

    private static bool IsCommitOf(IReadOnlyList<TableTransactionAction> actions, long start) =>
        actions.Any(a => a.Entity.RowKey == AzureTableWalStorageProvider.BuildManifestRowKey(start)
            || a.Entity.RowKey == AzureTableWalStorageProvider.BuildPackedManifestRowKey(start));

    private static bool IsRowsOf(IReadOnlyList<TableTransactionAction> actions, long start) =>
        actions[0].ActionType == TableTransactionActionType.Add
        && actions[0].Entity.PartitionKey == AzureTableWalStorageProvider.BuildBatchPartitionKey(Tree, Shard, start);

    /// <summary>Holds the first transaction <paramref name="which"/> matches; the result completes when it has arrived.</summary>
    private Task Hold(Func<IReadOnlyList<TableTransactionAction>, bool> which, TaskCompletionSource release)
    {
        var arrived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _table.HoldTransaction = actions => which(actions) && arrived.TrySetResult() ? release.Task : null;
        return arrived.Task;
    }

    private static async Task UntilAsync(Func<bool> condition)
    {
        using var limit = new CancellationTokenSource(Limit);
        while (!condition())
        {
            await Task.Delay(5, limit.Token);
        }
    }

    private static WalEntry Entry(long offset, int valueBytes = 1, string prefix = "k")
    {
        var value = new byte[valueBytes];
        new Random((int)offset + 1).NextBytes(value);
        return new WalEntry { Offset = offset, Mutation = new LatticeMutation { Key = $"{prefix}{offset}", Value = value } };
    }

    private static Task AppendAsync(AzureTableWalStorageProvider provider, long start, int count, string prefix = "k") =>
        provider.AppendBatchAsync(Tree, Shard, Enumerable.Range(0, count).Select(i => Entry(start + i, prefix: prefix)).ToList(), CancellationToken.None);

    private static List<string> Records(int start, int count) => Enumerable.Range(start, count).Select(o => $"{o}:k{o}").ToList();

    private static async Task<List<string>> ReadAsync(AzureTableWalStorageProvider provider, long from = -1, int max = 1000)
    {
        var read = new List<string>();
        await foreach (var entry in provider.ReadAsync(Tree, Shard, from, max, CancellationToken.None))
        {
            read.Add($"{entry.Offset}:{entry.Mutation.Key}");
        }

        return read;
    }

    private static IWalRecordEncoder Encoder() => Substitute.For<IWalRecordEncoder>();

    /// <summary>A silo's provider on the shared table that packs, never packs, or asks its gate.</summary>
    private AzureTableWalStorageProvider Create(bool? packs, bool pipelined = false, LatticeCompression compression = LatticeCompression.None)
    {
        var provider = new AzureTableWalStorageProvider(
            Options.Create(new AzureTableWalStorageOptions
            {
                ServiceClient = _table.BuildServiceClient(),
                TableName = "Tpacked",
                Compression = compression,
                CompressionMinPayloadBytes = 0,
                PipelinePhaseTwoCommits = pipelined,
            }),
            _services.GetRequiredService<Serializer<WalRecord>>(),
            saturationSignal: null,
            [new ZstdLatticeCompressor(3)])
        {
            PackedBatchesForTesting = packs,
        };
        _providers.Add(provider);
        return provider;
    }

    private async Task<AzureTableWalStorageProvider> SeededAsync()
    {
        var provider = Create(packs: true);
        await AppendAsync(provider, 0, 1);
        return provider;
    }
}
