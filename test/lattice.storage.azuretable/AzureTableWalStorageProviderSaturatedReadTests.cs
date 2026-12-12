using Azure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Storage.AzureTable.Tests.Fakes;
using Orleans.Serialization;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// The read seams report the saturation policy's synthetic 503 as a
/// <see cref="LatticeSaturatedException"/> rather than a raw storage fault
/// (issue #6477), and leave a real service 503 untouched.
/// </summary>
[TestFixture]
public class AzureTableWalStorageProviderSaturatedReadTests
{
    private const string TreeId = "tree-saturated-read";
    private const int ShardIndex = 0;

    private ServiceProvider _services = null!;
    private Serializer<WalRecord> _serializer = null!;

    [OneTimeSetUp]
    public void OneTimeSetUp()
    {
        _services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        _serializer = _services.GetRequiredService<Serializer<WalRecord>>();
    }

    [OneTimeTearDown]
    public void OneTimeTearDown() => _services.Dispose();

    private AzureTableWalStorageProvider CreateProvider(InMemoryWalTable table) =>
        new(
            Options.Create(new AzureTableWalStorageOptions
            {
                ServiceClient = table.BuildServiceClient(),
                TableName = "Tsatread",
                Compression = LatticeCompression.None,
            }),
            _serializer,
            saturationSignal: null,
            compressors: [new ZstdLatticeCompressor(3)]);

    private static RequestFailedException ShortCircuit() =>
        new(503, "Service request failed. Status: 503 (" + SaturationAwareRetryPolicy.ShortCircuitReasonMarker + ")");

    private static RequestFailedException RealServerBusy() =>
        new(503, "ServerBusy", "ServerBusy", innerException: null);

    private async Task<AzureTableWalStorageProvider> SeededProviderAsync(
        InMemoryWalTable table,
        Func<RequestFailedException> fault)
    {
        var provider = CreateProvider(table);
        var entries = Enumerable.Range(0, 3)
            .Select(i => new WalEntry
            {
                Offset = i,
                Mutation = new LatticeMutation { TreeId = TreeId, Kind = MutationKind.Set, Key = $"k{i}", Value = [(byte)i] },
            })
            .ToList();
        await provider.AppendBatchAsync(TreeId, ShardIndex, entries, CancellationToken.None);
        await provider.FlushPhaseTwoAsync(CancellationToken.None);

        table.BeforeQuery = _ => throw fault();
        table.BeforeGet = (_, _) => throw fault();
        return provider;
    }

    private static async Task DrainAsync(IAsyncEnumerable<WalEntry> source)
    {
        await foreach (var _ in source)
        {
        }
    }

    private static IEnumerable<TestCaseData> Reads()
    {
        yield return new TestCaseData(
            (Func<AzureTableWalStorageProvider, Task>)(p => p.GetTrimWatermarkAsync(TreeId, ShardIndex, CancellationToken.None)))
            .SetArgDisplayNames("GetTrimWatermarkAsync");
        yield return new TestCaseData(
            (Func<AzureTableWalStorageProvider, Task>)(p => p.GetLowestOffsetAsync(TreeId, ShardIndex, CancellationToken.None)))
            .SetArgDisplayNames("GetLowestOffsetAsync");
        yield return new TestCaseData(
            (Func<AzureTableWalStorageProvider, Task>)(p => DrainAsync(p.ReadAsync(TreeId, ShardIndex, -1L, 100, CancellationToken.None))))
            .SetArgDisplayNames("ReadAsync");
    }

    [TestCaseSource(nameof(Reads))]
    public async Task Read_reports_a_short_circuited_retry_as_saturation(Func<AzureTableWalStorageProvider, Task> read)
    {
        var table = new InMemoryWalTable();
        var provider = await SeededProviderAsync(table, ShortCircuit);
        await using var _ = provider;

        var thrown = Assert.ThrowsAsync<LatticeSaturatedException>(async () => await read(provider));
        Assert.That(thrown!.TreeId, Is.EqualTo(TreeId));
        Assert.That(thrown.SaturationSource, Is.EqualTo(LatticeSaturationSource.Unspecified));
    }

    [TestCaseSource(nameof(Reads))]
    public async Task Read_leaves_a_real_service_503_as_a_storage_fault(Func<AzureTableWalStorageProvider, Task> read)
    {
        var table = new InMemoryWalTable();
        var provider = await SeededProviderAsync(table, RealServerBusy);
        await using var _ = provider;

        Assert.That(
            async () => await read(provider),
            Throws.InstanceOf<RequestFailedException>().With.Property("Status").EqualTo(503));
    }

    [Test]
    public void IsShortCircuit_matches_only_the_synthetic_response()
    {
        Assert.That(SaturationAwareRetryPolicy.IsShortCircuit(ShortCircuit()), Is.True);
        Assert.That(SaturationAwareRetryPolicy.IsShortCircuit(RealServerBusy()), Is.False);
        Assert.That(
            SaturationAwareRetryPolicy.IsShortCircuit(
                new RequestFailedException(500, SaturationAwareRetryPolicy.ShortCircuitReasonMarker)),
            Is.False,
            "the marker on another status is not the short-circuit");
    }
}
