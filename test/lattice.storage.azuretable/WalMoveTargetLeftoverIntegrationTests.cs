using System.Text;
using Azure;
using Azure.Data.Tables;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Storage.AzureTable.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Serialization;
using Orleans.TestingHost;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// The copy of a WAL move writes into the target's log without a log shard, so the move itself
/// settles what lies there before it copies (issue #7017): it goes on after its own leftovers,
/// and stops when the target does not hold exactly the source's records.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class WalMoveTargetLeftoverIntegrationTests
{
    private const string AzureKey = "azure";

    // One page of the copy is written as 100, 100 and 56 records.
    private const int Records = 300;

    private static InMemoryWalTable s_table = new();
    private static InMemoryWalStorageProvider s_source = new();

    private TestCluster _cluster = null!;
    private ILattice _tree = null!;
    private ILatticeAdmin _admin = null!;
    private string _treeId = null!;
    private string _physical = null!;
    private IWalRecordEncoder _encoder = null!;

    [SetUp]
    public async Task SetUp()
    {
        s_table = new InMemoryWalTable();
        s_source = new InMemoryWalStorageProvider();
        var builder = new TestClusterBuilder(1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();

        _treeId = $"leftover-{Guid.NewGuid():N}";
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(_treeId, new TreeRegistryEntry { ShardCount = 1, WalPartitions = 1 });
        _tree = _cluster.Client.GetGrain<ILattice>(_treeId);
        _physical = (await _tree.GetRoutingAsync()).PhysicalTreeId;
        _admin = _cluster.Client.GetGrain<ILatticeAdmin>(LatticeConstants.AdminGrainKey);
        _encoder = new OrleansBinaryWalRecordEncoder(_cluster.Client.ServiceProvider.GetRequiredService<Serializer<WalRecord>>());
        for (var i = 0; i < Records; i++)
        {
            await _tree.SetAsync($"k-{i:D4}", Encoding.UTF8.GetBytes($"v-{i}"));
        }
    }

    [TearDown]
    public async Task TearDown()
    {
        s_table.BeforeTransaction = null;
        s_table.HoldTransaction = null;
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [Test]
    public async Task A_copy_whose_last_piece_failed_goes_on_at_the_next_attempt()
    {
        FailCommitOf(200);
        Assert.That(async () => await _admin.ExecuteWalMoveAsync(_treeId, 0, AzureKey), Throws.Exception, "precondition: the piece of 56 fails");
        s_table.BeforeTransaction = null;
        Assert.That(EntryOffsets(), Is.EqualTo(Enumerable.Range(0, 256)), "precondition: its records are stored without a commit");

        await AssertMovesAsync();
    }

    [Test]
    public async Task A_copy_another_silo_broke_off_goes_on_here()
    {
        await StoreAsync(start: 0, count: 100);
        await StoreAsync(start: 100, count: 100);
        await StoreAsync(start: 200, count: 56, committed: false);

        await AssertMovesAsync();
    }

    /// <summary>
    /// The target was the partition's home before: it holds the true records up to an offset, and
    /// one write that was never acknowledged, at an offset the log has since given to another
    /// record. The move stops at every attempt, and there is a way forward on the same target.
    /// </summary>
    [Test]
    public async Task An_unacknowledged_write_left_on_a_former_home_stops_the_move_until_it_is_reclaimed()
    {
        await StoreAsync(start: 0, count: 50);
        await StoreAsync(start: 50, count: 1, committed: false, contentFrom: 10);

        for (var attempt = 1; attempt <= 2; attempt++)
        {
            // From the second attempt on the resync has nothing new to commit.
            await AssertStopsAsync(at: 50, holds: 50);
        }

        var reclaimed = await _admin.ReclaimMovedWalSourceAsync(_treeId, 0, AzureKey);
        Assert.That(reclaimed.Outcome, Is.EqualTo(WalMoveOutcome.SourceReclaimed));
        Assert.That(async () => await _admin.ExecuteWalMoveAsync(_treeId, 0, AzureKey),
            Throws.InvalidOperationException.With.Message.Contains("starts above 50"), "the source still retains what the target gave up");

        // The log's own clean-up has passed the offset.
        await s_source.TrimAsync(_physical, 0, 50, CancellationToken.None);
        await AssertMovesAsync();
    }

    /// <summary>
    /// An earlier release confirmed a piece before its commit, so it can leave one above a gap.
    /// The records in the gap exist on the source and must not be skipped.
    /// </summary>
    [Test]
    public async Task A_leftover_above_a_gap_stops_the_move()
    {
        await StoreAsync(start: 0, count: 100);
        await StoreAsync(start: 200, count: 56, committed: false);

        await AssertStopsAsync(at: 100, holds: 255);
        await AssertStopsAsync(at: 100, holds: 255);
    }

    /// <summary>What the source has trimmed cannot be compared, so the target does not keep it.</summary>
    [Test]
    public async Task The_target_keeps_nothing_below_the_range_the_source_retains()
    {
        await StoreAsync(start: 0, count: 50);
        await StoreAsync(start: 50, count: 1, committed: false, contentFrom: 10);
        await s_source.TrimAsync(_physical, 0, 50, CancellationToken.None);

        await AssertMovesAsync();
        Assert.That(await Target().GetLowestOffsetAsync(_physical, 0, CancellationToken.None), Is.EqualTo(51));
    }

    /// <summary>
    /// The first pieces are copied while the source serves. Its log shard is closed in the middle
    /// of that, and written before and after.
    /// </summary>
    [Test]
    public async Task A_source_that_restarts_while_it_serves_the_copy_loses_nothing()
    {
        var (copied, written) = (0, 0);
        // The second piece waits for this, so the move cannot fence the source meanwhile.
        s_table.HoldTransaction = actions =>
            actions.Any(a => a.Entity.RowKey.StartsWith('E')) && Interlocked.Increment(ref copied) == 2
                ? WriteAroundARestartAsync()
                : null;

        await AssertMovesAsync();

        Assert.That(written, Is.EqualTo(40), "precondition: the source served while it was copied");
        Assert.That(
            (await ReadAsync(Target())).Count(entry => entry.Contains(":during-", StringComparison.Ordinal)), Is.EqualTo(40), "each confirmed write is at the target");

        async Task WriteAroundARestartAsync()
        {
            await WriteAsync();
            await _cluster.Client.GetGrain<IWalShardGrain>($"{_physical}/0").DeactivateForMoveAsync(CancellationToken.None);
            await WriteAsync();
        }

        async Task WriteAsync()
        {
            for (var i = 0; i < 20; i++)
            {
                await _tree.SetAsync($"during-{written:D2}", Encoding.UTF8.GetBytes("x"));
                written++;
            }
        }
    }

    /// <summary>
    /// A coordinator left over from a lost silo is in the middle of its copy when its successor
    /// moves the log. The log is then written at the target, and trimmed or not, and the old one
    /// goes on.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task A_second_coordinator_that_moves_the_log_meanwhile_loses_nothing(bool isTrimmed)
    {
        // On another silo, as there: two moves through one provider wait for each other.
        await _cluster.StartAdditionalSiloAsync();
        var management = _cluster.Client.GetGrain<IManagementGrain>(0);
        var here = await SiloOfAsync(_admin);
        var second = _admin;
        for (var i = 0; (await SiloOfAsync(second)).Equals(here); i++)
        {
            second = _cluster.Client.GetGrain<ILatticeAdmin>($"second-{i}");
        }

        List<string> moved = [];
        var copied = 0;
        Task? writes = null;
        s_table.HoldTransaction = actions =>
            actions.Any(a => a.Entity.RowKey.StartsWith('E')) && Interlocked.Increment(ref copied) == 2
                ? MoveAsync()
                : null;

        try
        {
            await _admin.ExecuteWalMoveAsync(_treeId, 0, AzureKey);
        }
        catch (Exception)
        {
            // Whether it notices is open. What it may not do is harm the log.
        }

        Assert.That(writes, Is.Not.Null, "precondition: the first one stood in its copy");
        await writes!;
        var log = await ReadAsync(Target());
        var (before, after) = (log.TakeWhile(entry => OffsetOf(entry) <= OffsetOf(moved[^1])), log.SkipWhile(entry => OffsetOf(entry) <= OffsetOf(moved[^1])));
        Assert.That(before, Is.EqualTo(isTrimmed ? [] : moved));
        Assert.That(log.Select(OffsetOf), Is.Ordered.Ascending.And.Unique);
        Assert.That(
            after.Select(entry => entry[(entry.IndexOf(':') + 1)..]).Where(entry => entry.StartsWith("during-", StringComparison.Ordinal)),
            Is.EqualTo(Enumerable.Range(0, 40).Select(i => $"during-{i:D2}=x")));
        Assert.That((await _admin.GetWalPlacementAsync(_treeId)).Partitions[0].ProviderKey, Is.EqualTo(AzureKey));

        static long OffsetOf(string entry) => long.Parse(entry[..entry.IndexOf(':')], System.Globalization.CultureInfo.InvariantCulture);

        async Task<SiloAddress> SiloOfAsync(ILatticeAdmin admin)
        {
            await admin.GetWalPlacementAsync(_treeId);
            return (await management.GetActivationAddress(admin))!;
        }

        async Task MoveAsync()
        {
            Assert.That((await second.ExecuteWalMoveAsync(_treeId, 0, AzureKey)).Outcome, Is.EqualTo(WalMoveOutcome.Moved));
            moved = await ReadAsync(s_source);
            if (isTrimmed)
            {
                await Target().TrimAsync(_physical, 0, OffsetOf(moved[^1]), CancellationToken.None);
            }

            // Beside the first one, which goes on now: the log's shard can open on its silo, and
            // settles the target there only once the piece that waits for this has ended.
            writes = WriteAsync();
        }

        async Task WriteAsync()
        {
            for (var i = 0; i < 40; i++)
            {
                await _tree.SetAsync($"during-{i:D2}", Encoding.UTF8.GetBytes("x"));
            }
        }
    }

    private async Task AssertMovesAsync()
    {
        var receipt = await _admin.ExecuteWalMoveAsync(_treeId, 0, AzureKey);
        Assert.That(receipt.Outcome, Is.EqualTo(WalMoveOutcome.Moved));
        Assert.That(await ReadAsync(Target()), Is.EqualTo(await ReadAsync(s_source)), "the target holds the source's records");
        await _tree.SetAsync("after", Encoding.UTF8.GetBytes("after"));
        Assert.That((await ReadAsync(Target()))[^1], Does.EndWith("after"), "the partition writes on at the target");
    }

    private async Task AssertStopsAsync(long at, long holds)
    {
        Assert.That(async () => await _admin.ExecuteWalMoveAsync(_treeId, 0, AzureKey),
            Throws.InvalidOperationException
                .With.Message.Contains($"at offset {at},")
                .And.Message.Contains($"up to {holds}.")
                .And.Message.Contains(nameof(ILatticeAdmin.ReclaimMovedWalSourceAsync))
                .And.Message.Contains($"'{AzureKey}'"));
        var placement = await _admin.GetWalPlacementAsync(_treeId);
        Assert.That(placement.Partitions[0].ProviderKey, Is.EqualTo(IWalStorageProviderCatalog.DefaultProviderKey), "the pin must not move");
        await _tree.SetAsync("k-0000", Encoding.UTF8.GetBytes("still served"));
    }

    private static void FailCommitOf(long start) => s_table.BeforeTransaction = actions =>
    {
        if (actions.Any(a => a.Entity.RowKey == AzureTableWalStorageProvider.BuildManifestRowKey(start)))
        {
            throw new RequestFailedException(500, "OperationTimedOut", "OperationTimedOut", innerException: null);
        }
    };

    /// <summary>
    /// Stores the source's records from <paramref name="start"/> on the target as an instance on
    /// another silo does, without their commit unless <paramref name="committed"/>.
    /// </summary>
    private async Task StoreAsync(long start, int count, bool committed = true, long? contentFrom = null)
    {
        var table = committed ? s_table : new InMemoryWalTable();
        var page = await ((IWalStorageProvider)s_source).ReadEncodedAsync(_physical, 0, (contentFrom ?? start) - 1, count, _encoder, CancellationToken.None);
        await using (var writer = Target(table))
        {
            await writer.AppendEncodedBatchAsync(
                _physical, 0, page.EncodedEntries, Enumerable.Range(0, count).Select(i => start + i).ToArray(), _encoder, CancellationToken.None);
        }

        if (!committed)
        {
            foreach (var row in table.Snapshot().Where(r => r.RowKey.StartsWith('E')))
            {
                s_table.Seed(row);
            }
        }
    }

    private static IEnumerable<long> EntryOffsets() =>
        s_table.Snapshot().Where(r => r.RowKey.StartsWith('E')).Select(r => r.Offset).Order();

    private AzureTableWalStorageProvider Target(InMemoryWalTable? table = null) =>
        new(Options.Create(TableOptions(table ?? s_table)), _cluster.Client.ServiceProvider.GetRequiredService<Serializer<WalRecord>>());

    private async Task<List<string>> ReadAsync(IWalStorageProvider provider)
    {
        var read = new List<string>();
        await foreach (var entry in provider.ReadAsync(_physical, 0, -1, 10_000, CancellationToken.None))
        {
            read.Add($"{entry.Offset}:{entry.Mutation.Key}={(entry.Mutation.Value is { } v ? Encoding.UTF8.GetString(v) : "")}");
        }

        return read;
    }

    private static AzureTableWalStorageOptions TableOptions(InMemoryWalTable table) => new()
    {
        ServiceClient = table.BuildServiceClient(),
        TableName = "Tleftover",
        Compression = LatticeCompression.None,
    };

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.AddWalStorage(_ => s_source);
            siloBuilder.AddLatticeWalStorageProvider(AzureKey, sp => new AzureTableWalStorageProvider(
                Options.Create(TableOptions(s_table)), sp.GetRequiredService<Serializer<WalRecord>>()));
            siloBuilder.UseInMemoryReminderService();
        }
    }
}
