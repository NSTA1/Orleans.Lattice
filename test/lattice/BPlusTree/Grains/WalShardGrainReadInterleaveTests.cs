using System.Reflection;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Orleans.Concurrency;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Proves that catch-up reads against the single per-partition
/// <see cref="IWalShardGrain"/> activation do not head-of-line-block
/// foreground appends. Before the read methods were marked
/// <see cref="AlwaysInterleaveAttribute"/> a <see cref="IWalShardGrain.ReadAsync"/>
/// call held the grain's non-reentrant turn for the full duration of the
/// underlying provider read (an Azure Table page fetch, paginated over the
/// whole backlog), queuing every concurrent <see cref="IWalShardGrain.AppendAsync"/>
/// behind it - the contention the materialised-view maintainer and the
/// replication shipper newly exercise as sustained readers.
/// </summary>
[TestFixture]
[Category("Integration")]
public class WalShardGrainReadInterleaveTests
{
    private const string ClusterId = "wal-interleave-site";

    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task SetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task TearDown()
    {
        GatingWalStorageProvider.Reset();
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [Test]
    public void ReadAsync_and_ReadShippingAsync_are_marked_AlwaysInterleave()
    {
        // The wire-contract half of the guarantee: without the attribute
        // the behavioural interleave below cannot hold, so pin it on the
        // interface so a future edit cannot silently drop it.
        var readMethod = typeof(IWalShardGrain).GetMethod(nameof(IWalShardGrain.ReadAsync));
        var shipMethod = typeof(IWalShardGrain).GetMethod(nameof(IWalShardGrain.ReadShippingAsync));
        var filteredMethod = typeof(IWalShardGrain).GetMethod(nameof(IWalShardGrain.ReadFilteredAsync));
        var sizesMethod = typeof(IWalShardGrain).GetMethod(nameof(IWalShardGrain.GetByteSizesAsync));
        var tailMethod = typeof(IWalShardGrain).GetMethod(nameof(IWalShardGrain.GetTailOffsetAsync));

        Assert.Multiple(() =>
        {
            Assert.That(readMethod, Is.Not.Null);
            Assert.That(shipMethod, Is.Not.Null);
            Assert.That(filteredMethod, Is.Not.Null, "ReadFilteredAsync was renamed; update this guard test.");
            Assert.That(readMethod!.GetCustomAttribute<AlwaysInterleaveAttribute>(), Is.Not.Null,
                "ReadAsync must be [AlwaysInterleave] so catch-up reads do not block foreground appends.");
            Assert.That(shipMethod!.GetCustomAttribute<AlwaysInterleaveAttribute>(), Is.Not.Null,
                "ReadShippingAsync must be [AlwaysInterleave] so shipper drains do not block foreground appends.");
            Assert.That(filteredMethod!.GetCustomAttribute<AlwaysInterleaveAttribute>(), Is.Not.Null,
                "ReadFilteredAsync must be [AlwaysInterleave] so leaf replay reads do not block foreground appends.");
            Assert.That(sizesMethod, Is.Not.Null, "GetByteSizesAsync was renamed; update this guard test.");
            Assert.That(sizesMethod!.GetCustomAttribute<AlwaysInterleaveAttribute>(), Is.Not.Null,
                "Byte accounting must not queue behind append or trim turns.");
            Assert.That(tailMethod!.GetCustomAttribute<AlwaysInterleaveAttribute>(), Is.Not.Null,
                "The combined retention-tail fallback must not block foreground appends.");
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task Append_completes_while_a_read_is_parked_inside_the_provider(bool retentionTail)
    {
        var tree = $"mv-interleave-tree-{retentionTail}";
        var grain = _cluster.Client.GetGrain<IWalShardGrain>($"{tree}/0");

        // Seed a few entries so the read has something to page over.
        for (var i = 0; i < 3; i++)
        {
            await grain.AppendAsync(MakeEntry(tree, $"seed{i}"), CancellationToken.None);
        }

        // Recycle the activation so the seeds leave the in-memory read cache;
        // otherwise the read below is answered without entering the provider.
        await _cluster.Client.GetGrain<IManagementGrain>(0).ForceActivationCollection(TimeSpan.Zero);
        await grain.GetNextSequenceAsync(CancellationToken.None);

        GatingWalStorageProvider.Arm(tree);
        try
        {
            // Start a read; it enters the gated provider and parks before
            // yielding, holding the conceptual "long Azure read" open.
            Task readTask = retentionTail
                ? grain.GetTailOffsetAsync(CancellationToken.None)
                : grain.ReadAsync(0, 100, CancellationToken.None).AsTask();
            await GatingWalStorageProvider.ReadEntered!.Task.WaitAsync(TimeSpan.FromSeconds(15));

            // With the read parked, a foreground append must still complete.
            // Without [AlwaysInterleave] on ReadAsync it would queue behind
            // the read's turn and only complete once the gate is released.
            var appendTask = grain.AppendAsync(MakeEntry(tree, "foreground"), CancellationToken.None);
            var appendedOffset = await InterleaveProbe.AnswersWhileHeldAsync(appendTask, GatingWalStorageProvider.ReadGate!.Task,
                "A foreground append issued while a read is parked inside the WAL grain turn");
            Assert.That(appendedOffset, Is.EqualTo(3L),
                "The interleaved append must take the next dense offset.");
            var sizes = await InterleaveProbe.AnswersWhileHeldAsync(
                grain.GetByteSizesAsync(CancellationToken.None), GatingWalStorageProvider.ReadGate!.Task,
                "Combined byte accounting while a read is parked inside the WAL grain turn");
            Assert.That(sizes.Retained, Is.GreaterThan(0),
                "The tuple must survive an Orleans grain-result boundary.");
            GatingWalStorageProvider.Release();
            await readTask.WaitAsync(TimeSpan.FromSeconds(15));
        }
        finally
        {
            // Release the parked read and drain it so the activation is
            // left clean for teardown.
            GatingWalStorageProvider.Release();
        }

        var page = await grain.ReadAsync(0, 100, CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(15));
        Assert.That(page.Entries, Has.Count.GreaterThanOrEqualTo(4),
            "After release the read sees the seeds plus the interleaved append.");
    }

    [Test]
    public void The_consistent_cut_and_the_readable_head_are_marked_AlwaysInterleave()
    {
        var cut = typeof(IWalShardGrain).GetMethod(nameof(IWalShardGrain.GetSplitCutAsync));
        var head = typeof(IWalShardGrain).GetMethod(nameof(IWalShardGrain.GetReadableHeadAsync));
        var settled = typeof(IWalShardGrain).GetMethod(nameof(IWalShardGrain.ReadSettledAsync));

        Assert.Multiple(() =>
        {
            Assert.That(settled!.GetCustomAttribute<AlwaysInterleaveAttribute>(), Is.Not.Null,
                "An opening leaf asks for the settled records because an append is open; it must not queue behind it.");
            Assert.That(cut!.GetCustomAttribute<AlwaysInterleaveAttribute>(), Is.Not.Null,
                "Every leaf reads the cut on each activation and stall drive; it must not queue behind a flush.");
            Assert.That(head!.GetCustomAttribute<AlwaysInterleaveAttribute>(), Is.Not.Null,
                "Every leaf activation probes the readable head per partition; it must not queue behind a flush.");
        });
    }

    /// <summary>
    /// Issue #6166: a single-entry append holds the shard's exclusive turn across its
    /// flush, so a cut or head read issued meanwhile waited for the provider round trip.
    /// Every leaf of the tree reads both on each activation and stall drive, so that queue
    /// grew with the tree. Both are locked synchronous reads and answer while the flush is
    /// parked, with the parked append's offset not yet readable.
    /// </summary>
    [Test]
    public async Task The_consistent_cut_and_the_readable_head_answer_while_an_append_flush_is_parked()
    {
        const string tree = "cut-interleave-tree";
        var grain = _cluster.Client.GetGrain<IWalShardGrain>($"{tree}/0");
        for (var i = 0; i < 3; i++)
        {
            await grain.AppendAsync(MakeEntry(tree, $"seed{i}"), CancellationToken.None);
        }

        GatingWalStorageProvider.ArmAppend(tree);
        try
        {
            var appendTask = grain.AppendAsync(MakeEntry(tree, "parked"), CancellationToken.None);
            await GatingWalStorageProvider.AppendEntered!.Task.WaitAsync(TimeSpan.FromSeconds(15));

            var cut = await InterleaveProbe.AnswersWhileHeldAsync(
                grain.GetSplitCutAsync(default, null, null, CancellationToken.None), GatingWalStorageProvider.AppendGate!.Task,
                "The consistent cut issued while an append's flush is parked inside the provider");
            var head = await InterleaveProbe.AnswersWhileHeldAsync(
                grain.GetReadableHeadAsync(CancellationToken.None).AsTask(), GatingWalStorageProvider.AppendGate!.Task,
                "The readable head issued while an append's flush is parked inside the provider");

            Assert.Multiple(() =>
            {
                Assert.That(cut.Head, Is.EqualTo(3L), "the parked append's offset is not yet readable");
                Assert.That(head, Is.EqualTo(3L), "the parked append's offset is not yet readable");
            });

            GatingWalStorageProvider.Release();
            Assert.That(await appendTask.WaitAsync(TimeSpan.FromSeconds(15)), Is.EqualTo(3L));
        }
        finally
        {
            GatingWalStorageProvider.Release();
            GatingWalStorageProvider.Reset();
        }

        Assert.That(await grain.GetReadableHeadAsync(CancellationToken.None), Is.EqualTo(4L));
    }

    private static WalRecord MakeEntry(string tree, string key) => new()
    {
        TreeId = tree,
        Op = MutationKind.Set,
        Key = key,
        Value = new byte[] { 1 },
        Timestamp = HybridLogicalClock.Tick(HybridLogicalClock.Zero),
        OriginClusterId = ClusterId,
    };

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.ConfigureLattice(o => o.WalPartitions = 1);
            siloBuilder.Services.AddSingleton<ILatticeMergeModeResolver, AllowAllLwwRegisterResolver>();

            // Swap the default in-memory WAL provider for one that can park
            // a read mid-flight, exercising the read/append interleave on
            // the real grain activation.
            siloBuilder.Services.Replace(
                ServiceDescriptor.Singleton<IWalStorageProvider>(_ => new GatingWalStorageProvider()));
        }
    }

    private sealed class AllowAllLwwRegisterResolver : ILatticeMergeModeResolver
    {
        public LatticeMergeMode? Resolve(string treeId) => LatticeMergeMode.LwwRegister;
    }

    /// <summary>
    /// Decorates <see cref="InMemoryWalStorageProvider"/> and, when armed
    /// for a specific tree, parks <see cref="ReadAsync"/> on a gate before
    /// yielding so a test can hold a read open and observe whether a
    /// concurrent append interleaves. The control state is static because
    /// the TestingHost silo runs in-process and the gate is scoped to a
    /// unique tree id, so it cannot leak into other fixtures.
    /// </summary>
    private sealed class GatingWalStorageProvider : IWalStorageProvider
    {
        private readonly IWalStorageProvider _inner = new InMemoryWalStorageProvider();

        internal static volatile TaskCompletionSource? ReadGate;
        internal static volatile TaskCompletionSource? ReadEntered;
        internal static volatile TaskCompletionSource? AppendGate;
        internal static volatile TaskCompletionSource? AppendEntered;
        private static volatile string? _gatedTree;
        private static volatile string? _gatedAppendTree;

        internal static void ArmAppend(string tree)
        {
            _gatedAppendTree = tree;
            AppendEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            AppendGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        private static async Task ParkAppendAsync(string treeId, CancellationToken cancellationToken)
        {
            var gate = AppendGate;
            if (gate is not null && string.Equals(treeId, _gatedAppendTree, StringComparison.Ordinal))
            {
                AppendEntered?.TrySetResult();
                await gate.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        internal static void Arm(string tree)
        {
            _gatedTree = tree;
            ReadEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            ReadGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        internal static void Release()
        {
            ReadGate?.TrySetResult();
            AppendGate?.TrySetResult();
        }

        internal static void Reset()
        {
            _gatedTree = null;
            _gatedAppendTree = null;
            ReadGate = null;
            ReadEntered = null;
            AppendGate = null;
            AppendEntered = null;
        }

        public async IAsyncEnumerable<WalEntry> ReadAsync(
            string treeId,
            int shardIndex,
            long fromOffsetExclusive,
            int maxEntries,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            var gate = ReadGate;
            if (gate is not null && string.Equals(treeId, _gatedTree, StringComparison.Ordinal))
            {
                ReadEntered?.TrySetResult();
                await gate.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }

            await foreach (var entry in _inner
                .ReadAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, cancellationToken)
                .ConfigureAwait(false))
            {
                yield return entry;
            }
        }

        public async Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken)
        {
            await ParkAppendAsync(treeId, cancellationToken).ConfigureAwait(false);
            await _inner.AppendBatchAsync(treeId, shardIndex, entries, cancellationToken).ConfigureAwait(false);
        }

        public async Task AppendEncodedBatchAsync(string treeId, int shardIndex, ReadOnlyMemory<ArraySegment<byte>> encodedEntries, ReadOnlyMemory<long> offsets, IWalRecordEncoder encoder, CancellationToken cancellationToken)
        {
            await ParkAppendAsync(treeId, cancellationToken).ConfigureAwait(false);
            await _inner.AppendEncodedBatchAsync(treeId, shardIndex, encodedEntries, offsets, encoder, cancellationToken).ConfigureAwait(false);
        }

        public Task<WalShardEncodedPage> ReadEncodedAsync(string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries, IWalRecordEncoder encoder, CancellationToken cancellationToken)
            => _inner.ReadEncodedAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, encoder, cancellationToken);

        public Task<long> GetHighestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => _inner.GetHighestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task<long> GetLowestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => _inner.GetLowestOffsetAsync(treeId, shardIndex, cancellationToken);

        public Task TrimAsync(string treeId, int shardIndex, long throughOffsetInclusive, CancellationToken cancellationToken)
            => _inner.TrimAsync(treeId, shardIndex, throughOffsetInclusive, cancellationToken);

        public Task ReconcileAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => _inner.ReconcileAsync(treeId, shardIndex, cancellationToken);

        public Task<long> GetRetainedByteSizeAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
            => _inner.GetRetainedByteSizeAsync(treeId, shardIndex, cancellationToken);
    }
}
