using System.Text;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Runtime;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// An atomic batch over two shards commits while a snapshot cursor is open: one of its keys is on a page
/// the cursor has already returned, the other on a later one. Scans and point-in-time cursors can show such
/// a batch in part (#7120), so the documentation points to this cursor.
/// </summary>
[TestFixture]
[Category("Integration")]
[NonParallelizable]
public sealed class SnapshotCursorBesideABatchCommitIntegrationTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        Hold.ReleaseAll();
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void TearDown() => Hold.ReleaseAll();

    [Test]
    public async Task A_snapshot_cursor_shows_nothing_of_a_batch_that_commits_after_its_first_page(
        [Values] bool deletes, [Values] bool isCarriedOut)
    {
        var id = $"snapshot-cursor-batch-{Guid.NewGuid():N}";
        await _cluster.GrainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId)
            .RegisterAsync(id, new TreeRegistryEntry { ShardCount = 2, MaxLeafKeys = 4 });
        var tree = _cluster.GrainFactory.GetGrain<ILattice>(id);
        var all = Enumerable.Range(0, 24).Select(static i => $"k-{i:D2}").ToArray();
        foreach (var key in all)
        {
            await tree.SetAsync(key, "old"u8.ToArray());
        }

        var map = (await tree.GetRoutingAsync(forceRefresh: true)).Map;
        var early = all[0];
        var late = all.Last(key => map.Resolve(key) != map.Resolve(early));

        var prepared = Hold.Arm(nameof(ITxRegistryGrain.MarkCommittedAsync));
        var batch = tree.SetManyAtomicAsync(
            deletes ? [] : [KeyValuePair.Create(early, "batch"u8.ToArray()), KeyValuePair.Create(late, "batch"u8.ToArray())],
            deletes ? [early, late] : [],
            $"batch-{Guid.NewGuid():N}");
        await (await Task.WhenAny(prepared, batch)).WaitAsync(Limit);
        Assert.That(batch.IsCompleted, Is.False, "precondition: the batch is open");

        var seen = new Dictionary<string, string>();
        await using var rows = RowsAsync(tree, deletes).GetAsyncEnumerator();
        Assert.That(await rows.MoveNextAsync(), Is.True);
        seen[rows.Current.Key] = rows.Current.Value;

        var committed = Hold.Arm(nameof(IShardRootGrain.AppendTxTerminalAsync));
        Hold.Release(nameof(ITxRegistryGrain.MarkCommittedAsync));
        await committed.WaitAsync(Limit);
        if (isCarriedOut)
        {
            var carriedOut = Hold.Arm(nameof(ITxRegistryGrain.ForgetAsync));
            Hold.Release(nameof(IShardRootGrain.AppendTxTerminalAsync));
            await carriedOut.WaitAsync(Limit);
        }

        while (await rows.MoveNextAsync())
        {
            seen[rows.Current.Key] = rows.Current.Value;
        }

        Hold.ReleaseAll();
        await batch.WaitAsync(Limit);
        Assert.That(seen.Keys.Except([early, late]).Order(), Is.EqualTo(all.Except([early, late])), "precondition: the cursor has the rest");
        Assert.That(
            new[] { early, late }.Select(key => seen.GetValueOrDefault(key, "absent")),
            Is.EqualTo(deletes ? new[] { "there", "there" } : ["old", "old"]));
    }

    private static async IAsyncEnumerable<(string Key, string Value)> RowsAsync(ILattice tree, bool keysOnly)
    {
        var cursor = keysOnly ? await tree.OpenSnapshotKeyCursorAsync() : await tree.OpenSnapshotEntryCursorAsync();
        for (var hasMore = true; hasMore;)
        {
            // The cursor answers with empty pages until it has prepared its snapshot.
            List<(string, string)> page = [];
            await TestPoll.UntilAsync(
                async () =>
                {
                    (page, hasMore) = await NextAsync();
                    return page.Count > 0 || !hasMore;
                },
                "the cursor to answer with rows",
                timeout: Limit,
                cadence: TimeSpan.FromMilliseconds(50));
            foreach (var row in page)
            {
                yield return row;
            }
        }

        await tree.CloseCursorAsync(cursor);

        async Task<(List<(string, string)> Page, bool HasMore)> NextAsync()
        {
            if (keysOnly)
            {
                var keys = await tree.NextKeysAsync(cursor, 2);
                return ([.. keys.Keys.Select(static key => (key, "there"))], keys.HasMore);
            }

            var entries = await tree.NextEntriesAsync(cursor, 2);
            return ([.. entries.Entries.Select(static row => (row.Key, Encoding.UTF8.GetString(row.Value)))], entries.HasMore);
        }
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<Hold>();
        }
    }

    /// <summary>Holds the armed calls of an atomic batch until they are released.</summary>
    private sealed class Hold : IOutgoingGrainCallFilter
    {
        private static readonly Lock Sync = new();
        private static readonly Dictionary<string, (TaskCompletionSource Reached, TaskCompletionSource Released)> Armed = [];

        public static Task Arm(string method)
        {
            lock (Sync)
            {
                var hold = (Reached: New(), Released: New());
                Armed[method] = hold;
                return hold.Reached.Task;
            }

            static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        public static void Release(string method)
        {
            lock (Sync)
            {
                if (Armed.Remove(method, out var hold))
                {
                    hold.Released.TrySetResult();
                }
            }
        }

        public static void ReleaseAll()
        {
            lock (Sync)
            {
                foreach (var method in Armed.Keys.ToList())
                {
                    Release(method);
                }
            }
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            Task? released = null;
            lock (Sync)
            {
                if (context.SourceContext?.GrainInstance is AtomicWriteGrain && Armed.TryGetValue(context.MethodName, out var hold))
                {
                    hold.Reached.TrySetResult();
                    released = hold.Released.Task;
                }
            }

            if (released is not null)
            {
                await released;
            }

            await context.Invoke();
        }
    }
}
