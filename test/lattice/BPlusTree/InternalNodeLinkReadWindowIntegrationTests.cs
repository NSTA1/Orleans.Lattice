using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.TestingHost;
using System.Text;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issue #6977. Reads while an internal node's division is waiting to be linked. The node gives up the
/// upper half of its children before its parent routes to the node that took them, so for
/// that time a key of the upper half is routed to the last leaf the node kept. That leaf
/// does not cover the key, and must not answer that it is absent.
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class InternalNodeLinkReadWindowIntegrationTests
{
    private const int MaxAttempts = 6;
    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan InWindowBudget = TimeSpan.FromSeconds(3);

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
        LinkHold.Release();
        if (_cluster is not null)
        {
            await _cluster.StopAllSilosAsync();
            await _cluster.DisposeAsync();
        }
    }

    [TearDown]
    public void TearDown() => LinkHold.Release();

    private static string Key(int i) => $"k{i:D4}";

    private static byte[] Value(int i) => Encoding.UTF8.GetBytes($"v{i}");

    private static string TreeName(bool rootDriven, int attempt) => $"internal-link-{(rootDriven ? "root" : "inline")}-{attempt}";

    /// <summary>
    /// Serial reads run beside the link when the division stays on the batch write that made
    /// it, and by-key reads also when the shard root runs it (issue #6958). They still wait
    /// when a leaf's own capture has recorded the same link for later, which its timing
    /// decides, so an attempt in which one waited is repeated on a new tree.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task Reads_while_an_internal_division_is_being_linked_return_every_acknowledged_key(bool rootDriven)
    {
        for (var attempt = 0; attempt < MaxAttempts; attempt++)
        {
            if (await EveryReadIsServedAndRightAsync(TreeName(rootDriven, attempt), rootDriven))
            {
                return;
            }
        }

        Assert.Fail($"precondition: a read waited for the link in each of {MaxAttempts} attempts, so none was tested beside it");
    }

    private async Task<bool> EveryReadIsServedAndRightAsync(string name, bool rootDriven)
    {
        var registry = _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        await registry.RegisterAsync(name, new TreeRegistryEntry { ShardCount = 1, MaxLeafKeys = 4, MaxInternalChildren = 4 });
        var tree = _cluster.Client.GetGrain<ILattice>(name);
        var shard = _cluster.Client.GetGrain<IShardRootGrain>($"{name}/0");

        // Descending keys divide the leftmost leaf only, so the leaves to its right have
        // never divided themselves.
        var next = 400;
        await tree.SetManyAsync([new(Key(next), Value(next))]);
        LinkHold.Arm(name, (await shard.GetLeftmostLeafIdAsync())!.Value.Type);
        Task? held = null;
        while (held is null && --next > 0)
        {
            var write = tree.SetManyAsync([new(Key(next), Value(next))]);
            if (await Task.WhenAny(write, LinkHold.Entered).WaitAsync(Budget) == LinkHold.Entered)
            {
                held = write;
            }

            // A division the shard root runs itself outlasts its write.
            await Task.WhenAny(LinkHold.Entered, Task.Delay(30));
            if (LinkHold.Entered.IsCompleted)
            {
                held ??= write;
            }
        }

        Assert.That(held, Is.Not.Null, "precondition: an internal node divided under a parent");
        await Task.WhenAny(held!, Task.Delay(500));
        var acknowledged = Enumerable.Range(held!.IsCompleted ? next : next + 1, 400 - next + (held.IsCompleted ? 1 : 0)).ToList();
        var keys = acknowledged.ConvertAll(Key);

        async Task<string> MissingAsync(string what, Func<Task<IEnumerable<string>>> present)
        {
            try
            {
                var missing = keys.Except(await present().WaitAsync(InWindowBudget)).ToList();
                return missing.Count == 0 ? $"{what}: none missing" : $"{what}: MISSING {missing.Count} of {keys.Count} ({missing[0]}..{missing[^1]})";
            }
            catch (TimeoutException)
            {
                return $"{what}: waited";
            }
        }

        async Task<IEnumerable<string>> OneByOneAsync(Func<string, Task<bool>> isPresent, Func<string, bool>? asked = null)
        {
            var found = new List<string>();
            foreach (var key in keys)
            {
                if (asked?.Invoke(key) == false || await isPresent(key)) found.Add(key);
            }

            return found;
        }

        // A conditional write to the leaf that has just divided reports that division again,
        // and so waits for the link. The keys in question are those of the node's new half.
        bool IsInNewHalf(string key) => string.CompareOrdinal(key, LinkHold.PromotedKey) >= 0;
        Assert.That(keys.Count(IsInNewHalf), Is.GreaterThan(0), "precondition: the node's new half holds acknowledged keys");

        var report = new List<string>
        {
            await MissingAsync("GetManyAsync", async () => (await tree.GetManyAsync(keys)).Keys),
            await MissingAsync("ExistsAsync", () => OneByOneAsync(k => tree.ExistsAsync(k))),
            await MissingAsync("GetAsync", () => OneByOneAsync(async k => await tree.GetAsync(k) is not null)),
            await MissingAsync("serial GetAsync", () => OneByOneAsync(async k => await shard.GetAsync(k) is not null)),
            await MissingAsync("GetWithVersionAsync", () => OneByOneAsync(async k => (await shard.GetWithVersionAsync(k)).Value is not null)),
            await MissingAsync("GetRawEntriesAsync", async () => (await shard.GetRawEntriesAsync(keys)).Where(r => r is not null).Select(r => r!.Value.Key)),
        };
        if (!rootDriven)
        {
            // Beside a division the shard root runs, these wait for it.
            report.Add(await MissingAsync("scan", async () =>
            {
                var scanned = new List<string>();
                await foreach (var key in tree.ScanKeysAsync())
                {
                    scanned.Add(key);
                }

                return scanned;
            }));
            report.Add(await MissingAsync("GetOrSetAsync", () => OneByOneAsync(
                async k => await tree.GetOrSetAsync(k, Encoding.UTF8.GetBytes("overwritten")) is not null, IsInNewHalf)));
            report.Add(await MissingAsync("create-only SetIfVersionAsync", () => OneByOneAsync(
                async k => !await tree.SetIfVersionAsync(k, Encoding.UTF8.GetBytes("overwritten"), HybridLogicalClock.Zero), IsInNewHalf)));
        }

        var stillHeld = !LinkHold.Released;
        LinkHold.Release();
        await held.WaitAsync(Budget);
        foreach (var line in report)
        {
            TestContext.Out.WriteLine($"{name}, {keys.Count} keys: {line}");
        }

        var after = new Dictionary<string, string>();
        foreach (var key in keys)
        {
            after[key] = Encoding.UTF8.GetString((await tree.GetWithVersionAsync(key)).Value ?? []);
        }

        var overwritten = after.Count(a => a.Value == "overwritten");
        TestContext.Out.WriteLine($"{name}, {keys.Count} keys: once linked: {overwritten} overwritten");
        Assert.Multiple(() =>
        {
            Assert.That(stillHeld, Is.True, "precondition: the reads ran while the link was held");
            Assert.That(report.Where(r => r.Contains("MISSING")), Is.Empty, "no read may report an acknowledged key absent");
            Assert.That(after, Is.EquivalentTo(acknowledged.ToDictionary(Key, i => $"v{i}")), "once linked, every acknowledged value");
        });
        return !report.Exists(r => r.EndsWith("waited", StringComparison.Ordinal));
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            for (var attempt = 0; attempt < MaxAttempts; attempt++)
            {
                siloBuilder.ConfigureLattice(TreeName(rootDriven: true, attempt), o => o.AsyncBatchLeafSplitCompletion = true);
            }

            siloBuilder.Services.AddSingleton<IOutgoingGrainCallFilter, LinkHoldFilter>();
        }
    }

    /// <summary>
    /// Holds the next link of an internal node under its parent. Static because the silo
    /// runs in-process.
    /// </summary>
    private static class LinkHold
    {
        private static TaskCompletionSource _entered = NewSignal();
        private static TaskCompletionSource _released = NewSignal();
        private static GrainType _leafType;
        private static string _tree = string.Empty;
        private static int _armed;

        internal static Task Entered => _entered.Task;

        /// <summary>The key the held division's new half starts at.</summary>
        internal static string PromotedKey { get; private set; } = string.Empty;

        internal static bool Released => _released.Task.IsCompleted;

        internal static void Arm(string tree, GrainType leafType)
        {
            _tree = tree;
            _leafType = leafType;
            _entered = NewSignal();
            _released = NewSignal();
            Volatile.Write(ref _armed, 1);
        }

        internal static void Release()
        {
            Volatile.Write(ref _armed, 0);
            _released.TrySetResult();
        }

        internal static Task WaitAsync(IOutgoingGrainCallContext context)
        {
            if (Volatile.Read(ref _armed) == 0
                || context.InterfaceMethod?.Name != nameof(IBPlusInternalGrain.AcceptSplitAsync)
                || context.Request.GetArgument(1) is not GrainId child
                || child.Type.Equals(_leafType)
                || context.SourceId?.ToString().Contains(_tree, StringComparison.Ordinal) != true)
            {
                return Task.CompletedTask;
            }

            PromotedKey = (string)context.Request.GetArgument(0)!;
            _entered.TrySetResult();
            return _released.Task;
        }

        private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class LinkHoldFilter : IOutgoingGrainCallFilter
    {
        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            await LinkHold.WaitAsync(context);
            await context.Invoke();
        }
    }
}
