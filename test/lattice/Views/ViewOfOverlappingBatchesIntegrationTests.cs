using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Testing;
using Orleans.Lattice.Tests.Fakes;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.Views;

/// <summary>
/// Atomic batches change, write and delete one counter, and overlap. A view passes over a batch's write if the source holds a newer one, and goes by the stamps
/// for that. So what an older batch has added must not get a newer stamp than a delete or value that was prepared later (issue #7131).
/// </summary>
/// <remarks>
/// Left out: a change that is made or prepared beside an open value or delete. A view does not add changes. It takes the whole value that a batch had
/// staged, and loses a counter that is changed directly (issue #7196).
/// </remarks>
[TestFixture]
[NonParallelizable]
[Category("Integration")]
public sealed class ViewOfOverlappingBatchesIntegrationTests
{
    private const string View = "overlapping-batches-view";
    private const string Sums = "overlapping-batches-sums";
    private const string Source = "overlapping-batches-source";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);
    private static Func<string?, Task>? s_beforeCall;
    private TestCluster _cluster = null!;
    private ILattice _source = null!;
    private ILatticeView _view = null!;
    private ILatticeView _sums = null!;

    [OneTimeSetUp]
    public async Task StartAsync()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.UseSharedInMemoryWal();
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
        await _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).RegisterAsync(Source, new TreeRegistryEntry { MaxLeafKeys = 16, ShardCount = 1 });
        _source = _cluster.Client.GetGrain<ILattice>(Source);
        await _source.SetAsync("zz", [1]);
        var views = _cluster.Silos.OfType<InProcessSiloHandle>().First().SiloHost.Services.GetRequiredService<ILatticeViewFactory>();
        _view = (await views.GetAsync(View))!;
        _sums = (await views.GetAsync(Sums))!;
    }

    [OneTimeTearDown]
    public async Task StopAsync()
    {
        s_beforeCall = null;
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    /// <summary>
    /// The counter holds 8. b is a batch that adds 2, v one that writes 4 and x one that deletes, each from its prepare on. B, V and X end them. D divides the
    /// leaf, and s writes the same bytes as v directly, for a few seconds, so nothing is left in the end.
    /// </summary>
    [TestCase("bxBX", null)]
    [TestCase("bxXB", null)]
    [TestCase("bvBV", 4)]
    [TestCase("bxDBX", null)]
    [TestCase("bvDBV", 4)]
    [TestCase("bBxX", null)]
    [TestCase("bBvV", 4)]
    [TestCase("bBs", null)]
    [TestCase("bvBVs", null)]
    [TestCase("bvBsV", null)]
    public async Task A_view_shows_what_the_batches_leave(string order, int? expected)
    {
        var key = $"m{order}";
        await _source.SetAsync(key, Value(8, order));
        Dictionary<char, (TaskCompletionSource Release, Task Write)> open = [];
        foreach (var step in order)
        {
            switch (step)
            {
                case 'D':
                    var leaf = await LeafOfAsync(key);
                    for (var i = 0; await LeafOfAsync(key) == leaf; i++)
                    {
                        Assert.That(i, Is.LessThan(60), "precondition: the leaf divides");
                        await _source.SetAsync($"m{order[..^1]}{(char)(order[^1] - 1)}{i:D2}", Encoding.UTF8.GetBytes("filler"));
                    }

                    break;
                case 's':
                    await _source.SetAsync(key, Value(4, order), TimeSpan.FromSeconds(8));
                    break;
                case 'b' or 'v' or 'x':
                    var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    s_beforeCall = method =>
                        // Called once all is prepared, and before the batch is decided.
                        method == "RegisterExternalDecisionAuthorityAsync" && reached.TrySetResult() ? release.Task : Task.CompletedTask;
                    var batch = _cluster.Client.BeginAtomicWrite($"{order}-{step}-{Guid.NewGuid():N}").ForTree(Source);
                    var write = (step switch
                    {
                        'b' => batch.Set(await _source.PnCounter(key).StageIncrementAsync("batch", 2)),
                        'v' => batch.Set(key, Value(4, order)),
                        _ => batch.Delete(key),
                    }).CommitAsync();
                    open[step] = (release, write);
                    Assert.That(await Task.WhenAny(reached.Task, write, Task.Delay(Limit)), Is.SameAs(reached.Task), $"precondition: {step} is prepared");
                    break;
                default:
                    var ends = open[char.ToLowerInvariant(step)];
                    ends.Release.TrySetResult();
                    await ends.Write.WaitAsync(Limit);
                    break;
            }
        }

        s_beforeCall = null;
        var marker = $"n{order}";
        await _source.SetAsync(marker, [1]);
        await TestPoll.UntilAsync(async () => await _view.GetAsync(marker) is not null, "the view has read past the last end", timeout: Limit);
        await TestPoll.UntilAsync(async () => Number(await _source.GetAsync(key)) == expected, "the source holds what the last end left", timeout: Limit);
        await TestPoll.UntilAsync(async () => Number(await _view.GetAsync(key)) == expected, "the view shows it", timeout: Limit);
        // A sum does not follow an expiry.
        if (!order.Contains('s'))
            await TestPoll.UntilAsync(async () => (await _sums.GetAggregateDoubleAsync(order) ?? 0) == (expected ?? 0), "the sum shows it", timeout: Limit);
    }

    private async Task<GrainId?> LeafOfAsync(string key) => await _cluster.Client.GetGrain<IShardRootGrain>($"{Source}/0").GetLeafIdForKeyAsync(key);

    private static byte[] Value(int amount, string order)
    {
        var counter = new PnCounter();
        counter.Increment(order, amount);
        return CrdtShape.ForPnCounter().SerializeState(counter);
    }

    private static int? Number(byte[]? value) => value is null ? null : (int)((PnCounter)CrdtShape.ForPnCounter().DeserializeState(value)).Value;

    /// <summary>The order is the replica of a counter's first amount, and so the group of its sum. Other values are in none.</summary>
    private static string GroupOf(byte[] value)
    {
        if (value.Length == 0 || value[0] != '{')
            return "none";
        using var counter = JsonDocument.Parse(value);
        return counter.RootElement.GetProperty("Increments").EnumerateObject().Select(static made => made.Name).First(static name => name != "batch");
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddLatticeViews(static views =>
            {
                views.AddView(View, Source, new PredicateLatticeViewProjection());
                views.AddAggregationView(Sums, Source, new AggregationLatticeViewProjection(
                    AggregationKind.Sum, GroupOf, "v1", valueSelector: static value => GroupOf(value) == "none" ? 0 : Number(value) ?? 0));
            });
            siloBuilder.AddOutgoingGrainCallFilter(static async context =>
            {
                if (s_beforeCall is { } hook)
                    await hook(context.InterfaceMethod?.Name);
                await context.Invoke();
            });
        }
    }
}