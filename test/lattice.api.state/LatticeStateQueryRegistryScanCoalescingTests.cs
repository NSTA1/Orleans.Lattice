using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.Api.State.Tests;

/// <summary>
/// Pins that concurrent identical catalog requests share one registry
/// enumeration rather than queueing one full scan each on the non-reentrant
/// registry singleton (issue #6740).
/// </summary>
[TestFixture]
public sealed class LatticeStateQueryRegistryScanCoalescingTests
{
    private static readonly string[] Catalog = ["orders", "tag-colour", "users"];

    private sealed class GatedRegistry
    {
        public int Calls;
        public List<string?> Prefixes { get; } = [];
        public TaskCompletionSource<IReadOnlyList<string>> Gate { get; set; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private static (LatticeStateQuery Query, GatedRegistry Registry) CreateQuery()
    {
        var gated = new GatedRegistry();
        var grainFactory = Substitute.For<IGrainFactory>();

        var registry = Substitute.For<ILatticeRegistry>();
        grainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        registry.GetAllTreeIdsAsync(Arg.Any<string?>()).Returns(call =>
        {
            lock (gated)
            {
                gated.Calls++;
                gated.Prefixes.Add(call.Arg<string?>());
                return gated.Gate.Task;
            }
        });
        registry.GetEntriesAsync(Arg.Any<IReadOnlyList<string>>()).Returns(
            Task.FromResult(new Dictionary<string, TreeRegistryEntry>(StringComparer.Ordinal)));

        var deletion = Substitute.For<ITreeDeletionGrain>();
        deletion.IsDeletedAsync().Returns(Task.FromResult(false));
        grainFactory.GetGrain<ITreeDeletionGrain>(Arg.Any<string>()).Returns(deletion);

        var options = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        options.Get(Arg.Any<string>()).Returns(new LatticeOptions());

        var query = new LatticeStateQuery(
            grainFactory,
            options,
            Options.Create(new LatticeApiStateOptions()),
            new ServiceCollection().BuildServiceProvider(),
            new NullTenantContextResolver());

        return (query, gated);
    }

    [Test]
    public async Task Concurrent_identical_catalog_requests_share_one_registry_scan()
    {
        var (query, registry) = CreateQuery();

        var pages = Enumerable.Range(0, 8)
            .Select(_ => query.ListTreesAsync(new CatalogRequest()))
            .ToArray();

        Assert.That(registry.Calls, Is.EqualTo(1));

        registry.Gate.SetResult(Catalog);
        var results = await Task.WhenAll(pages);

        Assert.That(results.Select(p => p.Entries.Count), Is.All.EqualTo(results[0].Entries.Count));
        Assert.That(results[0].Entries, Is.Not.Empty);
    }

    [Test]
    public async Task Different_prefixes_are_not_coalesced()
    {
        var (query, registry) = CreateQuery();

        var trees = query.ListTreesAsync(new CatalogRequest());
        var tags = query.ListTagIndexesAsync(new CatalogRequest());

        Assert.That(registry.Prefixes, Is.EquivalentTo(new string?[] { null, LatticeConstants.TagIndexTreePrefix }));

        registry.Gate.SetResult(Catalog);
        await Task.WhenAll(trees, tags);
    }

    [Test]
    public async Task A_completed_scan_is_not_reused_by_a_later_request()
    {
        var (query, registry) = CreateQuery();

        registry.Gate.SetResult(Catalog);
        await query.ListTreesAsync(new CatalogRequest());
        await query.ListTreesAsync(new CatalogRequest());

        Assert.That(registry.Calls, Is.EqualTo(2));
    }

    [Test]
    public async Task A_failed_scan_is_not_replayed_to_a_later_request()
    {
        var (query, registry) = CreateQuery();

        var first = query.ListTreesAsync(new CatalogRequest());
        registry.Gate.SetException(new TimeoutException("registry overloaded"));
        Assert.ThrowsAsync<TimeoutException>(async () => await first);

        registry.Gate = new TaskCompletionSource<IReadOnlyList<string>>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        registry.Gate.SetResult(Catalog);
        var second = await query.ListTreesAsync(new CatalogRequest());

        Assert.Multiple(() =>
        {
            Assert.That(registry.Calls, Is.EqualTo(2));
            Assert.That(second.Entries, Is.Not.Empty);
        });
    }
}
