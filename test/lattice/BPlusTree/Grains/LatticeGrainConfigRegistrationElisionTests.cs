using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// The configuration verbs (<see cref="LatticeGrain.SetPublishEventsEnabledAsync"/>,
/// <see cref="LatticeGrain.SetHistoryRetentionAsync"/>) try the registry setter
/// first and only probe the purge guard and register the tree when the setter
/// refuses a missing row. A registered tree - the common case - therefore costs
/// one registry call rather than an <c>ExistsAsync</c> probe plus the setter.
/// </summary>
[TestFixture]
public sealed class LatticeGrainConfigRegistrationElisionTests
{
    private const string TreeId = "config-elision-tree";

    private static (LatticeGrain Grain, ILatticeRegistry Registry, ITreeDeletionGrain Deletion) CreateGrain()
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("lattice", TreeId));

        var grainFactory = Substitute.For<IGrainFactory>();
        var optionsMonitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        optionsMonitor.Get(Arg.Any<string>()).Returns(new LatticeOptions());

        var registry = Substitute.For<ILatticeRegistry>();
        grainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        registry.ResolveAsync(Arg.Any<string>()).Returns(c => Task.FromResult(c.Arg<string>()));
        registry.GetShardMapAsync(Arg.Any<string>()).Returns(Task.FromResult<ShardMap?>(null));
        registry.RouteEntriesThroughAliasAndMapStubs(_ => new TreeRegistryEntry { MaxLeafKeys = 128, MaxInternalChildren = 128, ShardCount = 4 });

        var deletion = Substitute.For<ITreeDeletionGrain>();
        deletion.HoldsCompletedPurgeAsync().Returns(false);
        grainFactory.GetGrain<ITreeDeletionGrain>(TreeId, null).Returns(deletion);

        var grain = new LatticeGrain(
            context, grainFactory, optionsMonitor, TestOptionsResolver.ForFactory(grainFactory),
            Substitute.For<IServiceProvider>(), NullLogger<LatticeGrain>.Instance);
        return (grain, registry, deletion);
    }

    [Test]
    public async Task SetHistoryRetention_on_a_registered_tree_issues_only_the_setter()
    {
        var (grain, registry, deletion) = CreateGrain();

        await grain.SetHistoryRetentionAsync(HistoryRetentionMode.FullValue, TimeSpan.FromHours(1));

        await registry.Received(1).SetHistoryRetentionAsync(TreeId, HistoryRetentionMode.FullValue, TimeSpan.FromHours(1));
        await registry.DidNotReceive().ExistsAsync(Arg.Any<string>());
        await registry.DidNotReceive().RegisterAsync(Arg.Any<string>());
        await deletion.DidNotReceive().HoldsCompletedPurgeAsync();
    }

    [Test]
    public async Task SetPublishEvents_on_a_registered_tree_issues_only_the_setter()
    {
        var (grain, registry, deletion) = CreateGrain();

        await grain.SetPublishEventsEnabledAsync(true);

        await registry.Received(1).SetPublishEventsAsync(TreeId, true);
        await registry.DidNotReceive().ExistsAsync(Arg.Any<string>());
        await registry.DidNotReceive().RegisterAsync(Arg.Any<string>());
        await deletion.DidNotReceive().HoldsCompletedPurgeAsync();
    }

    [Test]
    public async Task SetPublishEvents_on_an_unregistered_tree_registers_it_and_retries_the_setter()
    {
        var (grain, registry, deletion) = CreateGrain();
        var attempts = 0;
        registry.SetPublishEventsAsync(TreeId, false).Returns(_ =>
            ++attempts == 1
                ? Task.FromException(new LatticeTreeNotRegisteredException(TreeId, "SetPublishEventsAsync"))
                : Task.CompletedTask);

        await grain.SetPublishEventsEnabledAsync(false);

        Assert.That(attempts, Is.EqualTo(2));
        Received.InOrder(() =>
        {
            registry.SetPublishEventsAsync(TreeId, false);
            deletion.HoldsCompletedPurgeAsync();
            registry.RegisterAsync(TreeId);
            registry.SetPublishEventsAsync(TreeId, false);
        });
    }

    [Test]
    public async Task SetHistoryRetention_on_a_purged_tree_refuses_without_registering()
    {
        var (grain, registry, deletion) = CreateGrain();
        registry.SetHistoryRetentionAsync(TreeId, Arg.Any<HistoryRetentionMode?>(), Arg.Any<TimeSpan?>())
            .ThrowsAsync(new LatticeTreeNotRegisteredException(TreeId, "SetHistoryRetentionAsync"));
        deletion.HoldsCompletedPurgeAsync().Returns(true);

        var thrown = Assert.ThrowsAsync<LatticeTreeNotRegisteredException>(
            () => grain.SetHistoryRetentionAsync(HistoryRetentionMode.FullValue, null));

        Assert.That(thrown!.Message, Does.Contain(nameof(LatticeGrain.SetHistoryRetentionAsync)));
        await registry.DidNotReceive().RegisterAsync(Arg.Any<string>());
        await registry.Received(1).SetHistoryRetentionAsync(TreeId, HistoryRetentionMode.FullValue, null);
    }
}
