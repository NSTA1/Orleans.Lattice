using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class WalShardGrainTests
{
    [Test]
    public async Task An_append_provider_call_is_a_foreground_call_on_the_providers_target()
    {
        // Epic #6907, item #6909. The catalog key is unique, so the target - its
        // per-provider fallback, since the in-memory provider names no account -
        // is this test's alone.
        var providerKey = "s1-append-" + Guid.NewGuid().ToString("N");
        var monitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        monitor.Get(Arg.Any<string>()).Returns(new LatticeOptions());
        var optionsResolver = TestOptionsResolver.Create(baseOptions: monitor.Get(string.Empty));
        var services = new ServiceCollection()
            .AddSingleton(sp => new StorageTargetResolver(optionsResolver, sp))
            .BuildServiceProvider();
        var grainContext = Substitute.For<IGrainContext>();
        grainContext.ActivationServices.Returns(services);
        var grain = new WalShardGrain(
            grainContext,
            monitor,
            optionsResolver,
            CreatePermissiveResolver(),
            CreatePermissiveClusterIdResolver(),
            CreateDefaultEncoder(),
            new FakePersistentState<WalShardFloorState>(),
            new TestWalClockFloorGate());
        await grain.InitializeForTestingAsync(TreeId, ShardIndex, new InMemoryWalStorageProvider(), CancellationToken.None, providerKey: providerKey);

        await grain.AppendAsync(MakeEntry("k1"), CancellationToken.None);

        var sample = StoragePressureRecorder.For(StorageTargetKey.ForWalProvider(providerKey))!.Read();
        Assert.Multiple(() =>
        {
            Assert.That(sample.Calls(StorageCallKind.Foreground), Is.EqualTo(1));
            Assert.That(sample.ForegroundLatencySamples, Is.EqualTo(1));
            Assert.That(sample.Failures(StorageCallKind.Foreground), Is.Zero);
        });
    }
}
