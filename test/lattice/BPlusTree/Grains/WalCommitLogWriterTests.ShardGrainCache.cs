using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class WalCommitLogWriterTests
{
    [Test]
    public async Task Appends_to_one_partition_resolve_its_grain_reference_once()
    {
        // Every append resolves its partition's grain. Resolving a reference
        // formats its key, reads the interface's grain type through reflection
        // and builds a fresh proxy, about 1.5% of a silo's managed CPU under
        // 64-key atomic sagas (#6896), so the writer must reuse it.
        var shard = Substitute.For<IWalShardGrain>();
        shard.AppendAsync(Arg.Any<WalRecord>(), Arg.Any<CancellationToken>()).Returns(Task.FromResult(0L));
        shard.AppendBatchAsync(Arg.Any<IReadOnlyList<WalRecord>>(), Arg.Any<CancellationToken>())
            .Returns(callInfo => Task.FromResult<IReadOnlyList<long>>(new long[((IReadOnlyList<WalRecord>)callInfo[0]).Count]));
        var grainFactory = Substitute.For<IGrainFactory>();
        grainFactory.GetGrain<IWalShardGrain>(Arg.Any<string>()).Returns(shard);
        var optionsMonitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        optionsMonitor.Get(Arg.Any<string>()).Returns(new LatticeOptions { WalPartitions = 1 });
        var modeResolver = Substitute.For<ILatticeMergeModeResolver>();
        modeResolver.Resolve(Arg.Any<string>()).Returns(LatticeMergeMode.LwwRegister);
        var clusterIdResolver = Substitute.For<ILatticeOriginClusterIdResolver>();
        clusterIdResolver.Resolve(Arg.Any<string>()).Returns("site-test");
        var writer = new WalCommitLogWriter(
            grainFactory,
            optionsMonitor,
            TestOptionsResolver.Create(baseOptions: optionsMonitor.Get(string.Empty), factory: grainFactory),
            modeResolver,
            clusterIdResolver);

        for (var i = 0; i < 3; i++)
            await writer.AppendAsync(MakeMutation());
        await writer.AppendManyAsync([MakeMutation(), MakeMutation()]);

        grainFactory.Received(1).GetGrain<IWalShardGrain>(Arg.Any<string>());
    }
}
