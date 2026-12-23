using System.Buffers;
using Grpc.Net.Client;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Serialization;
using Orleans.TestingHost;

namespace Orleans.Lattice.Replication.Grpc.Tests;

/// <summary>
/// A batch of counter changes sent by the real gRPC transport to the real service and applier over a
/// real tree, whose own row is newer than the changes in the batch.
/// </summary>
[TestFixture]
[Category("Integration")]
public class GrpcCrdtBatchIntegrationTests
{
    private const string Sender = "site-a";
    private const string Receiver = "site-b";
    private const string Tree = "grpc-older-counter";

    private TestCluster _cluster = null!;
    private IHost _host = null!;

    [OneTimeSetUp]
    public async Task SetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<ReceiverSilo>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();

        var options = Monitor(new LatticeReplicationOptions { ClusterId = Receiver });
        _host = await new HostBuilder().ConfigureWebHost(web =>
        {
            web.UseTestServer();
            web.ConfigureServices(services =>
            {
                services.AddSerializer();
                services.AddLogging();
                services.AddRouting();
                services.AddSingleton<IGrainFactory>(_cluster.Client);
                services.AddSingleton<ILatticeReplicationContext, CounterContext>();
                services.AddSingleton<IReplicationApplier>(new ReplicationApplier(
                    _cluster.Client, options, replicationContext: new CounterContext()));
                services.AddSingleton<IReplicationBatchEncoder, Encoder>();
                services.AddLatticeReplicationGrpc();
                services.Configure<LatticeReplicationSecurityOptions>(o => o.RequireAuthentication = false);
            });
            web.Configure(app =>
            {
                app.UseRouting();
                app.UseEndpoints(e => e.MapLatticeReplicationGrpc());
            });
        }).StartAsync();
    }

    [OneTimeTearDown]
    public async Task TearDown()
    {
        await _host.StopAsync();
        _host.Dispose();
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [Test]
    public async Task A_batch_of_counter_changes_older_than_the_receivers_own_is_added()
    {
        var counter = _cluster.Client.GetGrain<ILattice>(Tree).GCounter("k");
        await counter.IncrementAsync(Receiver, 3);
        using var transport = CreateTransport();

        var ack = await transport.SendAsync(
            new ReplicationBatch
            {
                TargetClusterId = Receiver,
                TreeName = Tree,
                OriginClusterId = Sender,
                Envelope = new ReplicationBatchEnvelope
                {
                    WireVersion = 1,
                    TreeName = Tree,
                    OriginClusterId = Sender,
                    Entries = [Change("k", 5, 1_000), Change("m", 1, 1_001)],
                },
                Payload = ReadOnlyMemory<byte>.Empty,
            },
            CancellationToken.None);

        Assert.That(ack.Accepted, Is.True);
        Assert.That(await counter.ValueAsync(), Is.EqualTo(8));
    }

    private static WalRecord Change(string key, long total, long ticks) => new()
    {
        TreeId = Tree,
        Op = MutationKind.Set,
        Key = key,
        Delta = JsonLatticeSerializer<GCounterDelta>.Default.Serialize(
            new GCounterDelta { Increments = new Dictionary<string, long> { [Sender] = total } }),
        Timestamp = new HybridLogicalClock { WallClockTicks = ticks, Counter = 0 },
        OriginClusterId = Sender,
        Mode = LatticeMergeMode.GCounter,
    };

    private GrpcPushTransport CreateTransport()
    {
        var server = _host.GetTestServer();
        var options = new GrpcPushTransportOptions
        {
            AllowPlaintextEndpoints = true,
            LocalClusterId = Sender,
            ConfigureChannel = (_, channel) => channel.HttpHandler = server.CreateHandler(),
        };
        options.PeerEndpoints[Receiver] = server.BaseAddress;
        var secrets = Substitute.For<IReplicationSecretProvider>();
        secrets.GetOutboundSecretAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(new ValueTask<string?>((string?)null));
        var encoder = _host.Services.GetRequiredService<IReplicationBatchEncoder>();
        return new GrpcPushTransport(
            GrpcTestFactories.CreateMethod(encoder, _host.Services.GetRequiredService<Serializer<ReplicationAck>>()),
            encoder,
            Monitor(options),
            secrets,
            Monitor(new LatticeReplicationOptions { ClusterId = Sender }));
    }

    private static IOptionsMonitor<T> Monitor<T>(T value)
    {
        var monitor = Substitute.For<IOptionsMonitor<T>>();
        monitor.CurrentValue.Returns(value);
        monitor.Get(Arg.Any<string>()).Returns(value);
        return monitor;
    }

    private sealed class ReceiverSilo : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddLatticeReplication(o => o.ClusterId = Receiver);
            siloBuilder.Services.AddSingleton<ILatticeMergeModeResolver, CounterResolver>();
        }
    }

    private sealed class CounterResolver : ILatticeMergeModeResolver
    {
        public LatticeMergeMode? Resolve(string treeId) => treeId == Tree ? LatticeMergeMode.GCounter : null;
    }

    private sealed class CounterContext : ILatticeReplicationContext
    {
        public bool IsReplicationEnabled => true;

        public string LocalReplicaId => Receiver;

        public LatticeMergeMode? ResolveMergeMode(string treeId) => LatticeMergeMode.GCounter;
    }

    private sealed class Encoder(Serializer<ReplicationBatchEnvelope> serializer) : IReplicationBatchEncoder
    {
        public string ContentType => "application/x-orleans-lattice-replog+binary";

        public int CurrentWireVersion => 1;

        public void Encode(ReplicationBatchEnvelope envelope, IBufferWriter<byte> writer) => serializer.Serialize(envelope, writer);

        public ReplicationBatchEnvelope Decode(ReadOnlyMemory<byte> payload) => serializer.Deserialize(payload.Span);
    }
}
