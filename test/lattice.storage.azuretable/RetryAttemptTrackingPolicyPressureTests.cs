using Azure;
using Azure.Core;
using Azure.Core.Pipeline;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Serialization;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// Epic #6907, item #6909: a <see cref="RetryAttemptTrackingPolicy"/> bound to a
/// storage target records every attempt that reached storage as a request
/// against that account, with its latency, and notes every retry against it,
/// and <see cref="AzureTableWalStorageProvider"/> binds the policy it attaches
/// to the account it writes.
/// </summary>
[TestFixture]
public sealed class RetryAttemptTrackingPolicyPressureTests
{
    private const string AccountKey = "c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0";

    private static StoragePressureTally UniqueTally() =>
        StoragePressureRecorder.For(StorageTargetKey.ForWalProvider("s1-pipeline-" + Guid.NewGuid().ToString("N")))!;

    [Test]
    public async Task Each_attempt_is_a_request_and_each_throttled_retry_is_noted_on_the_target()
    {
        var tally = UniqueTally();
        var policy = new RetryAttemptTrackingPolicy(tally);
        var next = new ScriptedPolicy(new StubResponse(503), new StubResponse(200));
        var message = NewMessage();

        await policy.ProcessAsync(message, new HttpPipelinePolicy[] { next });
        policy.Process(message, new HttpPipelinePolicy[] { next });

        var sample = tally.Read();
        Assert.Multiple(() =>
        {
            Assert.That(policy.Pressure, Is.SameAs(tally));
            Assert.That(sample.Requests, Is.EqualTo(2), "the first attempt and the retry both reached storage");
            Assert.That(sample.ThrottleRetries, Is.EqualTo(1), "the retry of a 503");
            Assert.That(sample.Failures(StorageCallKind.Request), Is.Zero);
        });
    }

    [Test]
    public void An_attempt_that_surfaces_no_response_is_a_failed_request()
    {
        var tally = UniqueTally();
        var policy = new RetryAttemptTrackingPolicy(tally);
        var next = new ScriptedPolicy { Fault = new RequestFailedException("connection reset") };

        Assert.ThrowsAsync<RequestFailedException>(async () => await policy.ProcessAsync(NewMessage(), new HttpPipelinePolicy[] { next }));
        Assert.Throws<RequestFailedException>(() => policy.Process(NewMessage(), new HttpPipelinePolicy[] { next }));

        var sample = tally.Read();
        Assert.Multiple(() =>
        {
            Assert.That(sample.Requests, Is.EqualTo(2));
            Assert.That(sample.Failures(StorageCallKind.Request), Is.EqualTo(2));
        });
    }

    [Test]
    public async Task A_retry_the_saturation_short_circuit_answers_never_reached_storage()
    {
        var tally = UniqueTally();
        var signal = Substitute.For<IWalSaturationSignal>();
        signal.GetAggregateState().Returns(WalSaturationState.Saturated);
        var pipeline = new HttpPipelinePolicy[]
        {
            new SaturationAwareRetryPolicy(signal, TimeSpan.Zero, TimeProvider.System),
            new ScriptedPolicy(new StubResponse(503)),
        };
        var policy = new RetryAttemptTrackingPolicy(tally);
        var message = NewMessage();

        await policy.ProcessAsync(message, pipeline);
        await policy.ProcessAsync(message, pipeline);

        var sample = tally.Read();
        Assert.Multiple(() =>
        {
            Assert.That(SaturationAwareRetryPolicy.IsShortCircuitResponse(message), Is.True);
            Assert.That(sample.Requests, Is.EqualTo(1), "only the first attempt reached storage");
            Assert.That(sample.ThrottleRetries, Is.EqualTo(1), "the retry itself is still noted, as before");
        });
    }

    [Test]
    public void The_shared_instance_names_no_target()
    {
        Assert.Multiple(() =>
        {
            Assert.That(RetryAttemptTrackingPolicy.Instance.Pressure, Is.Null);
            Assert.That(new RetryAttemptTrackingPolicy().Pressure, Is.Null);
            Assert.That(() => RetryAttemptTrackingPolicy.Instance.Process(NewMessage(), new HttpPipelinePolicy[] { new ScriptedPolicy(new StubResponse(200)) }),
                Throws.Nothing);
        });
    }

    [Test]
    public void The_provider_binds_its_pipeline_to_the_target_the_resolver_names_for_it()
    {
        var account = "s1" + Guid.NewGuid().ToString("N")[..20];
        var named = CreateProvider($"DefaultEndpointsProtocol=https;AccountName={account};AccountKey={AccountKey};EndpointSuffix=core.windows.net");
        var unnamed = CreateProvider(connectionString: null);
        var resolver = new StorageTargetResolver(
            new LatticeOptionsResolver(Substitute.For<IGrainFactory>(), Substitute.For<IOptionsMonitor<LatticeOptions>>()),
            new ServiceCollection().BuildServiceProvider());

        Assert.Multiple(() =>
        {
            Assert.That(named.StoragePressure?.Target, Is.EqualTo(resolver.ResolveWalProvider(named, "wal-a")));
            Assert.That(named.StoragePressure?.Target.Value, Is.EqualTo($"account:{account}.table.core.windows.net"));
            Assert.That(unnamed.StoragePressure, Is.Null, "an account that cannot be named records nothing per target");
        });
    }

    private static AzureTableWalStorageProvider CreateProvider(string? connectionString)
    {
        var services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        return new AzureTableWalStorageProvider(
            Options.Create(new AzureTableWalStorageOptions
            {
                ConnectionString = connectionString,
                Compression = LatticeCompression.None,
            }),
            services.GetRequiredService<Serializer<WalRecord>>());
    }

    private static HttpMessage NewMessage() => new(new StubRequest(), new ResponseClassifier());

    /// <summary>Stamps the next scripted response on each attempt, or throws a scripted transport fault.</summary>
    private sealed class ScriptedPolicy(params Response[] responses) : HttpPipelinePolicy
    {
        private readonly Queue<Response> _responses = new(responses);

        public Exception? Fault { get; init; }

        public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
        {
            if (Fault is not null)
            {
                throw Fault;
            }

            if (_responses.Count > 0)
            {
                message.Response = _responses.Dequeue();
            }
        }

        public override ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
        {
            Process(message, pipeline);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class StubResponse(int status) : Response
    {
        public override int Status => status;
        public override string ReasonPhrase => string.Empty;
        public override Stream? ContentStream { get => null; set { } }
        public override string ClientRequestId { get => string.Empty; set { } }
        public override void Dispose() { }
        protected override bool ContainsHeader(string name) => false;
        protected override IEnumerable<HttpHeader> EnumerateHeaders() => Array.Empty<HttpHeader>();
#pragma warning disable CS8765 // SDK declares non-nullable out; stub returns null when absent.
        protected override bool TryGetHeader(string name, out string? value) { value = null; return false; }
        protected override bool TryGetHeaderValues(string name, out IEnumerable<string>? values) { values = null; return false; }
#pragma warning restore CS8765
    }

    private sealed class StubRequest : Azure.Core.Request
    {
        public override RequestMethod Method { get; set; } = RequestMethod.Post;
        public override RequestContent? Content { get; set; }
        public override string ClientRequestId { get; set; } = string.Empty;
        protected override bool ContainsHeader(string name) => false;
        protected override IEnumerable<HttpHeader> EnumerateHeaders() => Array.Empty<HttpHeader>();
        protected override void AddHeader(string name, string value) { }
        protected override bool RemoveHeader(string name) => false;
#pragma warning disable CS8765 // SDK declares non-nullable out; stub returns null when absent.
        protected override bool TryGetHeader(string name, out string? value) { value = null; return false; }
        protected override bool TryGetHeaderValues(string name, out IEnumerable<string>? values) { values = null; return false; }
#pragma warning restore CS8765
        public override void Dispose() { }
    }
}
