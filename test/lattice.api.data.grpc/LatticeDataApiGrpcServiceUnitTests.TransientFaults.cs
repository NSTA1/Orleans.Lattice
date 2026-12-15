using Grpc.Core;
using Microsoft.Extensions.Logging;
using NSubstitute;
using Orleans.Runtime;

namespace Orleans.Lattice.Api.Data.Grpc.Tests;

/// <summary>Transient cluster faults on the data facade (#5742).</summary>
public sealed partial class LatticeDataApiGrpcServiceUnitTests
{
    [Test]
    public void ReadRange_maps_a_grain_call_timeout_to_deadline_exceeded()
    {
        _api.ReadRangeAsync(Arg.Any<DataRangeRequest>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromException<DataRangePage>(new TimeoutException("Response did not arrive on time for secret-grain")));

        var ex = Assert.ThrowsAsync<RpcException>(
            () => _service.ReadRange(new DataRangeRequest { TreeId = "t" }, Context()));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.StatusCode, Is.EqualTo(StatusCode.DeadlineExceeded));
            Assert.That(ex.Status.Detail, Does.Not.Contain("secret-grain"));
        });
    }

    [Test]
    public void ReadRange_maps_an_unavailable_silo_to_unavailable()
    {
        _api.ReadRangeAsync(Arg.Any<DataRangeRequest>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromException<DataRangePage>(new SiloUnavailableException("secret-silo is dead")));

        var ex = Assert.ThrowsAsync<RpcException>(
            () => _service.ReadRange(new DataRangeRequest { TreeId = "t" }, Context()));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.StatusCode, Is.EqualTo(StatusCode.Unavailable));
            Assert.That(ex.Status.Detail, Does.Not.Contain("secret-silo"));
        });
    }

    [Test]
    public void ReadRange_maps_an_aborted_remote_enumeration_to_unavailable()
    {
        // The cursor grain's remote enumerator was lost to a deactivation mid-read: a
        // transient fault a client clears by reading again, not a server bug.
        _api.ReadRangeAsync(Arg.Any<DataRangeRequest>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromException<DataRangePage>(new EnumerationAbortedException("secret-enumerator was lost")));

        var ex = Assert.ThrowsAsync<RpcException>(
            () => _service.ReadRange(new DataRangeRequest { TreeId = "t" }, Context()));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.StatusCode, Is.EqualTo(StatusCode.Unavailable));
            Assert.That(ex.Status.Detail, Does.Not.Contain("secret-enumerator"));
        });
    }

    [Test]
    public void Set_maps_a_wal_shard_quiesced_for_a_move_to_unavailable()
    {
        // #5800: a WAL shard quiesced for a placement move refuses the append without
        // committing it, and lifts within the move's lease. The client must retry, so the
        // fault is the retryable Unavailable - not the Internal the catch-all reported.
        _api.SetAsync("t", "k", Arg.Any<byte[]>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromException(new LatticeWalQuiescingException("WAL shard secret-tree/0 quiesced for a placement move")));

        var ex = Assert.ThrowsAsync<RpcException>(
            () => _service.Set(new DataSetRequest { TreeId = "t", Key = "k", Value = [1] }, Context()));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.StatusCode, Is.EqualTo(StatusCode.Unavailable));
            Assert.That(ex.Status.Detail, Does.Not.Contain("secret-tree"));
        });
    }

    private static IEnumerable<TestCaseData> TransientWriteRefusals()
    {
        // #6576: each refuses the write without committing it and lifts on its own, so the
        // client must see the retryable Unavailable at Warning - not Internal at Error.
        yield return new TestCaseData(new LatticeWriteFencedException("fenced by secret-saga", "secret-tree", "secret-saga"))
            .SetName("Set_maps_a_cross_cluster_write_fence_to_unavailable_at_warning");
        yield return new TestCaseData(new LatticeTreePurgeSettlingException("secret-tree purge settling", "secret-tree"))
            .SetName("Set_maps_a_settling_purge_to_unavailable_at_warning");
        yield return new TestCaseData(new LatticeShuttingDownException("secret-silo is shutting down"))
            .SetName("Set_maps_a_shutting_down_silo_to_unavailable_at_warning");
    }

    [TestCaseSource(nameof(TransientWriteRefusals))]
    public void Set_maps_a_transient_write_refusal_to_unavailable_at_warning(Exception fault)
    {
        var logger = new RecordingLogger();
        var service = new LatticeDataApiGrpcService(Methods(), _api, _bridge, _tenantBridge, logger);
        _api.SetAsync("t", "k", Arg.Any<byte[]>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromException(fault));

        var ex = Assert.ThrowsAsync<RpcException>(
            () => service.Set(new DataSetRequest { TreeId = "t", Key = "k", Value = [1] }, Context()));

        Assert.Multiple(() =>
        {
            Assert.That(ex!.StatusCode, Is.EqualTo(StatusCode.Unavailable));
            Assert.That(ex.Status.Detail, Does.Contain("Retry"));
            Assert.That(ex.Status.Detail, Does.Not.Contain("secret"));
            Assert.That(logger.Levels, Is.EqualTo(new[] { LogLevel.Warning }));
        });
    }

    private sealed class RecordingLogger : ILogger<LatticeDataApiGrpcService>
    {
        public List<LogLevel> Levels { get; } = [];

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Levels.Add(logLevel);
    }
}