using Azure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Primitives;
using Orleans.Serialization;

namespace Orleans.Lattice.Storage.AzureTable.Tests;

/// <summary>
/// Issue #6863: the Azure Table provider classifies the append faults a WAL shard
/// surfaces as <see cref="LatticeSaturationSource.WalStorageFault"/>: its transient
/// storage faults and its own retryable refusals, but never a permanent fault or a
/// cancellation the caller asked for.
/// </summary>
[TestFixture]
public class AzureTableWalStorageProviderTransientAppendFaultTests
{
    private ServiceProvider _services = null!;
    private AzureTableWalStorageProvider _sut = null!;

    [OneTimeSetUp]
    public void OneTimeSetUp()
    {
        _services = new ServiceCollection().AddSerializer().BuildServiceProvider();
        _sut = new AzureTableWalStorageProvider(
            Options.Create(new AzureTableWalStorageOptions
            {
                ConnectionString = "UseDevelopmentStorage=true",
                TableName = "Ttaf" + Guid.NewGuid().ToString("N"),
                Compression = LatticeCompression.None,
            }),
            _services.GetRequiredService<Serializer<WalRecord>>());
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        await _sut.DisposeAsync();
        await _services.DisposeAsync();
    }

    [Test]
    public void IsTransientAppendFault_classifies_transient_storage_faults_and_own_refusals_as_transient()
    {
        Assert.Multiple(() =>
        {
            Assert.That(_sut.IsTransientAppendFault(new RequestFailedException(500, "timed out", "OperationTimedOut", null)), Is.True);
            Assert.That(_sut.IsTransientAppendFault(new RequestFailedException(503, "busy", "ServerBusy", null)), Is.True);
            Assert.That(_sut.IsTransientAppendFault(new TimeoutException("Phase-2 commit for partition 'p' was refused (issue #5810).")), Is.True);
            Assert.That(_sut.IsTransientAppendFault(new HttpRequestException("connection reset")), Is.True);
        });
    }

    [Test]
    public void IsTransientAppendFault_rejects_permanent_faults_and_caller_cancellation()
    {
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();

        Assert.Multiple(() =>
        {
            Assert.That(_sut.IsTransientAppendFault(new RequestFailedException(400, "too large", "EntityTooLarge", null)), Is.False);
            Assert.That(_sut.IsTransientAppendFault(new RequestFailedException(403, "denied", "AuthorizationFailure", null)), Is.False);
            Assert.That(_sut.IsTransientAppendFault(new OperationCanceledException(cancelled.Token)), Is.False);
            Assert.That(() => _sut.IsTransientAppendFault(null!), Throws.ArgumentNullException);
        });
    }
}
