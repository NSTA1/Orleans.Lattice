using System.Net;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Runtime;
using Orleans.Runtime.Hosting;
using Orleans.Storage;

namespace Orleans.Lattice.Tests.Storage;

/// <summary>
/// Tests for <see cref="StoragePressureGrainStorage"/> (epic #6907, item
/// #6909): every call to the Lattice grain-state provider is timed and recorded
/// against the provider's storage target, the provider's outcome reaches the
/// caller unchanged, and <c>AddLattice</c> installs the decorator over the
/// provider the host registered without breaking what Orleans resolves from it.
/// </summary>
[TestFixture]
public sealed class StoragePressureGrainStorageTests
{
    private static readonly GrainId Grain = GrainId.Create("s1-test", "1");

    private static string UniqueAccount() => "s1-" + Guid.NewGuid().ToString("N") + ".table.core.windows.net";

    [Test]
    public async Task Each_call_is_a_request_against_the_providers_account()
    {
        var inner = new ScriptedStorage(UniqueAccount());
        var storage = new StoragePressureGrainStorage(inner);
        var pending = new TaskCompletionSource();
        inner.Next = Task.CompletedTask;

        await storage.ReadStateAsync("s", Grain, new GrainState<int>());
        inner.Next = pending.Task;
        var write = storage.WriteStateAsync("s", Grain, new GrainState<int>());
        Assert.That(storage.Pressure.Read().Requests, Is.EqualTo(1), "an incomplete call is recorded when it completes");
        pending.SetResult();
        await write;
        inner.Next = Task.CompletedTask;
        await storage.ClearStateAsync("s", Grain, new GrainState<int>());

        var sample = storage.Pressure.Read();
        Assert.Multiple(() =>
        {
            Assert.That(storage.Pressure.Target.Value, Is.EqualTo("account:" + inner.StorageAccountIdentity));
            Assert.That(sample.Requests, Is.EqualTo(3));
            Assert.That(sample.Failures(StorageCallKind.Request), Is.Zero);
            Assert.That(inner.Calls, Is.EqualTo(new[] { "read", "write", "clear" }));
        });
    }

    [Test]
    public void A_storage_fault_is_a_failure_but_an_etag_conflict_is_not()
    {
        var inner = new ScriptedStorage(UniqueAccount());
        var storage = new StoragePressureGrainStorage(inner);
        var fault = new IOException("storage unavailable");
        var conflict = new InconsistentStateException("etag mismatch");

        inner.Next = Task.FromException(fault);
        var thrown = Assert.ThrowsAsync<IOException>(() => storage.WriteStateAsync("s", Grain, new GrainState<int>()));
        var pending = new TaskCompletionSource();
        inner.Next = pending.Task;
        var awaited = storage.WriteStateAsync("s", Grain, new GrainState<int>());
        pending.SetException(fault);
        Assert.ThrowsAsync<IOException>(() => awaited);
        inner.Next = Task.FromException(conflict);
        var rejected = Assert.ThrowsAsync<InconsistentStateException>(() => storage.WriteStateAsync("s", Grain, new GrainState<int>()));

        var sample = storage.Pressure.Read();
        Assert.Multiple(() =>
        {
            Assert.That(thrown, Is.SameAs(fault), "the provider's exception reaches the caller unchanged");
            Assert.That(rejected, Is.SameAs(conflict));
            Assert.That(sample.Requests, Is.EqualTo(3));
            Assert.That(sample.Failures(StorageCallKind.Request), Is.EqualTo(2));
        });
    }

    [Test]
    public void A_provider_that_cannot_name_its_account_is_keyed_by_the_lattice_storage_name()
    {
        var storage = new StoragePressureGrainStorage(Substitute.For<IGrainStorage>());

        Assert.That(storage.Pressure.Target, Is.EqualTo(StorageTargetKey.ForGrainStorage(LatticeOptions.StorageProviderName)));
        Assert.That(() => new StoragePressureGrainStorage(null!), Throws.ArgumentNullException);
    }

    [Test]
    public void It_forwards_identity_lifecycle_and_exception_decoding()
    {
        var inner = new ScriptedStorage(UniqueAccount());
        var storage = new StoragePressureGrainStorage(inner);
        var lifecycle = Substitute.For<ISiloLifecycle>();
        var bare = new StoragePressureGrainStorage(Substitute.For<IGrainStorage>());

        storage.Participate(lifecycle);
        bare.Participate(lifecycle);
        var decoded = storage.DecodeException(new IOException(), out var status, out var restStatus);
        var undecoded = bare.DecodeException(new IOException(), out var bareStatus, out var bareRestStatus);

        Assert.Multiple(() =>
        {
            Assert.That(((IStorageAccountIdentity)storage).StorageAccountIdentity, Is.EqualTo(inner.StorageAccountIdentity));
            Assert.That(((IStorageAccountIdentity)bare).StorageAccountIdentity, Is.Null);
            Assert.That(inner.Participated, Is.SameAs(lifecycle));
            Assert.That(decoded, Is.True);
            Assert.That(status, Is.EqualTo(HttpStatusCode.ServiceUnavailable));
            Assert.That(restStatus, Is.EqualTo("ServerBusy"));
            Assert.That(undecoded, Is.False);
            Assert.That(bareStatus, Is.EqualTo(default(HttpStatusCode)));
            Assert.That(bareRestStatus, Is.Empty);
        });
    }

    [Test]
    public void AddLattice_decorates_the_provider_the_host_registered_and_orleans_still_resolves_its_participant()
    {
        var inner = new ScriptedStorage(UniqueAccount());
        var services = new ServiceCollection();
        var builder = Substitute.For<ISiloBuilder>();
        builder.Services.Returns(services);

        builder.AddLattice((silo, name) => silo.Services.AddGrainStorage(name, (_, _) => inner));
        using var provider = services.BuildServiceProvider();

        var resolved = provider.GetRequiredKeyedService<IGrainStorage>(LatticeOptions.StorageProviderName);
        var participants = services
            .Where(d => !d.IsKeyedService && d.ServiceType == typeof(ILifecycleParticipant<ISiloLifecycle>) && d.ImplementationFactory is not null)
            .Select(d => TryCreate(d, provider))
            .OfType<StoragePressureGrainStorage>()
            .ToList();

        Assert.Multiple(() =>
        {
            Assert.That(resolved, Is.InstanceOf<StoragePressureGrainStorage>());
            Assert.That(((StoragePressureGrainStorage)resolved).Inner, Is.SameAs(inner));
            Assert.That(participants, Has.Count.EqualTo(1),
                "Orleans registers the provider's lifecycle participant by casting the keyed storage; it must resolve to the decorator");
            Assert.That(StoragePressureGrainStorage.Decorate(services), Is.False, "a decorated registration is not decorated again");
            Assert.That(
                services.Count(d => d.IsKeyedService && Equals(d.ServiceKey, LatticeOptions.StorageProviderName) && d.ServiceType == typeof(IGrainStorage)),
                Is.EqualTo(1));
        });
    }

    [Test]
    public void The_grain_state_target_reads_the_same_account_through_the_decorator()
    {
        var inner = new ScriptedStorage(UniqueAccount());
        var services = new ServiceCollection();
        services.AddKeyedSingleton<IGrainStorage>(LatticeOptions.StorageProviderName, inner);

        Assert.That(StoragePressureGrainStorage.Decorate(services), Is.True, "an instance registration is decorated too");
        using var provider = services.BuildServiceProvider();
        var decorator = (StoragePressureGrainStorage)provider.GetRequiredKeyedService<IGrainStorage>(LatticeOptions.StorageProviderName);

        Assert.Multiple(() =>
        {
            Assert.That(decorator.Inner, Is.SameAs(inner));
            Assert.That(StorageTargetResolver.IdentifyGrainStorage(decorator), Is.EqualTo(decorator.Pressure.Target));
            Assert.That(StoragePressureGrainStorage.Decorate(new ServiceCollection()), Is.False, "nothing to decorate");
            Assert.That(() => StoragePressureGrainStorage.Decorate(null!), Throws.ArgumentNullException);
        });
    }

    private static object? TryCreate(ServiceDescriptor descriptor, IServiceProvider provider)
    {
        try
        {
            return descriptor.ImplementationFactory!(provider);
        }
        catch (Exception)
        {
            // A participant this bare collection cannot build; not the one under test.
            return null;
        }
    }

    /// <summary>A grain storage that names an account, takes part in the silo lifecycle and decodes faults.</summary>
    private sealed class ScriptedStorage(string account)
        : IGrainStorage, ILifecycleParticipant<ISiloLifecycle>, IStorageAccountIdentity, IRestExceptionDecoder
    {
        public Task Next { get; set; } = Task.CompletedTask;

        public List<string> Calls { get; } = [];

        public ISiloLifecycle? Participated { get; private set; }

        public string? StorageAccountIdentity => account;

        public Task ReadStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => Call("read");

        public Task WriteStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => Call("write");

        public Task ClearStateAsync<T>(string stateName, GrainId grainId, IGrainState<T> grainState) => Call("clear");

        public void Participate(ISiloLifecycle lifecycle) => Participated = lifecycle;

        public bool DecodeException(Exception exception, out HttpStatusCode httpStatusCode, out string restStatus, bool getExtendedErrors = false)
        {
            httpStatusCode = HttpStatusCode.ServiceUnavailable;
            restStatus = "ServerBusy";
            return true;
        }

        private Task Call(string name)
        {
            Calls.Add(name);
            return Next;
        }
    }
}
