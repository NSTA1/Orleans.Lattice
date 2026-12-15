using System.Security.Cryptography;
using Orleans.Lattice.Explorer.Core.Catalog;
using Orleans.Lattice.Explorer.Core.Session;

namespace Orleans.Lattice.Explorer.Tests.Session;

[TestFixture]
public class UiPreferenceStoreTests
{
    private static readonly TimeSpan Retention = TimeSpan.FromDays(90);

    private static UiPreferenceStore CreateStore(
        IUiPreferenceBackingStore backing,
        MutableTimeProvider? clock = null)
        => new(backing, clock ?? new MutableTimeProvider(), Retention);

    [Test]
    public async Task EnsureLoaded_null_payload_is_discarded_without_losing_valid_siblings()
    {
        var backing = new InMemoryUiPreferenceBackingStore();
        await backing.SetAsync(UiPreferenceStore.BackingKey,
            """{"broken":{"Json":null,"TouchedUnixMs":1704067200000},"valid":{"Json":"42","TouchedUnixMs":1704067200000}}""");
        var store = CreateStore(backing);

        await store.EnsureLoadedAsync();

        Assert.Multiple(() =>
        {
            Assert.That(store.TryGet<int>("broken", out _), Is.False);
            Assert.That(store.GetOrDefault("valid", 0), Is.EqualTo(42));
        });
    }

    [Test]
    public void IsLoaded_BeforeEnsureLoaded_IsFalse()
    {
        var store = CreateStore(new InMemoryUiPreferenceBackingStore());

        Assert.That(store.IsLoaded, Is.False);
    }

    [Test]
    public async Task EnsureLoaded_OverEmptyBacking_SetsLoaded()
    {
        var store = CreateStore(new InMemoryUiPreferenceBackingStore());

        await store.EnsureLoadedAsync();

        Assert.That(store.IsLoaded, Is.True);
    }

    [Test]
    public async Task GetOrDefault_UnknownKey_ReturnsFallback()
    {
        var store = CreateStore(new InMemoryUiPreferenceBackingStore());
        await store.EnsureLoadedAsync();

        Assert.That(store.GetOrDefault("missing", "fallback"), Is.EqualTo("fallback"));
    }

    [Test]
    public async Task SetAsync_ThenGet_ReturnsStoredValue()
    {
        var store = CreateStore(new InMemoryUiPreferenceBackingStore());

        await store.SetAsync("k", "abc");

        Assert.That(store.GetOrDefault("k", string.Empty), Is.EqualTo("abc"));
    }

    [Test]
    public async Task SetAsync_SupportsNonStringValueTypes()
    {
        var store = CreateStore(new InMemoryUiPreferenceBackingStore());

        await store.SetAsync("count", 42);

        Assert.That(store.GetOrDefault("count", 0), Is.EqualTo(42));
    }

    [Test]
    public async Task TryGet_WrongType_ReturnsFalse()
    {
        var store = CreateStore(new InMemoryUiPreferenceBackingStore());
        await store.SetAsync("k", "abc");

        var found = store.TryGet<int>("k", out var value);

        Assert.Multiple(() =>
        {
            Assert.That(found, Is.False);
            Assert.That(value, Is.EqualTo(0));
        });
    }

    [Test]
    public async Task SetAsync_PersistsAcrossStoreInstances()
    {
        var backing = new InMemoryUiPreferenceBackingStore();
        var first = CreateStore(backing);
        await first.SetAsync("k", "durable");

        // A fresh store over the same backing hydrates the prior value.
        var second = CreateStore(backing);
        await second.EnsureLoadedAsync();

        Assert.That(second.GetOrDefault("k", string.Empty), Is.EqualTo("durable"));
    }

    [Test]
    public async Task RemoveAsync_DeletesAndPersists()
    {
        var backing = new InMemoryUiPreferenceBackingStore();
        var store = CreateStore(backing);
        await store.SetAsync("k", "abc");

        await store.RemoveAsync("k");

        var rehydrated = CreateStore(backing);
        await rehydrated.EnsureLoadedAsync();
        Assert.Multiple(() =>
        {
            Assert.That(store.TryGet<string>("k", out _), Is.False);
            Assert.That(rehydrated.TryGet<string>("k", out _), Is.False);
        });
    }

    [Test]
    public async Task EnsureLoaded_PrunesEntriesPastRetention()
    {
        var backing = new InMemoryUiPreferenceBackingStore();
        var clock = new MutableTimeProvider();
        var writer = CreateStore(backing, clock);
        await writer.SetAsync("stale", "old");

        // Advance past the retention window and reload in a fresh store.
        clock.Advance(Retention + TimeSpan.FromDays(1));
        var reader = CreateStore(backing, clock);
        await reader.EnsureLoadedAsync();

        Assert.That(reader.TryGet<string>("stale", out _), Is.False);
    }

    [Test]
    public async Task GarbageCollect_DropsEntriesOfDeadOwnersAndKeepsLiveAndOwnerless()
    {
        var store = CreateStore(new InMemoryUiPreferenceBackingStore());
        await store.SetAsync("a", "1", owner: "tree-a");
        await store.SetAsync("b", "2", owner: "tree-b");
        await store.SetAsync("global", "g");

        await store.GarbageCollectAsync(new[] { "tree-a" });

        Assert.Multiple(() =>
        {
            Assert.That(store.GetOrDefault("a", string.Empty), Is.EqualTo("1"));
            Assert.That(store.TryGet<string>("b", out _), Is.False);
            Assert.That(store.GetOrDefault("global", string.Empty), Is.EqualTo("g"));
        });
    }

    [Test]
    public async Task EnsureLoaded_ToleratesUnreachableBacking()
    {
        var store = CreateStore(new ThrowingBackingStore());

        await store.EnsureLoadedAsync();

        // Stays unloaded so a later call can retry, and reads fall back.
        Assert.Multiple(() =>
        {
            Assert.That(store.IsLoaded, Is.False);
            Assert.That(store.GetOrDefault("k", "fallback"), Is.EqualTo("fallback"));
        });
    }

    [Test]
    public async Task EnsureLoaded_UndecryptableDocument_LoadsEmptyAndAcceptsWrites()
    {
        // Issue #4401: a document the current key ring cannot decrypt is permanent,
        // not a transient prerender fault; the store must load empty rather than
        // stay unloaded for the life of the circuit.
        var backing = new CryptoThrowingBackingStore();
        var store = CreateStore(backing);

        await store.EnsureLoadedAsync();
        await store.SetAsync("k", 7);

        Assert.Multiple(() =>
        {
            Assert.That(store.IsLoaded, Is.True);
            Assert.That(store.GetOrDefault("k", 0), Is.EqualTo(7));
            Assert.That(backing.LastWritten, Is.Not.Null.And.Contains("\"k\""));
        });
    }

    [Test]
    public async Task SetAsync_RoundTripsCatalogItemAcrossInstances()
    {
        var backing = new InMemoryUiPreferenceBackingStore();
        var item = new CatalogItem
        {
            Id = "tree-42",
            Kind = CatalogKind.TagIndexes,
            IndexName = "by-status",
            ShardCount = 4,
        };

        var writer = CreateStore(backing);
        await writer.SetAsync("nav-selected", item);

        var reader = CreateStore(backing);
        await reader.EnsureLoadedAsync();
        var restored = reader.GetOrDefault<CatalogItem?>("nav-selected", null);

        Assert.That(restored, Is.EqualTo(item));
    }

    [Test]
    public async Task ConcurrentHydrationAndWrites_DoNotCorruptStore()
    {
        // Sibling components share one scoped store and hydrate concurrently;
        // the yielding backing forces continuation interleaving so an
        // unsynchronised store would corrupt its dictionaries (the classic
        // ArgumentNullException in Dictionary.FindValue).
        var store = CreateStore(new YieldingBackingStore());

        var tasks = new List<Task>();
        for (var i = 0; i < 64; i++)
        {
            var n = i;
            tasks.Add(Task.Run(async () =>
            {
                await store.EnsureLoadedAsync();
                await store.SetAsync($"k{n % 8}", n, owner: "tree");
            }));
        }

        await Task.WhenAll(tasks);

        Assert.That(store.IsLoaded, Is.True);
        for (var k = 0; k < 8; k++)
        {
            Assert.That(store.TryGet<int>($"k{k}", out _), Is.True);
        }
    }

    [Test]
    public async Task ConcurrentReadsAndWrites_DoNotCorruptDeserializedCache()
    {
        // TryGet is synchronous and ungated, and on a cache miss it fills the
        // deserialized cache. Sibling components restoring preferences on
        // different continuations while another writes used to corrupt that
        // dictionary and kill the circuit before the shell rendered (#6456).
        const int Keys = 256;
        var backing = new InMemoryUiPreferenceBackingStore();
        var seeded = new Dictionary<string, object>();
        for (var k = 0; k < Keys; k++)
        {
            seeded[$"k{k}"] = new { Json = k.ToString(System.Globalization.CultureInfo.InvariantCulture), TouchedUnixMs = DateTimeOffset.UnixEpoch.AddYears(54).ToUnixTimeMilliseconds() };
        }

        await backing.SetAsync(UiPreferenceStore.BackingKey, System.Text.Json.JsonSerializer.Serialize(seeded));
        var store = CreateStore(backing);
        await store.EnsureLoadedAsync();

        var readers = Enumerable.Range(0, Environment.ProcessorCount * 2).Select(r => Task.Run(() =>
        {
            for (var pass = 0; pass < 20; pass++)
            {
                for (var k = 0; k < Keys; k++)
                {
                    var expected = (k + r) % Keys;
                    if (!store.TryGet<int>($"k{expected}", out var value) || value != expected)
                    {
                        throw new InvalidOperationException($"k{expected} read {value}");
                    }
                }
            }
        }));
        var writer = Task.Run(async () =>
        {
            for (var i = 0; i < 200; i++)
            {
                await store.SetAsync($"w{i % 16}", i, owner: null);
                await store.RemoveAsync($"w{(i + 8) % 16}");
            }
        });

        Assert.That(async () => await Task.WhenAll(readers.Append(writer)), Throws.Nothing);
        Assert.That(store.GetOrDefault("k7", -1), Is.EqualTo(7));
    }

    private sealed class MutableTimeProvider : TimeProvider
    {
        private DateTimeOffset _now = DateTimeOffset.UnixEpoch.AddYears(54);

        public void Advance(TimeSpan delta) => _now = _now.Add(delta);

        public override DateTimeOffset GetUtcNow() => _now;
    }

    private sealed class ThrowingBackingStore : IUiPreferenceBackingStore
    {
        public Task<string?> GetAsync(string key, CancellationToken cancellationToken = default)
            => throw new InvalidOperationException("backing unreachable");

        public Task SetAsync(string key, string value, CancellationToken cancellationToken = default)
            => throw new InvalidOperationException("backing unreachable");

        public Task RemoveAsync(string key, CancellationToken cancellationToken = default)
            => throw new InvalidOperationException("backing unreachable");
    }

    // A backing store whose persisted document cannot be decrypted (for example
    // after a Data Protection key-ring rotation), as ProtectedLocalStorage reports it.
    private sealed class CryptoThrowingBackingStore : IUiPreferenceBackingStore
    {
        public string? LastWritten { get; private set; }

        public Task<string?> GetAsync(string key, CancellationToken cancellationToken = default)
            => throw new CryptographicException("The key was not found in the key ring.");

        public Task SetAsync(string key, string value, CancellationToken cancellationToken = default)
        {
            LastWritten = value;
            return Task.CompletedTask;
        }

        public Task RemoveAsync(string key, CancellationToken cancellationToken = default)
        {
            LastWritten = null;
            return Task.CompletedTask;
        }
    }

    // A backing store that yields before delegating, to force the continuations
    // of concurrent store operations to interleave on the thread pool.
    private sealed class YieldingBackingStore : IUiPreferenceBackingStore
    {
        private readonly InMemoryUiPreferenceBackingStore _inner = new();

        public async Task<string?> GetAsync(string key, CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            return await _inner.GetAsync(key, cancellationToken);
        }

        public async Task SetAsync(string key, string value, CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            await _inner.SetAsync(key, value, cancellationToken);
        }

        public async Task RemoveAsync(string key, CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            await _inner.RemoveAsync(key, cancellationToken);
        }
    }
}
