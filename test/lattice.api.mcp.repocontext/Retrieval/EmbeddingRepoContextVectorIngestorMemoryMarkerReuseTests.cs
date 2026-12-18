using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Orleans.Lattice.Api.Mcp.RepoContext.Tests.Harness;
using Orleans.Serialization;

namespace Orleans.Lattice.Api.Mcp.RepoContext.Tests.Retrieval;

/// <summary>
/// Pins issue #6874: the memory arm reuses its last complete embedded-memory-key
/// marker set while the live memory content is unchanged, instead of rescanning the
/// whole marker range on every reconcile, and still rescans and sweeps whenever
/// memory changes and at a bounded liveness cadence otherwise.
/// <para>
/// Scans are counted through <see cref="RepoContextMemoryMarkerScanReporter"/>, which
/// records one outcome per completed range walk, and time is moved with an
/// <see cref="AdvanceableTimeProvider"/> so the liveness bound is asserted without a
/// wall-clock wait.
/// </para>
/// </summary>
/// <remarks>
/// Marked <c>Integration</c>: each test co-hosts a real Orleans silo via
/// <see cref="RepoContextMcpHarness"/>.
/// </remarks>
[TestFixture]
[Category("Integration")]
public sealed class EmbeddingRepoContextVectorIngestorMemoryMarkerReuseTests
{
    private const string RepoId = "acme";

    private static readonly TimeSpan RescanInterval = TimeSpan.FromMinutes(60);

    private CancellationToken Ct => TestContext.CurrentContext.CancellationToken;

    private static EmbeddingRepoContextVectorIngestor Ingestor(
        RepoContextMcpHarness harness, TimeProvider clock)
        => new(
            harness.Services.GetRequiredService<RepoContextVectorWriter>(),
            harness.GrainFactory,
            harness.Services.GetRequiredService<Serializer>(),
            NullLogger<EmbeddingRepoContextVectorIngestor>.Instance,
            new FakeEmbeddingProvider(),
            timeProvider: clock,
            memoryMarkerRescanInterval: RescanInterval);

    private static Task<RepoContextMcpHarness> StartAsync(CancellationToken ct)
        => RepoContextMcpHarness.StartAsync(
            new RepoContextMcpHarnessOptions { Posture = RepoContextMcpAuthPosture.Writer }, ct);

    private static long CompletedScans(RepoContextMcpHarness harness)
    {
        var snapshot = harness.Services.GetRequiredService<RepoContextMemoryMarkerScanReporter>().Snapshot();
        return snapshot.Complete + snapshot.Resumed;
    }

    private static async Task<string> RememberAsync(
        RepoContextMcpHarness harness, string topic, string id, string body, CancellationToken ct)
    {
        await harness.Services.GetRequiredService<RepoContextStore>().RememberAsync(
            RepoId, topic, id, MemoryKind.Note,
            title: "Title", body: body, author: null, provenance: null,
            tags: null, addLinks: null, removeLinks: null, ttlSeconds: null, cancellationToken: ct);
        return RepoContextKeys.Memory(RepoId, topic, id);
    }

    private static async Task<bool> IsEmbeddedAsync(
        RepoContextMcpHarness harness, string memoryKey, CancellationToken ct)
    {
        var members = await harness.Services.GetRequiredService<RepoContextVectorWriter>()
            .LoadEmbeddedMembersAsync(RepoId, ct);
        return members.Contains(VectorCodec.SourceId(memoryKey));
    }

    [Test]
    public async Task An_unchanged_memory_pass_reuses_the_marker_set_instead_of_rescanning()
    {
        await using var harness = await StartAsync(Ct);
        await RememberAsync(harness, "gotchas", "g1", "body one", Ct);
        var ingestor = Ingestor(harness, new AdvanceableTimeProvider());

        await ingestor.IngestMemoryAsync(RepoId, Array.Empty<string>(), Array.Empty<string>(), Ct);
        var scansBefore = CompletedScans(harness);

        var embedded = await ingestor.IngestMemoryAsync(RepoId, Array.Empty<string>(), Array.Empty<string>(), Ct);

        Assert.Multiple(() =>
        {
            Assert.That(embedded, Is.EqualTo(0), "Nothing changed, so nothing is re-embedded.");
            Assert.That(CompletedScans(harness) - scansBefore, Is.EqualTo(0),
                "An unchanged pass reuses the cached marker set rather than walking the whole range again.");
        });
    }

    [Test]
    public async Task A_memory_write_forces_a_rescan_and_embeds_the_new_entry()
    {
        await using var harness = await StartAsync(Ct);
        await RememberAsync(harness, "gotchas", "g1", "body one", Ct);
        var ingestor = Ingestor(harness, new AdvanceableTimeProvider());
        await ingestor.IngestMemoryAsync(RepoId, Array.Empty<string>(), Array.Empty<string>(), Ct);
        var scansBefore = CompletedScans(harness);

        var key = await RememberAsync(harness, "gotchas", "g2", "body two", Ct);
        var embedded = await ingestor.IngestMemoryAsync(RepoId, Array.Empty<string>(), Array.Empty<string>(), Ct);

        var scans = CompletedScans(harness) - scansBefore;
        var isEmbedded = await IsEmbeddedAsync(harness, key, Ct);

        Assert.Multiple(() =>
        {
            Assert.That(scans, Is.EqualTo(1),
                "A changed live memory fingerprint forces a full marker rescan.");
            Assert.That(embedded, Is.EqualTo(1), "The new entry is embedded.");
            Assert.That(isEmbedded, Is.True);
        });
    }

    /// <summary>
    /// The case a stale cached marker would get wrong: an entry forgotten and then
    /// re-captured under the same key between two passes. The store unmarks it on
    /// both writes, but a reused set from before would still list it, so the entry
    /// would never be re-embedded. The changed fingerprint forces a rescan, and the
    /// rescanned set decides.
    /// </summary>
    [Test]
    public async Task A_forgotten_then_recaptured_entry_is_reembedded()
    {
        await using var harness = await StartAsync(Ct);
        var key = await RememberAsync(harness, "todo", "t1", "ORIGINAL", Ct);
        var ingestor = Ingestor(harness, new AdvanceableTimeProvider());
        await ingestor.IngestMemoryAsync(RepoId, Array.Empty<string>(), Array.Empty<string>(), Ct);
        Assert.That(await IsEmbeddedAsync(harness, key, Ct), Is.True, "Precondition: embedded.");

        await harness.Services.GetRequiredService<RepoContextStore>().ForgetAsync(key, lapse: false, lapseSeconds: null, cancellationToken: Ct);
        await RememberAsync(harness, "todo", "t1", "RECAPTURED", Ct);
        var embedded = await ingestor.IngestMemoryAsync(RepoId, Array.Empty<string>(), Array.Empty<string>(), Ct);

        var isEmbedded = await IsEmbeddedAsync(harness, key, Ct);

        Assert.Multiple(() =>
        {
            Assert.That(embedded, Is.EqualTo(1), "The re-captured entry is embedded again.");
            Assert.That(isEmbedded, Is.True);
        });
    }

    /// <summary>
    /// An entry that simply vanishes from the memory tree - a time-to-live expiry,
    /// which no code path observes - must still have its vector swept even though
    /// the previous pass cached the marker set.
    /// </summary>
    [Test]
    public async Task A_vanished_entry_forces_a_rescan_and_its_orphaned_vector_is_swept()
    {
        await using var harness = await StartAsync(Ct);
        await RememberAsync(harness, "todo", "keep", "stays", Ct);
        var doomed = await RememberAsync(harness, "todo", "doomed", "expires", Ct);
        var ingestor = Ingestor(harness, new AdvanceableTimeProvider());
        await ingestor.IngestMemoryAsync(RepoId, Array.Empty<string>(), Array.Empty<string>(), Ct);
        await ingestor.IngestMemoryAsync(RepoId, Array.Empty<string>(), Array.Empty<string>(), Ct);
        Assert.That(await IsEmbeddedAsync(harness, doomed, Ct), Is.True, "Precondition: embedded.");
        var scansBefore = CompletedScans(harness);

        await harness.GrainFactory.GetGrain<ILattice>(RepoContextTrees.Memory).DeleteAsync(doomed, Ct);
        await ingestor.IngestMemoryAsync(RepoId, Array.Empty<string>(), Array.Empty<string>(), Ct);

        var scans = CompletedScans(harness) - scansBefore;
        var isEmbedded = await IsEmbeddedAsync(harness, doomed, Ct);

        Assert.Multiple(() =>
        {
            Assert.That(scans, Is.EqualTo(1),
                "The vanished entry changes the live fingerprint, so the markers are rescanned.");
            Assert.That(isEmbedded, Is.False,
                "and the orphan sweep retires the vector of the entry that no longer exists.");
        });
    }

    [Test]
    public async Task An_unchanged_pass_rescans_once_the_liveness_interval_elapses()
    {
        await using var harness = await StartAsync(Ct);
        await RememberAsync(harness, "gotchas", "g1", "body one", Ct);
        var clock = new AdvanceableTimeProvider();
        var ingestor = Ingestor(harness, clock);
        await ingestor.IngestMemoryAsync(RepoId, Array.Empty<string>(), Array.Empty<string>(), Ct);
        var scansBefore = CompletedScans(harness);

        clock.Advance(RescanInterval - TimeSpan.FromSeconds(1));
        await ingestor.IngestMemoryAsync(RepoId, Array.Empty<string>(), Array.Empty<string>(), Ct);
        var scansInside = CompletedScans(harness) - scansBefore;

        clock.Advance(TimeSpan.FromSeconds(1));
        await ingestor.IngestMemoryAsync(RepoId, Array.Empty<string>(), Array.Empty<string>(), Ct);
        var scansAtBound = CompletedScans(harness) - scansBefore;

        Assert.Multiple(() =>
        {
            Assert.That(scansInside, Is.EqualTo(0), "Inside the interval the cached set is reused.");
            Assert.That(scansAtBound, Is.EqualTo(1),
                "Once the interval elapses an unchanged pass rescans anyway, bounding unobservable drift.");
        });
    }
}
