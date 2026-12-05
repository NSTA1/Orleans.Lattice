using System.Linq;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Schema.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Schema.Tests;

/// <summary>
/// Unit tests for <see cref="LatticeSchemaRemediationGrain"/>: the durable
/// shadow-build-and-cutover coordinator. Cover the dry-run abort gate (no cutover,
/// original untouched), the successful build -> cutover -> alias repoint -> policy
/// install path, the build-time abort discarding the partial destination,
/// idempotent same-parameter resume, different-parameter rejection while in flight,
/// durable-state resumption after a simulated reactivation, and rollback on a
/// <c>WriteStateAsync</c> failure. All phases are driven synchronously - no timing
/// or ordering dependence.
/// </summary>
public partial class LatticeSchemaRemediationGrainTests
{
    private const string TreeId = "orders";

    private static byte[] Utf8(string s) => Encoding.UTF8.GetBytes(s);

    private static async IAsyncEnumerable<KeyValuePair<string, byte[]>> Entries(
        params (string Key, string Value)[] items)
    {
        foreach (var (key, value) in items)
        {
            yield return new KeyValuePair<string, byte[]>(key, Utf8(value));
        }

        await Task.CompletedTask;
    }

    private static async IAsyncEnumerable<KeyValuePair<string, byte[]>> EntriesBytes(
        params (string Key, byte[] Value)[] items)
    {
        foreach (var (key, value) in items)
        {
            yield return new KeyValuePair<string, byte[]>(key, value);
        }

        await Task.CompletedTask;
    }

    private static async IAsyncEnumerable<KeyValuePair<string, byte[]>> Bounded(
        IAsyncEnumerable<KeyValuePair<string, byte[]>> entries, string? startInclusive, string? endExclusive)
    {
        await foreach (var entry in entries)
        {
            if ((startInclusive is null || string.CompareOrdinal(entry.Key, startInclusive) >= 0)
                && (endExclusive is null || string.CompareOrdinal(entry.Key, endExclusive) < 0))
            {
                yield return entry;
            }
        }
    }

    internal static async IAsyncEnumerable<string> KeysOf(IAsyncEnumerable<KeyValuePair<string, byte[]>> entries)
    {
        await foreach (var entry in entries)
        {
            yield return entry.Key;
        }
    }

    /// <summary>
    /// Serves each batched destination write as one point write per entry, in order, so
    /// a test asserts the values the build wrote, and fails a key's write, per key. A
    /// point write that throws fails the batch at that entry, with the entries before it
    /// written, as a partly applied batch does (issue #5802).
    /// </summary>
    internal static void ForwardBatchesToPointWrites(ILattice destination)
    {
        destination.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<CancellationToken>())
            .Returns(async ci =>
            {
                var cancellationToken = ci.ArgAt<CancellationToken>(1);
                foreach (var entry in ci.ArgAt<List<KeyValuePair<string, byte[]>>>(0))
                {
                    await destination.SetAsync(entry.Key, entry.Value, cancellationToken);
                }
            });
    }

    private sealed class Harness
    {
        public required LatticeSchemaRemediationGrain Grain { get; init; }
        public required ILattice Source { get; init; }
        public required ILattice Destination { get; init; }
        public required ILatticeRegistry Registry { get; init; }
        public required ILatticeSchemaPolicyStore PolicyStore { get; init; }
        public required ILatticeSchemaPolicyProvider PolicyProvider { get; init; }
        public required ILatticeSchemaRegistry SchemaRegistry { get; init; }
        public required FakePersistentState<SchemaRemediationState> State { get; init; }
        public IGrainFactory GrainFactory { get; init; } = null!;
    }

    private static Harness CreateGrain(
        (string Key, string Value)[] sourceEntries,
        SchemaRemediationState? seedState = null,
        ILatticeSchemaRegistry? schemaRegistry = null,
        LatticeSchemaPolicy? existingPolicy = null) =>
        CreateGrainCore(() => Entries(sourceEntries), seedState, schemaRegistry, existingPolicy);

    private static Harness CreateGrainBytes(
        (string Key, byte[] Value)[] sourceEntries,
        SchemaRemediationState? seedState = null,
        ILatticeSchemaRegistry? schemaRegistry = null,
        LatticeSchemaPolicy? existingPolicy = null) =>
        CreateGrainCore(() => EntriesBytes(sourceEntries), seedState, schemaRegistry, existingPolicy);

    /// <summary>The values a point read returns for <paramref name="keys"/>, from <paramref name="entries"/>.</summary>
    internal static async Task<Dictionary<string, byte[]>> PointReadsAsync(
        IAsyncEnumerable<KeyValuePair<string, byte[]>> entries, List<string> keys)
    {
        var wanted = new HashSet<string>(keys, StringComparer.Ordinal);
        var values = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        await foreach (var entry in entries)
        {
            if (wanted.Contains(entry.Key)) values[entry.Key] = entry.Value;
            if (values.Count == wanted.Count) break;
        }

        return values;
    }

    /// <summary>
    /// A stored-form reader serving each key's value from <paramref name="entriesFactory"/>
    /// verbatim (envelope intact), as a schema-version migration point-reads it (#5208).
    /// </summary>
    internal static IReplicationApplyGrain StoredReader(Func<IAsyncEnumerable<KeyValuePair<string, byte[]>>> entriesFactory)
    {
        var reader = Substitute.For<IReplicationApplyGrain>();
        reader.ReadStoredWithVersionAsync(Arg.Any<string>()).Returns(async ci =>
        {
            var key = ci.ArgAt<string>(0);
            var values = await PointReadsAsync(entriesFactory(), [key]);
            return new VersionedValue { Value = values.GetValueOrDefault(key) };
        });
        return reader;
    }

    private static Harness CreateGrainCore(
        Func<IAsyncEnumerable<KeyValuePair<string, byte[]>>> entriesFactory,
        SchemaRemediationState? seedState,
        ILatticeSchemaRegistry? schemaRegistry,
        LatticeSchemaPolicy? existingPolicy,
        IServiceProvider? activationServices = null,
        ILatticeValueDecoder? valueDecoder = null)
    {
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("remediation", TreeId));
        if (activationServices is not null) context.ActivationServices.Returns(activationServices);

        var source = Substitute.For<ILattice>();
        // Honour the scan bounds, so a slice that resumes after a cursor sees only
        // the entries after it, exactly as the real tree serves them.
        source.EntriesAsync(
                Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<bool>(), Arg.Any<bool?>(), Arg.Any<CancellationToken>())
            .Returns(ci => Bounded(entriesFactory(), ci.ArgAt<string?>(0), ci.ArgAt<string?>(1)));
        // A schema-version migration scans keys only (#5208), from the same entries.
        source.KeysAsync(
                Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<bool>(), Arg.Any<bool?>(), Arg.Any<CancellationToken>())
            .Returns(ci => KeysOf(Bounded(entriesFactory(), ci.ArgAt<string?>(0), ci.ArgAt<string?>(1))));
        // A slice takes each scanned key's value from a point read (#4361), served
        // here from the same entries.
        source.GetManyAsync(Arg.Any<List<string>>(), Arg.Any<CancellationToken>())
            .Returns(ci => PointReadsAsync(entriesFactory(), ci.ArgAt<List<string>>(0)));
        // Source routing for cutover: a single-shard identity map on the physical
        // tree that equals the (never-aliased) logical tree id.
        source.GetRoutingAsync(true).Returns(new ValueTask<RoutingInfo>(
            new RoutingInfo(TreeId, new ShardMap { Slots = new[] { 0 } })));

        var destination = Substitute.For<ILattice>();
        ForwardBatchesToPointWrites(destination);
        // The destination's own routing, which the cutover carries onto the
        // logical entry (#4250).
        destination.GetRoutingAsync(true).Returns(new ValueTask<RoutingInfo>(
            new RoutingInfo(TreeId + "/remediated/", new ShardMap { Slots = new[] { 0 } })));

        var registry = Substitute.For<ILatticeRegistry>();
        registry.GetEntriesAsync(Arg.Any<IReadOnlyList<string>>()).Returns(async call =>
        {
            var rows = new Dictionary<string, TreeRegistryEntry>(StringComparer.Ordinal);
            foreach (var id in call.Arg<IReadOnlyList<string>>())
            {
                if (await registry.GetEntryAsync(id) is { } row) rows[id] = row;
            }

            return rows;
        });
        // A never-aliased source tree resolves its physical id to its own name.
        registry.ResolveAsync(TreeId).Returns(TreeId);
        registry.GetEntryAsync(TreeId).Returns(new TreeRegistryEntry { PhysicalTreeId = TreeId });

        var shard = Substitute.For<IShardRootGrain>();

        var grainFactory = Substitute.For<IGrainFactory>();
        grainFactory.GetGrain<ILattice>(TreeId).Returns(source);
        grainFactory.GetGrain<ILattice>(
            Arg.Is<string>(s => s != null && s.StartsWith(TreeId + "/remediated/", StringComparison.Ordinal)))
            .Returns(destination);
        grainFactory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        grainFactory.GetGrain<IShardRootGrain>(Arg.Any<string>()).Returns(shard);
        var storedReader = StoredReader(entriesFactory);
        grainFactory.GetGrain<IReplicationApplyGrain>(TreeId).Returns(storedReader);

        var policyStore = Substitute.For<ILatticeSchemaPolicyStore>();
        policyStore.GetPolicyAsync(TreeId, Arg.Any<CancellationToken>()).Returns(existingPolicy);
        var policyProvider = Substitute.For<ILatticeSchemaPolicyProvider>();

        var state = new FakePersistentState<SchemaRemediationState>();
        if (seedState is not null)
        {
            state.State = seedState;
        }

        var options = Options.Create(new LatticeSchemaEnforcementOptions());

        var grain = new LatticeSchemaRemediationGrain(
            context,
            grainFactory,
            options,
            NullLogger<LatticeSchemaRemediationGrain>.Instance,
            state,
            policyStore,
            policyProvider,
            schemaRegistry,
            valueDecoder: valueDecoder);

        return new Harness
        {
            Grain = grain,
            Source = source,
            Destination = destination,
            Registry = registry,
            PolicyStore = policyStore,
            PolicyProvider = policyProvider,
            SchemaRegistry = schemaRegistry ?? Substitute.For<ILatticeSchemaRegistry>(),
            State = state,
            GrainFactory = grainFactory,
        };
    }

    private static LatticeSchemaPolicy JsonPolicy() => new(new[] { LatticeSchemaRule.Json() });

    private static LatticeSchemaPolicy MaxLenPolicy(int max) => new(new[] { LatticeSchemaRule.MaxLength(max) });

    // ---- Schema-version-migration helpers -------------------------------------

    private const uint MigSchemaId = 7;

    private static byte[] Env(uint version, string body) =>
        LatticeSchemaEnvelope.Encode(MigSchemaId, version, Utf8(body));

    private static uint VersionOf(byte[] value)
    {
        LatticeSchemaEnvelope.TryReadHeader(value, out _, out var version);
        return version;
    }

    /// <summary>
    /// A registry whose upcaster applies <paramref name="bodyMap"/> (identity when
    /// null) for any forward hop and throws <see cref="NotSupportedException"/> on a
    /// downcast (target version not strictly greater than the stored version),
    /// mirroring the real registry's abort contract.
    /// </summary>
    private static ILatticeSchemaRegistry MigratingRegistry(Func<byte[], byte[]>? bodyMap = null)
    {
        var registry = Substitute.For<ILatticeSchemaRegistry>();
        registry.Upcast(MigSchemaId, Arg.Any<uint>(), Arg.Any<uint>(), Arg.Any<byte[]>())
            .Returns(ci =>
            {
                var from = (uint)ci[1];
                var to = (uint)ci[2];
                var body = (byte[])ci[3];
                if (to <= from)
                {
                    throw new NotSupportedException($"No downcast from v{from} to v{to}.");
                }

                return bodyMap is null ? body : bodyMap(body);
            });
        return registry;
    }

    /// <summary>A registry with no registered hop: every upcast throws.</summary>
    private static ILatticeSchemaRegistry NoHopRegistry()
    {
        var registry = Substitute.For<ILatticeSchemaRegistry>();
        registry.Upcast(Arg.Any<uint>(), Arg.Any<uint>(), Arg.Any<uint>(), Arg.Any<byte[]>())
            .Returns<byte[]>(_ => throw new NotSupportedException("No registered upcaster."));
        return registry;
    }

    [Test]
    public async Task StartVersionMigrationAsync_restamps_mixed_versions_to_target_and_cuts_over()
    {
        var registry = MigratingRegistry();
        var h = CreateGrainBytes(
            new[]
            {
                ("k1", Env(1, "{\"a\":1}")),
                ("k2", Env(2, "{\"b\":2}")), // already at target: idempotent pass-through
            },
            schemaRegistry: registry);

        var report = await h.Grain.StartVersionMigrationAsync(MigSchemaId, 2);

        Assert.That(report.Succeeded, Is.True);
        Assert.That(report.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Completed));
        Assert.That(report.ScannedCount, Is.EqualTo(2));

        // Both destination values are stamped at the target version.
        await h.Destination.Received(1).SetAsync("k1", Arg.Is<byte[]>(v => VersionOf(v) == 2));
        await h.Destination.Received(1).SetAsync("k2", Arg.Is<byte[]>(v => VersionOf(v) == 2));

        // Only the below-target value needed an upcast hop; the at-target value passed through.
        registry.Received().Upcast(MigSchemaId, 1, 2, Arg.Any<byte[]>());
        registry.DidNotReceive().Upcast(MigSchemaId, 2, 2, Arg.Any<byte[]>());

        // Alias repointed; no policy installed (pure version migration, unenforced tree).
        await h.Registry.Received(1).SwapAliasAsync(TreeId, report.DestinationTreeId!, Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
        await h.PolicyStore.DidNotReceive().SetPolicyAsync(
            Arg.Any<string>(), Arg.Any<LatticeSchemaPolicy>(), Arg.Any<CancellationToken>());
        Assert.That(h.State.State.LastCompletedMigrationVersion, Is.EqualTo(2u));
    }

    [Test]
    public async Task StartVersionMigrationAsync_legacy_unstamped_value_is_stamped_at_target()
    {
        var registry = MigratingRegistry();
        var h = CreateGrainBytes(new[] { ("k1", Utf8("{\"a\":1}")) }, schemaRegistry: registry);

        var report = await h.Grain.StartVersionMigrationAsync(MigSchemaId, 2);

        Assert.That(report.Succeeded, Is.True);
        await h.Destination.Received(1).SetAsync(
            "k1",
            Arg.Is<byte[]>(v => VersionOf(v) == 2
                && LatticeSchemaEnvelope.StripToBody(v).SequenceEqual(Utf8("{\"a\":1}"))));

        // A legacy un-stamped value is stamped, never upcast.
        registry.DidNotReceive().Upcast(Arg.Any<uint>(), Arg.Any<uint>(), Arg.Any<uint>(), Arg.Any<byte[]>());
    }

    [Test]
    public async Task StartVersionMigrationAsync_un_upcastable_value_aborts_and_leaves_tree_untouched()
    {
        var registry = NoHopRegistry();
        var h = CreateGrainBytes(new[] { ("k1", Env(1, "{\"a\":1}")) }, schemaRegistry: registry);

        var report = await h.Grain.StartVersionMigrationAsync(MigSchemaId, 2);

        Assert.That(report.Succeeded, Is.False);
        Assert.That(report.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Aborted));
        Assert.That(report.OffendingKey, Is.EqualTo("k1"));

        // No cutover, no policy install: the original tree is byte-for-byte untouched.
        await h.Registry.DidNotReceive().SwapAliasAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
        await h.PolicyStore.DidNotReceive().SetPolicyAsync(
            Arg.Any<string>(), Arg.Any<LatticeSchemaPolicy>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task StartVersionMigrationAsync_value_newer_than_target_aborts()
    {
        var registry = MigratingRegistry();
        var h = CreateGrainBytes(new[] { ("k1", Env(3, "{\"a\":1}")) }, schemaRegistry: registry);

        var report = await h.Grain.StartVersionMigrationAsync(MigSchemaId, 2);

        Assert.That(report.Succeeded, Is.False);
        Assert.That(report.OffendingKey, Is.EqualTo("k1"));
        await h.Registry.DidNotReceive().SwapAliasAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
    }

    [Test]
    public async Task StartAsync_with_an_active_decoder_reads_the_stored_form_and_aborts_on_an_undecodable_value()
    {
        // The client-facing entry scan and GetManyAsync run the read-path decoder,
        // which throws on a value it cannot upcast before the per-value abort can run
        // (#5252). A transform remediation over a tree the decoder is active for must
        // read the stored form and decode each value itself.
        var decoder = Substitute.For<ILatticeValueDecoder>();
        decoder.IsActive(TreeId).Returns(true);
        decoder.DecodeAsync(TreeId, Arg.Any<byte[]>(), Arg.Any<CancellationToken>()).Returns(ci =>
        {
            var value = ci.ArgAt<byte[]>(1);
            return LatticeSchemaEnvelope.IsEnveloped(value)
                ? throw new NotSupportedException("No upcaster registered.")
                : new ValueTask<byte[]>(value);
        });
        var h = CreateGrainCore(
            () => EntriesBytes(("k0", Utf8("{\"a\":0}")), ("k1", Env(1, "{\"a\":1}"))),
            seedState: null,
            schemaRegistry: null,
            existingPolicy: null,
            valueDecoder: decoder);

        var report = await h.Grain.StartAsync(LatticeValueTransform.Passthrough(), JsonPolicy());

        Assert.Multiple(() =>
        {
            Assert.That(report.DidAbort, Is.True);
            Assert.That(report.OffendingKey, Is.EqualTo("k1"));
            Assert.That(h.State.State.InProgress, Is.False);
        });
        await h.Source.DidNotReceive().GetManyAsync(Arg.Any<List<string>>(), Arg.Any<CancellationToken>());
        _ = h.Source.DidNotReceive().EntriesAsync(
            Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<bool>(), Arg.Any<bool?>(), Arg.Any<CancellationToken>());
        await h.Registry.DidNotReceive().SwapAliasAsync(
            Arg.Any<string>(), Arg.Any<string>(), Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
    }

    [Test]
    public async Task StartVersionMigrationAsync_reads_the_stored_form_never_the_decoding_client_read()
    {
        // The client-facing entry scan and GetManyAsync strip the envelope and
        // upcast to the tree's target, throwing on a value they cannot upcast before
        // the per-value abort can run (#5208). A migration must read the stored form.
        var h = CreateGrainBytes(new[] { ("k1", Env(1, "{\"a\":1}")) }, schemaRegistry: NoHopRegistry());

        var report = await h.Grain.StartVersionMigrationAsync(MigSchemaId, 2);

        Assert.That(report.DidAbort, Is.True);
        await h.Source.DidNotReceive().GetManyAsync(Arg.Any<List<string>>(), Arg.Any<CancellationToken>());
        _ = h.Source.DidNotReceive().EntriesAsync(
            Arg.Any<string?>(), Arg.Any<string?>(), Arg.Any<bool>(), Arg.Any<bool?>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task StartVersionMigrationAsync_with_policy_validates_post_upcast_body_and_cuts_over()
    {
        // The upcast maps the v1 body to compact JSON that satisfies the tree's
        // existing JSON policy; the build validates the plain upcast body, not the
        // binary envelope, and does not reinstall the policy.
        var registry = MigratingRegistry(_ => Utf8("{\"v\":2}"));
        var h = CreateGrainBytes(
            new[] { ("k1", Env(1, "{\"a\":1}")) },
            schemaRegistry: registry,
            existingPolicy: JsonPolicy());

        var report = await h.Grain.StartVersionMigrationAsync(MigSchemaId, 2);

        Assert.That(report.Succeeded, Is.True);
        await h.Destination.Received(1).SetAsync(
            "k1",
            Arg.Is<byte[]>(v => VersionOf(v) == 2
                && LatticeSchemaEnvelope.StripToBody(v).SequenceEqual(Utf8("{\"v\":2}"))));
        await h.PolicyStore.DidNotReceive().SetPolicyAsync(
            Arg.Any<string>(), Arg.Any<LatticeSchemaPolicy>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task StartVersionMigrationAsync_with_policy_aborts_when_post_upcast_body_violates()
    {
        // The upcast produces a body that exceeds the tree's MaxLength(3) policy; the
        // build validates the plain upcast body, aborts, and leaves the tree untouched.
        var registry = MigratingRegistry(_ => Utf8("way-too-long"));
        var h = CreateGrainBytes(
            new[] { ("k1", Env(1, "{}")) },
            schemaRegistry: registry,
            existingPolicy: MaxLenPolicy(3));

        var report = await h.Grain.StartVersionMigrationAsync(MigSchemaId, 2);

        Assert.That(report.Succeeded, Is.False);
        Assert.That(report.OffendingKey, Is.EqualTo("k1"));
        await h.Registry.DidNotReceive().SwapAliasAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
    }

    [Test]
    public async Task StartVersionMigrationAsync_is_noop_when_already_fully_migrated()
    {
        var registry = MigratingRegistry();
        var h = CreateGrainBytes(new[] { ("k1", Env(1, "{\"a\":1}")) }, schemaRegistry: registry);

        var first = await h.Grain.StartVersionMigrationAsync(MigSchemaId, 2);
        Assert.That(first.Succeeded, Is.True);

        var second = await h.Grain.StartVersionMigrationAsync(MigSchemaId, 2);
        Assert.That(second.Succeeded, Is.True);

        // The second call short-circuited: exactly one cutover across both calls.
        await h.Registry.Received(1).SwapAliasAsync(TreeId, Arg.Any<string>(), Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
    }

    [Test]
    public async Task StartVersionMigrationAsync_resumes_in_flight_migration_and_cuts_over()
    {
        // Durable state says a version migration is in flight at the Build phase; a
        // fresh grain over that state must resume and cut over identically.
        var seed = new SchemaRemediationState
        {
            InProgress = true,
            Phase = LatticeSchemaRemediationPhase.Build,
            OperationId = "opm",
            DestinationTreeId = TreeId + "/remediated/opm",
            SourcePhysicalTreeId = TreeId,
            Mode = SchemaRemediationMode.SchemaVersionMigration,
            MigrationSchemaId = MigSchemaId,
            MigrationTargetVersion = 2,
        };
        var registry = MigratingRegistry();
        var h = CreateGrainBytes(
            new[] { ("k1", Env(1, "{\"a\":1}")) }, seedState: seed, schemaRegistry: registry);

        var report = await h.Grain.StartVersionMigrationAsync(MigSchemaId, 2);

        Assert.That(report.Succeeded, Is.True);
        Assert.That(report.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Completed));
        await h.Destination.Received(1).SetAsync("k1", Arg.Is<byte[]>(v => VersionOf(v) == 2));
        await h.Registry.Received(1).SwapAliasAsync(TreeId, seed.DestinationTreeId!, Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
    }

    [Test]
    public void StartVersionMigrationAsync_different_target_while_in_flight_throws()
    {
        var seed = new SchemaRemediationState
        {
            InProgress = true,
            Phase = LatticeSchemaRemediationPhase.Build,
            OperationId = "opm",
            DestinationTreeId = TreeId + "/remediated/opm",
            SourcePhysicalTreeId = TreeId,
            Mode = SchemaRemediationMode.SchemaVersionMigration,
            MigrationSchemaId = MigSchemaId,
            MigrationTargetVersion = 2,
        };
        var registry = MigratingRegistry();
        var h = CreateGrainBytes(
            new[] { ("k1", Env(1, "{\"a\":1}")) }, seedState: seed, schemaRegistry: registry);

        Assert.That(
            async () => await h.Grain.StartVersionMigrationAsync(MigSchemaId, 3),
            Throws.InstanceOf<InvalidOperationException>());
    }

    [Test]
    public void StartVersionMigrationAsync_without_registry_throws()
    {
        var h = CreateGrainBytes(new[] { ("k1", Env(1, "{\"a\":1}")) }, schemaRegistry: null);

        Assert.That(
            async () => await h.Grain.StartVersionMigrationAsync(MigSchemaId, 2),
            Throws.InstanceOf<InvalidOperationException>());
    }

    [Test]
    public async Task StartAsync_all_values_remediate_cuts_over_and_installs_policy()
    {
        var policy = JsonPolicy();
        var h = CreateGrain(new[] { ("k1", "{\"a\":1}"), ("k2", "{\"b\":2}") });

        var report = await h.Grain.StartAsync(LatticeValueTransform.Passthrough(), policy);

        Assert.That(report.Succeeded, Is.True);
        Assert.That(report.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Completed));
        Assert.That(report.ScannedCount, Is.EqualTo(2));
        Assert.That(report.DestinationTreeId, Does.StartWith(TreeId + "/remediated/"));

        // Destination populated with both entries.
        await h.Destination.Received(1).SetAsync("k1", Arg.Any<byte[]>());
        await h.Destination.Received(1).SetAsync("k2", Arg.Any<byte[]>());

        // Cutover repointed the logical tree to the destination and installed the policy.
        await h.Registry.Received(1).SwapAliasAsync(TreeId, report.DestinationTreeId!, Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
        await h.PolicyStore.Received(1).SetPolicyAsync(TreeId, policy, Arg.Any<CancellationToken>());

        Assert.That(h.State.State.InProgress, Is.False);
        Assert.That(h.State.State.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Completed));
    }

    [Test]
    public async Task Cutover_arms_the_target_policy_before_repointing_the_alias()
    {
        var policy = JsonPolicy();
        var h = CreateGrain(new[] { ("k1", "{\"a\":1}") });

        await h.Grain.StartAsync(LatticeValueTransform.Passthrough(), policy);

        // Enforcement must be armed BEFORE the logical alias flips to the remediated
        // destination, so there is no window in which the cut-over tree is live yet
        // unenforced and a racing non-compliant write could slip in. Assert the
        // relative order of the two cutover writes, not just that both happened.
        Received.InOrder(() =>
        {
            h.PolicyStore.SetPolicyAsync(TreeId, policy, Arg.Any<CancellationToken>());
            h.Registry.SwapAliasAsync(TreeId, Arg.Any<string>(), Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
        });
    }

    [Test]
    public async Task StartAsync_dry_run_violation_aborts_with_no_cutover_and_leaves_original_untouched()
    {
        var policy = MaxLenPolicy(3);
        var h = CreateGrain(new[] { ("k1", "{}"), ("k2", "{\"too\":\"big\"}") });

        var report = await h.Grain.StartAsync(LatticeValueTransform.Passthrough(), policy);

        Assert.That(report.DidAbort, Is.True);
        Assert.That(report.Succeeded, Is.False);
        Assert.That(report.OffendingKey, Is.EqualTo("k2"));
        Assert.That(report.Reason, Is.Not.Null.And.Not.Empty);

        // No destination was built and nothing was cut over: the original is untouched.
        // The build is never entered, so the destination is never registered, written or
        // discarded (a build writes nothing before an offender in its chunk, issue #5802).
        await h.Destination.DidNotReceive().SetAsync(Arg.Any<string>(), Arg.Any<byte[]>());
        await h.Destination.DidNotReceiveWithAnyArgs().SetManyAsync(default!, default);
        await h.Destination.DidNotReceiveWithAnyArgs().DeleteTreeAsync(default);
        await h.Registry.DidNotReceive().RegisterAsync(Arg.Is<string>(id => id.StartsWith(TreeId + "/remediated/", StringComparison.Ordinal)), Arg.Any<TreeRegistryEntry?>());
        await h.Registry.DidNotReceive().SwapAliasAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
        await h.PolicyStore.DidNotReceive().SetPolicyAsync(Arg.Any<string>(), Arg.Any<LatticeSchemaPolicy>(), Arg.Any<CancellationToken>());

        Assert.That(h.State.State.InProgress, Is.False);
        Assert.That(h.State.State.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Aborted));
    }

    [Test]
    public async Task StartAsync_transform_failure_on_malformed_value_aborts_before_cutover()
    {
        // A non-JSON value makes the identity JSON transform throw; the dry-run gate
        // catches it and aborts before any destination is built.
        var h = CreateGrain(new[] { ("k1", "not-json") });

        var report = await h.Grain.StartAsync(LatticeValueTransform.Passthrough(), JsonPolicy());

        Assert.That(report.DidAbort, Is.True);
        Assert.That(report.OffendingKey, Is.EqualTo("k1"));
        await h.Registry.DidNotReceive().SwapAliasAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
    }

    [Test]
    public async Task StartAsync_empty_tree_cuts_over_with_zero_scanned()
    {
        var policy = JsonPolicy();
        var h = CreateGrain(Array.Empty<(string, string)>());

        var report = await h.Grain.StartAsync(LatticeValueTransform.Passthrough(), policy);

        Assert.That(report.Succeeded, Is.True);
        Assert.That(report.ScannedCount, Is.Zero);
        await h.Registry.Received(1).SwapAliasAsync(TreeId, report.DestinationTreeId!, Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
        await h.PolicyStore.Received(1).SetPolicyAsync(TreeId, policy, Arg.Any<CancellationToken>());
    }

    [Test]
    public void StartAsync_uncompilable_regex_policy_throws_argument_exception()
    {
        var badPolicy = new LatticeSchemaPolicy(new[] { LatticeSchemaRule.Regex("(") });
        var h = CreateGrain(Array.Empty<(string, string)>());

        Assert.That(
            async () => await h.Grain.StartAsync(LatticeValueTransform.Passthrough(), badPolicy),
            Throws.ArgumentException);
    }

    [Test]
    public void StartAsync_null_policy_throws()
    {
        var h = CreateGrain(Array.Empty<(string, string)>());

        Assert.That(
            async () => await h.Grain.StartAsync(LatticeValueTransform.Passthrough(), null!),
            Throws.TypeOf<ArgumentNullException>());
    }

    [Test]
    public void StartAsync_different_parameters_while_in_flight_throws_invalid_operation()
    {
        var seed = new SchemaRemediationState
        {
            InProgress = true,
            Phase = LatticeSchemaRemediationPhase.Build,
            OperationId = "op1",
            DestinationTreeId = TreeId + "/remediated/op1",
            Transform = LatticeValueTransform.Passthrough(),
            TargetPolicy = JsonPolicy(),
        };
        var h = CreateGrain(Array.Empty<(string, string)>(), seed);

        // Different policy while a remediation is in flight.
        Assert.That(
            async () => await h.Grain.StartAsync(LatticeValueTransform.Passthrough(), MaxLenPolicy(10)),
            Throws.TypeOf<InvalidOperationException>());
    }

    [Test]
    public async Task StartAsync_same_parameters_while_in_flight_resumes_idempotently()
    {
        var policy = JsonPolicy();
        var transform = LatticeValueTransform.Passthrough();
        var seed = new SchemaRemediationState
        {
            InProgress = true,
            Phase = LatticeSchemaRemediationPhase.Cutover,
            OperationId = "op1",
            DestinationTreeId = TreeId + "/remediated/op1",
            SourcePhysicalTreeId = TreeId,
            Transform = transform,
            TargetPolicy = policy,
            ScannedCount = 3,
        };
        var h = CreateGrain(new[] { ("k1", "{\"a\":1}") }, seed);

        var report = await h.Grain.StartAsync(transform, policy);

        Assert.That(report.Succeeded, Is.True);
        // Resumed straight at cutover: alias repointed to the already-built destination.
        await h.Registry.Received(1).SwapAliasAsync(TreeId, "orders/remediated/op1", Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
        await h.PolicyStore.Received(1).SetPolicyAsync(TreeId, policy, Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task StartAsync_same_parameters_with_a_reconstructed_transform_resumes_idempotently()
    {
        // Regression: on a real cluster Orleans deserializes the transform argument
        // into a fresh object graph, so the in-flight state's transform and the
        // retry's transform are never the same array reference. A structurally
        // equal (but reference-distinct) transform with real, nested operations
        // must still be recognised as the same parameters and resume - not throw.
        var policy = JsonPolicy();
        LatticeValueTransform BuildTransform() => LatticeValueTransform.Passthrough(
            LatticeValueTransform.RenameMember("old", "new"),
            LatticeValueTransform.DropMember("legacy"),
            LatticeValueTransform.SetMember("added", LatticeValueTransform.Member("source")));

        var seededTransform = BuildTransform();
        var retryTransform = BuildTransform();
        Assert.That(ReferenceEquals(seededTransform.Children, retryTransform.Children), Is.False);

        var seed = new SchemaRemediationState
        {
            InProgress = true,
            Phase = LatticeSchemaRemediationPhase.Cutover,
            OperationId = "op1",
            DestinationTreeId = TreeId + "/remediated/op1",
            SourcePhysicalTreeId = TreeId,
            Transform = seededTransform,
            TargetPolicy = policy,
            ScannedCount = 3,
        };
        var h = CreateGrain(new[] { ("k1", "{\"a\":1}") }, seed);

        var report = await h.Grain.StartAsync(retryTransform, policy);

        Assert.That(report.Succeeded, Is.True);
        await h.Registry.Received(1).SwapAliasAsync(TreeId, "orders/remediated/op1", Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
        await h.PolicyStore.Received(1).SetPolicyAsync(TreeId, policy, Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task RunRemediationPassAsync_resumes_a_durable_build_after_reactivation()
    {
        // Simulate a reactivation: durable state says a build is in flight at the
        // Build phase. A fresh grain over that state must resume and cut over.
        var policy = JsonPolicy();
        var seed = new SchemaRemediationState
        {
            InProgress = true,
            Phase = LatticeSchemaRemediationPhase.Build,
            OperationId = "op7",
            DestinationTreeId = TreeId + "/remediated/op7",
            SourcePhysicalTreeId = TreeId,
            Transform = LatticeValueTransform.Passthrough(),
            TargetPolicy = policy,
        };
        var h = CreateGrain(new[] { ("k1", "{\"a\":1}") }, seed);

        await h.Grain.RunRemediationPassAsync();

        await h.Destination.Received(1).SetAsync("k1", Arg.Any<byte[]>());
        await h.Registry.Received(1).SwapAliasAsync(TreeId, "orders/remediated/op7", Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
        Assert.That(h.State.State.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Completed));
        Assert.That(h.State.State.InProgress, Is.False);
    }

    [Test]
    public async Task RunRemediationPassAsync_is_noop_when_idle()
    {
        var h = CreateGrain(new[] { ("k1", "{\"a\":1}") });

        await h.Grain.RunRemediationPassAsync();

        await h.Registry.DidNotReceive().SwapAliasAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
        Assert.That(h.State.WriteCount, Is.Zero);
    }

    [Test]
    public void StartAsync_write_state_failure_on_initiate_rolls_back_and_does_not_touch_original()
    {
        var h = CreateGrain(new[] { ("k1", "{\"a\":1}") });
        h.State.ThrowOnWrite = new InvalidOperationException("storage down");

        Assert.That(
            async () => await h.Grain.StartAsync(LatticeValueTransform.Passthrough(), JsonPolicy()),
            Throws.InvalidOperationException);

        // Rolled back: not in progress, nothing cut over.
        Assert.That(h.State.State.InProgress, Is.False);
        Assert.That(h.State.State.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Idle));
    }

    [Test]
    public async Task GetStatusAsync_reports_idle_before_any_remediation()
    {
        var h = CreateGrain(Array.Empty<(string, string)>());

        var report = await h.Grain.GetStatusAsync();

        Assert.That(report.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Idle));
        Assert.That(report.InProgress, Is.False);
    }

    [Test]
    public async Task RunRemediationPassAsync_build_time_violation_discards_partial_destination_and_does_not_cut_over()
    {
        // Seed directly at the Build phase (dry-run already passed) with a source
        // whose second entry violates the policy - the build-window quiescence
        // caveat. The build must discard the partial destination and abort without
        // cutting over.
        var policy = MaxLenPolicy(3);
        var seed = new SchemaRemediationState
        {
            InProgress = true,
            Phase = LatticeSchemaRemediationPhase.Build,
            OperationId = "opX",
            DestinationTreeId = TreeId + "/remediated/opX",
            Transform = LatticeValueTransform.Passthrough(),
            TargetPolicy = policy,
        };
        var h = CreateGrain(new[] { ("k1", "{}"), ("k2", "{\"too\":\"big\"}") }, seed);

        await h.Grain.RunRemediationPassAsync();

        // k1 shares k2's chunk, so it is never written: the destination is discarded
        // anyway (issue #5802 writes a chunk only once every value in it passed).
        await h.Destination.DidNotReceive().SetAsync("k1", Arg.Any<byte[]>(), Arg.Any<CancellationToken>());
        Assert.That(h.State.State.LastReport!.Value.ScannedCount, Is.EqualTo(2), "reported at the position the per-value loop reported");
        await h.Destination.Received(1).DeleteTreeAsync(Arg.Any<CancellationToken>());
        await h.Registry.DidNotReceive().SwapAliasAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<ShardMap>(), Arg.Any<int?>(), Arg.Any<string?>());
        await h.PolicyStore.DidNotReceive().SetPolicyAsync(Arg.Any<string>(), Arg.Any<LatticeSchemaPolicy>(), Arg.Any<CancellationToken>());
        Assert.That(h.State.State.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Aborted));
        Assert.That(h.State.State.LastReport!.Value.OffendingKey, Is.EqualTo("k2"));
    }

    [Test]
    public async Task GetStatusAsync_reports_last_outcome_after_completion()
    {
        var h = CreateGrain(new[] { ("k1", "{\"a\":1}") });
        await h.Grain.StartAsync(LatticeValueTransform.Passthrough(), JsonPolicy());

        var report = await h.Grain.GetStatusAsync();

        Assert.That(report.Succeeded, Is.True);
        Assert.That(report.Phase, Is.EqualTo(LatticeSchemaRemediationPhase.Completed));
    }
}
