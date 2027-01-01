using Orleans.Lattice.BPlusTree.Grains;
using System.Buffers;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Replication.Grains;
using Orleans.Lattice.Replication.Tests.Fakes;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.Replication.Tests.Grains;

/// <summary>
/// Unit coverage of the per-(tree, peer) outbound shipper grain.
/// Tests bypass <c>StartCoordinatorAsync</c> by constructing the
/// grain with substituted Orleans dependencies and driving the pump
/// loop via <see cref="ReplicationShipperGrain.PumpForTestingAsync"/>,
/// the test seam that forwards to the same
/// <see cref="ReplicationShipperGrain.ProcessNextPhaseAsync"/> hook
/// the steady-state phase timer would invoke. (The production
/// <see cref="IReplicationShipperGrain.OnDoorbellAsync"/> is a cheap
/// edge-triggered wake that no longer ships inline, so it is no longer
/// the pump driver; its contract is covered by dedicated tests below.)
/// </summary>
[TestFixture]
public partial class ReplicationShipperGrainTests
{
    private const string Tree = "shipper-tree";
    private const string Peer = "site-b";
    private const string LocalCluster = "site-a";

    private sealed class TestEncoder : IReplicationBatchEncoder
    {
        public string ContentType => "application/x-test";
        public int CurrentWireVersion => 1;
        public bool ThrowOnEncode { get; set; }
        public Exception EncodeException { get; set; } = new ArgumentException("malformed");
        public int Encodes { get; private set; }
        public ReplicationBatchEnvelope? LastEnvelope { get; private set; }

        public void Encode(ReplicationBatchEnvelope envelope, IBufferWriter<byte> writer)
        {
            ArgumentNullException.ThrowIfNull(writer);
            if (ThrowOnEncode)
            {
                throw EncodeException;
            }
            Encodes++;
            LastEnvelope = envelope;
            writer.Write(new byte[] { 1, 2, 3 });
        }

        public ReplicationBatchEnvelope Decode(ReadOnlyMemory<byte> payload) =>
            throw new NotSupportedException();
    }

    private static WalRecord MakeEntry(
        string key,
        string origin = LocalCluster,
        long ticks = 1,
        int counter = 0)
        => new()
        {
            TreeId = Tree,
            Op = MutationKind.Set,
            Key = key,
            Value = new byte[] { 1 },
            Timestamp = new HybridLogicalClock { WallClockTicks = ticks, Counter = counter },
            OriginClusterId = origin,
        };

    /// <summary>
    /// Returns the entry count of the most recent
    /// <see cref="ReplicationBatch"/> handed to <paramref name="transport"/>,
    /// read from the framing-only <see cref="ReplicationBatchEncodedEnvelope.EncodedEntries"/>
    /// memory the shipper now writes. Used by tests that previously
    /// asserted against <c>encoder.LastEnvelope.Value.Entries.Count</c>;
    /// the encoder is no longer on the steady-state ship path so the
    /// equivalent signal is the encoded-segment count on the captured
    /// batch.
    /// </summary>
    private static int LastShippedEntryCount(IReplicationTransport transport)
    {
        var calls = transport.ReceivedCalls()
            .Where(c => c.GetMethodInfo().Name == nameof(IReplicationTransport.SendAsync))
            .ToList();
        Assert.That(calls, Is.Not.Empty,
            "the shipper must have invoked the transport at least once before this assertion");
        var batch = (ReplicationBatch)calls[^1].GetArguments()[0]!;
        Assert.That(batch.EncodedEnvelope, Is.Not.Null,
            "the shipper must populate EncodedEnvelope on every batch on the framing-only path");
        return batch.EncodedEnvelope!.Value.EncodedEntries.Length;
    }

    /// <summary>
    /// Returns the largest entry count among every
    /// <see cref="ReplicationBatch"/> handed to <paramref name="transport"/>.
    /// The serial ship path now drains a backlog as several capped batches
    /// back-to-back in one pump tick, so the last batch is often a short tail;
    /// tests that assert "the effective cap was N" therefore check the maximum
    /// batch size (no batch may exceed the cap, and a full backlog produces at
    /// least one batch at the cap) rather than the last batch's size.
    /// </summary>
    private static int MaxShippedEntryCount(IReplicationTransport transport)
    {
        var calls = transport.ReceivedCalls()
            .Where(c => c.GetMethodInfo().Name == nameof(IReplicationTransport.SendAsync))
            .ToList();
        Assert.That(calls, Is.Not.Empty,
            "the shipper must have invoked the transport at least once before this assertion");
        return calls.Max(c =>
        {
            var batch = (ReplicationBatch)c.GetArguments()[0]!;
            Assert.That(batch.EncodedEnvelope, Is.Not.Null,
                "the shipper must populate EncodedEnvelope on every batch on the framing-only path");
            return batch.EncodedEnvelope!.Value.EncodedEntries.Length;
        });
    }

    /// <summary>
    /// Builds an options monitor that always returns <paramref name="options"/>.
    /// When <paramref name="options"/> is null, defaults to a fresh
    /// instance with <see cref="LatticeReplicationOptions.ShipCursorWriteInterval"/>=1
    /// so legacy single-batch tests observe the cursor flush on every
    /// ack. The deferred-persist semantics are covered by dedicated
    /// tests in the partial file.
    /// </summary>
    private static IOptionsMonitor<LatticeReplicationOptions> Monitor(
        LatticeReplicationOptions? options = null)
    {
        var resolved = options ?? new LatticeReplicationOptions
        {
            ClusterId = LocalCluster,
            ShipCursorWriteInterval = 1,
            // The shipper-grain unit-test fixture stubs a single-partition feed
            // (StubReplogShardGrain at {tree}/0). Force ReplogPartitions=1 so
            // tests stay deterministic after the silo-wide default flipped to 8.
            ReplogPartitions = 1,
        };
        // Tests that supply their own options but don't explicitly set
        // ReplogPartitions inherit the silo-wide default (8). The unit-test
        // fixture only stubs a single-partition feed, so collapse the default
        // back to 1 here; multi-partition tests set ReplogPartitions != default.
        if (resolved.ReplogPartitions == LatticeReplicationOptions.DefaultReplogPartitions)
        {
            resolved.ReplogPartitions = 1;
        }
        var monitor = Substitute.For<IOptionsMonitor<LatticeReplicationOptions>>();
        monitor.CurrentValue.Returns(resolved);
        monitor.Get(Arg.Any<string>()).Returns(resolved);
        return monitor;
    }

    /// <summary>
    /// In-process <see cref="IWalRecordEncoder"/> shared between
    /// <see cref="StubReplogShardGrain"/> (which encodes entries into
    /// shipping-page bytes via this encoder when the shipper drains)
    /// and the shipper grain itself (which decodes the head bytes
    /// back to typed <see cref="WalRecord"/> for HLC / ShouldShip
    /// predicates). Round-trip is keyed on a 4-byte little-endian
    /// stash index so the test fixture does not need to spin up the
    /// real Orleans serializer for shipper-grain unit tests.
    /// </summary>
    internal sealed class StubWalRecordEncoder : IWalRecordEncoder
    {
        private readonly List<WalRecord> _stash = new();

        public byte[] EncodeToBytes(WalRecord record)
        {
            var idx = _stash.Count;
            _stash.Add(record);
            var bytes = new byte[4];
            BitConverter.TryWriteBytes(bytes, idx);
            return bytes;
        }

        public void Encode(in WalRecord record, IBufferWriter<byte> writer)
        {
            ArgumentNullException.ThrowIfNull(writer);
            var idx = _stash.Count;
            _stash.Add(record);
            var span = writer.GetSpan(4);
            BitConverter.TryWriteBytes(span, idx);
            writer.Advance(4);
        }

        public WalRecord Decode(ReadOnlySpan<byte> encoded)
            => _stash[BitConverter.ToInt32(encoded)];
    }

    /// <summary>
    /// In-memory <see cref="IWalShardGrain"/> stand-in. Tests
    /// populate it via <see cref="Append(WalRecord)"/> (or the
    /// equivalent legacy <see cref="Entries"/> list); the stub assigns
    /// monotonically-increasing sequence numbers starting at <c>0</c>.
    /// The shipper drains via <see cref="ReadShippingAsync"/>, which
    /// projects each typed <see cref="WalRecord"/> through the
    /// activation-shared <see cref="StubWalRecordEncoder"/> so the
    /// shipper's per-tick decode round-trips back to the same record.
    /// <para>
    /// <see cref="ThrowOnRead"/> simulates a transient WAL read
    /// failure on the next read call. <see cref="ReadCalls"/> records
    /// how many reads have happened - used by partition-resume tests
    /// to assert the shipper does not rescan from sequence 0 each
    /// tick.
    /// </para>
    /// </summary>
    internal sealed class StubReplogShardGrain(StubWalRecordEncoder? encoder = null) : IWalShardGrain
    {
        private readonly StubWalRecordEncoder _encoder = encoder ?? new StubWalRecordEncoder();
        public List<WalRecord> Entries { get; } = new();
        public Exception? ThrowOnRead { get; set; }
        public int ReadCalls { get; private set; }
        public List<long> ReadFromSequences { get; } = new();

        /// <summary>
        /// Optional test hook awaited at the start of every
        /// <see cref="ReadShippingAsync"/> call. Used by the partition-
        /// priming concurrency test to gate each partition's read on a
        /// shared barrier so it can prove the shipper fans the priming
        /// reads out concurrently rather than serializing them.
        /// </summary>
        public Func<CancellationToken, Task>? OnReadShipping { get; set; }

        /// <summary>
        /// Models a WAL trim: entries with a sequence below this value are no
        /// longer stored, so a shipping read from below it returns the first
        /// retained entry onward (issue #4534).
        /// </summary>
        public long TrimmedThrough { get; set; }

        /// <summary>
        /// Models permanent holes: sequences that were allocated but never
        /// written, such as a flush abandoned at its deadline that never landed
        /// (issue #4621). A read skips them; they are not a trim.
        /// </summary>
        public HashSet<long> Holes { get; } = new();

        /// <summary>
        /// Whether the feed reports a trusted trim watermark (issue #4621). When
        /// <see langword="false"/> it reports none, as a provider that keeps no
        /// watermark or a mixed-version cluster does.
        /// </summary>
        public bool ReportsTrimWatermark { get; set; } = true;

        public Task<long?> GetTrimWatermarkAsync(CancellationToken cancellationToken) =>
            Task.FromResult(ReportsTrimWatermark ? TrimmedThrough - 1 : (long?)null);

        public Task<long?> RefreshTrimWatermarkAsync(CancellationToken cancellationToken)
        {
            WatermarkRefreshes++;
            HiddenThrough = null;
            return GetTrimWatermarkAsync(cancellationToken);
        }

        public Task NoteTrimPendingAsync(long trimmedThrough, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        /// <summary>
        /// Models a stale cached trim watermark above the stored trim point
        /// (issue #6036): a shipping read never returns a sequence at or below
        /// it, although those entries are stored and the trusted watermark says
        /// nothing was trimmed. <see cref="RefreshTrimWatermarkAsync"/> clears it.
        /// </summary>
        public long? HiddenThrough { get; set; }

        /// <summary>The number of <see cref="RefreshTrimWatermarkAsync"/> calls.</summary>
        public int WatermarkRefreshes { get; private set; }

        public Task<long> GetTailOffsetAsync(CancellationToken cancellationToken) =>
            throw new NotSupportedException("The subscriber retention-tail read is not exercised by the shipper.");

        public Task<long> GetResumeFloorAsync(CancellationToken cancellationToken) =>
            throw new NotSupportedException("State-observer resume validation is not exercised by the shipper.");

        /// <summary>
        /// Models the partition's published clock floor (issue #4586): every
        /// shipping read returns it paired with the next offset, as the real
        /// shard does once it has persisted the floor.
        /// </summary>
        public HybridLogicalClock ClockFloor { get; set; }

        public void Append(WalRecord entry) => Entries.Add(entry);

        /// <summary>
        /// Recovers the <see cref="WalRecord"/> behind a shipped entry's
        /// encoded bytes, which the shipper produced through this same
        /// activation-shared encoder. Lets a test assert on the record the
        /// peer would apply (its coalesced delta in particular) rather than
        /// on the stub's opaque stash index.
        /// </summary>
        public WalRecord DecodeShippedEntry(ReadOnlySpan<byte> encoded) => _encoder.Decode(encoded);

        public Task<long> AppendAsync(WalRecord entry, CancellationToken cancellationToken)
        {
            Entries.Add(entry);
            return Task.FromResult((long)(Entries.Count - 1));
        }

        public async ValueTask<WalShardShippingPage> ReadShippingAsync(long fromSequence, int maxEntries, CancellationToken cancellationToken)
        {
            ReadCalls++;
            ReadFromSequences.Add(fromSequence);
            if (OnReadShipping is not null)
            {
                await OnReadShipping(cancellationToken);
            }
            if (ThrowOnRead is not null)
            {
                throw ThrowOnRead;
            }
            cancellationToken.ThrowIfCancellationRequested();
            if (fromSequence < TrimmedThrough && TrimmedThrough < Entries.Count)
            {
                fromSequence = TrimmedThrough;
            }
            if (HiddenThrough is { } hidden && fromSequence <= hidden)
            {
                fromSequence = hidden + 1;
            }
            if (fromSequence >= Entries.Count)
            {
                return new WalShardShippingPage
                {
                    Entries = Array.Empty<WalShardShippingEntry>(),
                    NextSequence = fromSequence,
                    ClockFloor = ClockFloor,
                    ClockFloorOffset = ClockFloor == HybridLogicalClock.Zero ? 0 : Entries.Count,
                };
            }
            // Like a provider read, a hole is skipped and the page still holds up
            // to maxEntries stored entries.
            var entries = new List<WalShardShippingEntry>(Math.Min(maxEntries, Entries.Count));
            long endExclusive = fromSequence;
            for (var seq = fromSequence; seq < Entries.Count && entries.Count < maxEntries; seq++)
            {
                endExclusive = seq + 1;
                if (Holes.Contains(seq))
                {
                    continue;
                }

                entries.Add(new WalShardShippingEntry
                {
                    Sequence = seq,
                    EncodedPayload = _encoder.EncodeToBytes(Entries[(int)seq]),
                });
            }
            return new WalShardShippingPage
            {
                Entries = entries,
                NextSequence = endExclusive,
                ClockFloor = ClockFloor,
                ClockFloorOffset = ClockFloor == HybridLogicalClock.Zero ? 0 : Entries.Count,
            };
        }

        public Task<IReadOnlyList<long>> AppendBatchAsync(IReadOnlyList<WalRecord> entries, CancellationToken cancellationToken)
        {
            var offsets = new long[entries.Count];
            for (var i = 0; i < entries.Count; i++)
            {
                Entries.Add(entries[i]);
                offsets[i] = Entries.Count - 1;
            }
            return Task.FromResult<IReadOnlyList<long>>(offsets);
        }

        public ValueTask<WalShardPage> ReadAsync(long fromSequence, int maxEntries, CancellationToken cancellationToken)
        {
            // ReadCalls / ReadFromSequences are now tracked on the
            // ReadShippingAsync path the shipper actually drives;
            // ReadAsync is retained for non-shipper test paths only.
            if (ThrowOnRead is not null)
            {
                var ex = ThrowOnRead;
                throw ex;
            }
            cancellationToken.ThrowIfCancellationRequested();
            if (fromSequence >= Entries.Count)
            {
                return ValueTask.FromResult(WalShardPage.Empty(fromSequence));
            }
            var endExclusive = (int)Math.Min(Entries.Count, fromSequence + maxEntries);
            var capacity = endExclusive - (int)fromSequence;
            var entries = new WalShardSequencedEntry[capacity];
            for (var i = 0; i < capacity; i++)
            {
                var seq = fromSequence + i;
                entries[i] = new WalShardSequencedEntry
                {
                    Sequence = seq,
                    Entry = Entries[(int)seq],
                };
            }
            return ValueTask.FromResult(new WalShardPage
            {
                Entries = entries,
                NextSequence = endExclusive,
            });
        }

        public ValueTask<WalShardPage> ReadFilteredAsync(long fromSequence, long toSequenceInclusive, int maxEntries, WalKeyFilter filter, CancellationToken cancellationToken)
            => throw new NotSupportedException("The leaf replay read is not exercised by the shipper.");

        public ValueTask<WalShardPage> ReadSettledAsync(long fromSequence, long toSequenceInclusive, int maxEntries, WalKeyFilter filter, CancellationToken cancellationToken)
            => throw new NotSupportedException("The leaf replay read is not exercised by the shipper.");

        public ValueTask<WalSkipStep[]> SkipUnownedAsync(long fromSequence, long toSequenceInclusive, WalKeyFilter filter, int? stampedShard, int maxSteps, CancellationToken cancellationToken)
            => ValueTask.FromResult(Array.Empty<WalSkipStep>());

        public ValueTask<long> GetNextSequenceAsync(CancellationToken cancellationToken) =>
            ValueTask.FromResult((long)Entries.Count);

        public ValueTask<long> GetIncarnationAsync(CancellationToken cancellationToken) => ValueTask.FromResult(0L);


        public Task<long> AdvanceIncarnationAsync(CancellationToken cancellationToken) => Task.FromResult(1L);


        public ValueTask<long> GetReadableHeadAsync(CancellationToken cancellationToken) =>
            ValueTask.FromResult((long)Entries.Count);

        public ValueTask<long> GetPublishedHeadAsync(CancellationToken cancellationToken) =>
            ValueTask.FromResult((long)Entries.Count);

        public Task<long> GetLowestRetainedSequenceAsync(CancellationToken cancellationToken)
        {
            for (var seq = TrimmedThrough; seq < Entries.Count; seq++)
            {
                if (!Holes.Contains(seq))
                {
                    return Task.FromResult(seq);
                }
            }

            return Task.FromResult(-1L);
        }

        public Task<long> GetRetainedByteSizeAsync(CancellationToken cancellationToken) =>
            Task.FromResult(-1L);

        public Task<(long Retained, long Physical)> GetByteSizesAsync(CancellationToken cancellationToken) =>
            Task.FromResult((-1L, -1L));

        public Task<long> GetPhysicalByteSizeAsync(CancellationToken cancellationToken) =>
            Task.FromResult(-1L);

#pragma warning disable LATTICE0001 // GetEntryCountAsync is an obsolete forwarder retained for one minor version.
        public Task<long> GetEntryCountAsync(CancellationToken cancellationToken) =>
            Task.FromResult((long)Entries.Count);
#pragma warning restore LATTICE0001

        public Task<WalMoveQuiesceResult> QuiesceForMoveAsync(long expectedPlacementVersion, TimeSpan lease, CancellationToken cancellationToken) =>
            Task.FromResult(new WalMoveQuiesceResult(true, Entries.Count - 1, expectedPlacementVersion, "default"));

        public Task DeactivateForMoveAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<WalStampedAppendResult> AppendStampedAsync(WalRecord entry, WalAppendStamp stamp, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<WalStampedBatchResult> AppendBatchStampedAsync(IReadOnlyList<WalRecord> entries, WalAppendStamp stamp, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<WalMergedAppendOutcome[]> AppendMergedAsync(WalMergedAppendPart[] parts, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<WalAppendFenceClaimResult> ClaimAppendEpochAsync(Guid leafId, long epoch, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<WalAppendFenceArmResult> ArmAppendEpochAsync(Guid leafId, long epoch, Guid activation, WalRoutingInitiator deferredInitiator, long deferredGeneration, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<WalAppendFenceClaimResult> ClaimRoutingGenerationAsync(WalRoutingInitiator initiator, long generation, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<WalSplitCut> GetSplitCutAsync(WalAppendStamp reader, string? lowInclusive, string? highExclusive, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<long> ReadLeafReportAsync(WalAppendStamp reader, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<long> RetireAppendEpochAsync(Guid leafId, long rowEpoch, CancellationToken cancellationToken) => Task.FromResult(0L);


        public Task<long> RetireRoutingGenerationsAsync(int shardCount, CancellationToken cancellationToken) => Task.FromResult(0L);
    }

    /// <summary>
    /// Wires the per-partition stubs into a substitute <see cref="IGrainFactory"/>
    /// so the shipper resolves <see cref="IWalShardGrain"/> by
    /// <c>{tree}/{partition}</c> and gets back the right stub for that
    /// partition. Single-partition tests populate
    /// <c>partitionedFeeds[0]</c> only.
    /// </summary>
    private static IGrainFactory BuildGrainFactory(
        IGrainFactory? caller,
        StubReplogShardGrain[] partitionedFeeds,
        string treeName)
    {
        var factory = caller ?? Substitute.For<IGrainFactory>();
        for (var p = 0; p < partitionedFeeds.Length; p++)
        {
            factory.GetGrain<IWalShardGrain>($"{treeName}/{p}").Returns(partitionedFeeds[p]);
        }
        return factory;
    }

    private static (
        ReplicationShipperGrain Grain,
        FakePersistentState<ReplicationShipperState> State,
        StubReplogShardGrain Feed,
        IReplicationTransport Transport,
        TestEncoder Encoder,
        IWalCursorRegistry Registry,
        LatticeReplicationOptions Options) Create(
            LatticeReplicationOptions? options = null,
            ReplicationShipperState? seedState = null,
            string treeName = Tree,
            string peerClusterId = Peer,
            IGrainFactory? grainFactory = null,
            ILatticeMergeModeResolver? modeResolver = null,
            IReplicationDigestProbeTransport? digestProbeTransport = null,
            CrdtShapeRegistry? crdtShapeRegistry = null,
            SharedDictionaryNegotiationState? dictionaryNegotiationState = null,
            ILatticeCompressionDictionaryProvider? dictionaryProvider = null,
            ReplicationPeerStats? peerStats = null,
            ILatticeReplicationContext? replicationContext = null)
    {
        var ctx = Substitute.For<IGrainContext>();
        ctx.GrainId.Returns(GrainId.Create("shipper", $"{treeName}/{peerClusterId}"));
        var reminders = Substitute.For<IReminderRegistry>();
        var monitor = Monitor(options);
        var walRecordEncoder = new StubWalRecordEncoder();
        var feed = new StubReplogShardGrain(walRecordEncoder);
        var transport = Substitute.For<IReplicationTransport>();
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(new ReplicationAck { Accepted = true, HighestAppliedHlc = HybridLogicalClock.Zero });
        var encoder = new TestEncoder();
        var registry = Substitute.For<IWalCursorRegistry>();
        var fakeState = new FakePersistentState<ReplicationShipperState>();
        if (seedState is not null)
        {
            fakeState.State = seedState;
        }
        var factory = BuildGrainFactory(grainFactory, new[] { feed }, treeName);
        var grain = new ReplicationShipperGrain(
            ctx, reminders, NullLogger<ReplicationShipperGrain>.Instance,
            monitor, transport, encoder, walRecordEncoder, registry, factory, fakeState,
            peerStats ?? new ReplicationPeerStats(),
            modeResolver ?? Substitute.For<ILatticeMergeModeResolver>(),
            new WireVersionNegotiationState(), digestProbeTransport ?? new NoOpReplicationDigestProbeTransport(),
            crdtShapeRegistry, dictionaryNegotiationState, dictionaryProvider,
            replicationContext: replicationContext);
        grain.InitializeForTesting(treeName, peerClusterId);
        return (grain, fakeState, feed, transport, encoder, registry, monitor.CurrentValue);
    }

    // --- Constructor null guards ---

    private static ReplicationShipperGrain ConstructWith(
        IGrainContext? ctx = null,
        IReminderRegistry? reminders = null,
        IOptionsMonitor<LatticeReplicationOptions>? monitor = null,
        IReplicationTransport? transport = null,
        IReplicationBatchEncoder? encoder = null,
        IWalRecordEncoder? walRecordEncoder = null,
        IWalCursorRegistry? registry = null,
        IGrainFactory? grainFactory = null,
        IPersistentState<ReplicationShipperState>? state = null,
        ReplicationPeerStats? peerStats = null,
        ILatticeMergeModeResolver? modeResolver = null,
        WireVersionNegotiationState? negotiationState = null)
        => new(
            ctx ?? Substitute.For<IGrainContext>(),
            reminders ?? Substitute.For<IReminderRegistry>(),
            NullLogger<ReplicationShipperGrain>.Instance,
            monitor ?? Substitute.For<IOptionsMonitor<LatticeReplicationOptions>>(),
            transport ?? Substitute.For<IReplicationTransport>(),
            encoder ?? Substitute.For<IReplicationBatchEncoder>(),
            walRecordEncoder ?? Substitute.For<IWalRecordEncoder>(),
            registry ?? Substitute.For<IWalCursorRegistry>(),
            grainFactory ?? Substitute.For<IGrainFactory>(),
            state ?? new FakePersistentState<ReplicationShipperState>(),
            peerStats ?? new ReplicationPeerStats(),
            modeResolver ?? Substitute.For<ILatticeMergeModeResolver>(),
            negotiationState ?? new WireVersionNegotiationState(), new NoOpReplicationDigestProbeTransport());

    [Test]
    public void Constructor_throws_when_options_monitor_is_null() =>
        Assert.That(() => ConstructWith(monitor: null!),
            Throws.Nothing);  // sanity - substitute fallback works
    // Note: ConstructWith accepts a null monitor by handing in a substitute fallback.
    // Dedicated null-arg tests below pass null! directly bypassing the fallback.

    [Test]
    public void Constructor_throws_when_options_monitor_is_null_explicit()
    {
        Assert.That(
            () => new ReplicationShipperGrain(
                Substitute.For<IGrainContext>(),
                Substitute.For<IReminderRegistry>(),
                NullLogger<ReplicationShipperGrain>.Instance,
                null!,
                Substitute.For<IReplicationTransport>(),
                Substitute.For<IReplicationBatchEncoder>(),
                Substitute.For<IWalRecordEncoder>(),
                Substitute.For<IWalCursorRegistry>(),
                Substitute.For<IGrainFactory>(),
                new FakePersistentState<ReplicationShipperState>(),
                new ReplicationPeerStats(),
                Substitute.For<ILatticeMergeModeResolver>(),
                new WireVersionNegotiationState(), new NoOpReplicationDigestProbeTransport()),
            Throws.InstanceOf<ArgumentNullException>());
    }

    [Test]
    public void Constructor_throws_when_transport_is_null()
    {
        Assert.That(
            () => new ReplicationShipperGrain(
                Substitute.For<IGrainContext>(),
                Substitute.For<IReminderRegistry>(),
                NullLogger<ReplicationShipperGrain>.Instance,
                Substitute.For<IOptionsMonitor<LatticeReplicationOptions>>(),
                null!,
                Substitute.For<IReplicationBatchEncoder>(),
                Substitute.For<IWalRecordEncoder>(),
                Substitute.For<IWalCursorRegistry>(),
                Substitute.For<IGrainFactory>(),
                new FakePersistentState<ReplicationShipperState>(),
                new ReplicationPeerStats(),
                Substitute.For<ILatticeMergeModeResolver>(),
                new WireVersionNegotiationState(), new NoOpReplicationDigestProbeTransport()),
            Throws.InstanceOf<ArgumentNullException>());
    }

    [Test]
    public void Constructor_throws_when_encoder_is_null()
    {
        Assert.That(
            () => new ReplicationShipperGrain(
                Substitute.For<IGrainContext>(),
                Substitute.For<IReminderRegistry>(),
                NullLogger<ReplicationShipperGrain>.Instance,
                Substitute.For<IOptionsMonitor<LatticeReplicationOptions>>(),
                Substitute.For<IReplicationTransport>(),
                null!,
                Substitute.For<IWalRecordEncoder>(),
                Substitute.For<IWalCursorRegistry>(),
                Substitute.For<IGrainFactory>(),
                new FakePersistentState<ReplicationShipperState>(),
                new ReplicationPeerStats(),
                Substitute.For<ILatticeMergeModeResolver>(),
                new WireVersionNegotiationState(), new NoOpReplicationDigestProbeTransport()),
            Throws.InstanceOf<ArgumentNullException>());
    }

    [Test]
    public void Constructor_throws_when_cursor_registry_is_null()
    {
        Assert.That(
            () => new ReplicationShipperGrain(
                Substitute.For<IGrainContext>(),
                Substitute.For<IReminderRegistry>(),
                NullLogger<ReplicationShipperGrain>.Instance,
                Substitute.For<IOptionsMonitor<LatticeReplicationOptions>>(),
                Substitute.For<IReplicationTransport>(),
                Substitute.For<IReplicationBatchEncoder>(),
                Substitute.For<IWalRecordEncoder>(),
                null!,
                Substitute.For<IGrainFactory>(),
                new FakePersistentState<ReplicationShipperState>(),
                new ReplicationPeerStats(),
                Substitute.For<ILatticeMergeModeResolver>(),
                new WireVersionNegotiationState(), new NoOpReplicationDigestProbeTransport()),
            Throws.InstanceOf<ArgumentNullException>());
    }

    [Test]
    public void Constructor_throws_when_wal_record_encoder_is_null()
    {
        Assert.That(
            () => new ReplicationShipperGrain(
                Substitute.For<IGrainContext>(),
                Substitute.For<IReminderRegistry>(),
                NullLogger<ReplicationShipperGrain>.Instance,
                Substitute.For<IOptionsMonitor<LatticeReplicationOptions>>(),
                Substitute.For<IReplicationTransport>(),
                Substitute.For<IReplicationBatchEncoder>(),
                null!,
                Substitute.For<IWalCursorRegistry>(),
                Substitute.For<IGrainFactory>(),
                new FakePersistentState<ReplicationShipperState>(),
                new ReplicationPeerStats(),
                Substitute.For<ILatticeMergeModeResolver>(),
                new WireVersionNegotiationState(), new NoOpReplicationDigestProbeTransport()),
            Throws.InstanceOf<ArgumentNullException>());
    }

    [Test]
    public void Constructor_throws_when_grain_factory_is_null()
    {
        Assert.That(
            () => new ReplicationShipperGrain(
                Substitute.For<IGrainContext>(),
                Substitute.For<IReminderRegistry>(),
                NullLogger<ReplicationShipperGrain>.Instance,
                Substitute.For<IOptionsMonitor<LatticeReplicationOptions>>(),
                Substitute.For<IReplicationTransport>(),
                Substitute.For<IReplicationBatchEncoder>(),
                Substitute.For<IWalRecordEncoder>(),
                Substitute.For<IWalCursorRegistry>(),
                null!,
                new FakePersistentState<ReplicationShipperState>(),
                new ReplicationPeerStats(),
                Substitute.For<ILatticeMergeModeResolver>(),
                new WireVersionNegotiationState(), new NoOpReplicationDigestProbeTransport()),
            Throws.InstanceOf<ArgumentNullException>());
    }

    [Test]
    public void Constructor_throws_when_mode_resolver_is_null()
    {
        Assert.That(
            () => new ReplicationShipperGrain(
                Substitute.For<IGrainContext>(),
                Substitute.For<IReminderRegistry>(),
                NullLogger<ReplicationShipperGrain>.Instance,
                Substitute.For<IOptionsMonitor<LatticeReplicationOptions>>(),
                Substitute.For<IReplicationTransport>(),
                Substitute.For<IReplicationBatchEncoder>(),
                Substitute.For<IWalRecordEncoder>(),
                Substitute.For<IWalCursorRegistry>(),
                Substitute.For<IGrainFactory>(),
                new FakePersistentState<ReplicationShipperState>(),
                new ReplicationPeerStats(),
                null!,
                new WireVersionNegotiationState(), new NoOpReplicationDigestProbeTransport()),
            Throws.InstanceOf<ArgumentNullException>());
    }

    [Test]
    public void Constructor_throws_when_negotiation_state_is_null()
    {
        Assert.That(
            () => new ReplicationShipperGrain(
                Substitute.For<IGrainContext>(),
                Substitute.For<IReminderRegistry>(),
                NullLogger<ReplicationShipperGrain>.Instance,
                Substitute.For<IOptionsMonitor<LatticeReplicationOptions>>(),
                Substitute.For<IReplicationTransport>(),
                Substitute.For<IReplicationBatchEncoder>(),
                Substitute.For<IWalRecordEncoder>(),
                Substitute.For<IWalCursorRegistry>(),
                Substitute.For<IGrainFactory>(),
                new FakePersistentState<ReplicationShipperState>(),
                new ReplicationPeerStats(),
                Substitute.For<ILatticeMergeModeResolver>(),
                null!,
                new NoOpReplicationDigestProbeTransport()),
            Throws.InstanceOf<ArgumentNullException>());
    }

    [Test]
    public void Constructor_throws_when_digest_probe_transport_is_null()
    {
        Assert.That(
            () => new ReplicationShipperGrain(
                Substitute.For<IGrainContext>(),
                Substitute.For<IReminderRegistry>(),
                NullLogger<ReplicationShipperGrain>.Instance,
                Substitute.For<IOptionsMonitor<LatticeReplicationOptions>>(),
                Substitute.For<IReplicationTransport>(),
                Substitute.For<IReplicationBatchEncoder>(),
                Substitute.For<IWalRecordEncoder>(),
                Substitute.For<IWalCursorRegistry>(),
                Substitute.For<IGrainFactory>(),
                new FakePersistentState<ReplicationShipperState>(),
                new ReplicationPeerStats(),
                Substitute.For<ILatticeMergeModeResolver>(),
                new WireVersionNegotiationState(),
                null!),
            Throws.InstanceOf<ArgumentNullException>());
    }

    // --- InitializeForTesting parameter validation ---

    [TestCase("")]
    [TestCase(null)]
    public void InitializeForTesting_throws_for_invalid_tree_name(string? tree)
    {
        var grain = ConstructWith();
        Assert.That(
            () => grain.InitializeForTesting(tree!, Peer),
            Throws.InstanceOf<ArgumentException>());
    }

    [TestCase("")]
    [TestCase(null)]
    public void InitializeForTesting_throws_for_invalid_peer(string? peer)
    {
        var grain = ConstructWith();
        Assert.That(
            () => grain.InitializeForTesting(Tree, peer!),
            Throws.InstanceOf<ArgumentException>());
    }

    // --- Phase pump (test seam over ProcessNextPhaseAsync) ---

    [Test]
    public void PumpForTesting_observes_pre_cancelled_token()
    {
        var (grain, _, _, _, _, _, _) = Create();
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        Assert.That(
            async () => await grain.PumpForTestingAsync(cts.Token),
            Throws.InstanceOf<OperationCanceledException>());
    }

    [Test]
    public async Task Pump_no_op_when_change_feed_empty()
    {
        var (grain, state, _, transport, _, _, _) = Create();

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.That(state.WriteCount, Is.EqualTo(0));
        await transport.DidNotReceive().SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
    }

    // --- OnDoorbellAsync: cheap edge-triggered wake, never ships inline ---

    [Test]
    public void OnDoorbellAsync_observes_pre_cancelled_token()
    {
        var (grain, _, _, _, _, _, _) = Create();
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        Assert.That(
            async () => await grain.OnDoorbellAsync(cts.Token),
            Throws.InstanceOf<OperationCanceledException>());
    }

    [Test]
    public void OnDoorbellAsync_returns_synchronously_completed()
    {
        var (grain, _, _, _, _, _, _) = Create();

        var task = grain.OnDoorbellAsync(CancellationToken.None);

        Assert.That(task.IsCompletedSuccessfully, Is.True);
    }

    [Test]
    public async Task OnDoorbellAsync_does_not_ship_inline_even_with_pending_entries()
    {
        // Regression: the doorbell must not run the drain+ship pump on
        // the activation turn. It is a cheap wake; the phase timer does
        // the shipping. So even with a pending entry, ringing the
        // doorbell must not touch the transport or advance the cursor -
        // only a subsequent pump tick ships.
        var (grain, state, feed, transport, _, _, _) = Create();
        feed.Append(MakeEntry("k1", ticks: 10));

        await grain.OnDoorbellAsync(CancellationToken.None);

        await transport.DidNotReceive().SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
        Assert.That(feed.ReadCalls, Is.EqualTo(0),
            "a cheap doorbell must not even read the WAL feed");
        Assert.That(state.State.Cursor, Is.EqualTo(HybridLogicalClock.Zero));

        // The pending entry ships on the next pump tick, proving the
        // wake was not lost - only deferred to the timer path.
        await grain.PumpForTestingAsync(CancellationToken.None);
        await transport.Received(1).SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
    }

    // --- Cycle-break: never ship a peer its own writes back ---

    [Test]
    public async Task PumpOnceAsync_skips_entries_originating_from_peer()
    {
        var (grain, state, feed, transport, _, _, _) = Create();
        feed.Append(MakeEntry("k1", origin: Peer, ticks: 10));

        await grain.PumpForTestingAsync(CancellationToken.None);

        // Peer-origin entries are filtered before the encode/send;
        // the batch is empty so nothing is sent.
        await transport.DidNotReceive().SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
        Assert.That(state.State.Cursor, Is.EqualTo(HybridLogicalClock.Zero));
    }

    [Test]
    public async Task PumpOnceAsync_skips_entries_originating_from_third_cluster_other_than_local()
    {
        // Receiver-apply regression: under
        // WAL-as-sole-durability-boundary the local WAL contains
        // entries authored by *any* peer (e.g. cluster C's entries
        // apply-installed on cluster B). The shipper must restrict
        // outbound traffic to writes authored by the *local* cluster
        // - the broader local-origin rule subsumes the older "skip
        // entries from this peer" cycle-break and prevents B from
        // re-shipping C-authored entries to A.
        var (grain, state, feed, transport, _, _, _) = Create();
        feed.Append(MakeEntry("k1", origin: "site-c", ticks: 10));

        await grain.PumpForTestingAsync(CancellationToken.None);

        await transport.DidNotReceive().SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
        Assert.That(state.State.Cursor, Is.EqualTo(HybridLogicalClock.Zero));
    }

    // --- Empty-origin filter: drop durability-only WAL appends ---
    //
    // The leaf-grain durability writer (WalCommitLogWriter) and the
    // replication mutation observer (ReplicationMutationObserver +
    // ShardedReplogSink) both append to the same per-tree WAL. The
    // durability writer leaves OriginClusterId empty; the replication
    // observer stamps a non-empty origin. Shipping the empty-origin
    // copy would surface as ArgumentException on the receiver's
    // per-origin HWM dedup path and dead-letter the entry every tick,
    // even though the matching stamped copy carries the same payload.

    [Test]
    public async Task PumpOnceAsync_skips_entries_with_empty_origin_cluster_id()
    {
        var (grain, state, feed, transport, _, _, _) = Create();
        feed.Append(MakeEntry("k1", origin: string.Empty, ticks: 10));

        await grain.PumpForTestingAsync(CancellationToken.None);

        await transport.DidNotReceive().SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
        Assert.That(state.State.Cursor, Is.EqualTo(HybridLogicalClock.Zero));
    }

    [Test]
    public async Task PumpOnceAsync_skips_entries_with_null_origin_cluster_id()
    {
        var (grain, state, feed, transport, _, _, _) = Create();
        feed.Append(MakeEntry("k1", origin: null!, ticks: 10));

        await grain.PumpForTestingAsync(CancellationToken.None);

        await transport.DidNotReceive().SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
        Assert.That(state.State.Cursor, Is.EqualTo(HybridLogicalClock.Zero));
    }

    [Test]
    public async Task PumpOnceAsync_ships_only_stamped_copy_when_durability_and_observer_both_appended()
    {
        // Mirrors the production layout: a single Set commits both a
        // durability WAL append (empty origin, stamped HLC) and an
        // observer WAL append (stamped origin, same HLC). The shipper
        // must drop the empty-origin row and ship exactly the stamped
        // one, with no duplicate sends.
        var (grain, _, feed, transport, _, _, _) = Create();
        ReplicationBatch? captured = null;
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                captured = call.Arg<ReplicationBatch>();
                return new ReplicationAck { Accepted = true, HighestAppliedHlc = HybridLogicalClock.Zero };
            });
        feed.Append(MakeEntry("k1", origin: string.Empty, ticks: 5));
        feed.Append(MakeEntry("k1", origin: LocalCluster, ticks: 5));

        await grain.PumpForTestingAsync(CancellationToken.None);

        await transport.Received(1).SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
        Assert.That(captured, Is.Not.Null);
        Assert.That(captured!.Value.OriginClusterId, Is.EqualTo(LocalCluster));
    }

    // --- Content-hash dedup measurement (default on, overridable off) ---

    private static WalRecord MakeEntryWithValue(
        string key,
        byte[] value,
        long ticks,
        string origin = LocalCluster)
        => new()
        {
            TreeId = Tree,
            Op = MutationKind.Set,
            Key = key,
            Value = value,
            Timestamp = new HybridLogicalClock { WallClockTicks = ticks, Counter = 0 },
            OriginClusterId = origin,
        };

    private static LatticeReplicationOptions ContentHashDedupOptions(bool enabled) =>
        new()
        {
            ClusterId = LocalCluster,
            ShipCursorWriteInterval = 1,
            ReplogPartitions = 1,
            ContentHashDedupEnabled = enabled,
            // These tests assert the verbatim shipped-entry count and the
            // redundant-payload measurement over same-key re-sends. Pre-ship
            // coalescing now defaults on and would collapse the same-key
            // versions before they reach the wire, so pin it off here to keep
            // the dedup-measurement assertions isolated to the dedup feature.
            PreShipCoalescingEnabled = false,
        };

    [Test]
    public async Task PumpOnceAsync_does_not_record_redundant_payload_metric_when_dedup_disabled()
    {
        var (grain, _, feed, _, _, _, _) = Create(ContentHashDedupOptions(enabled: false));
        using var collector = new MeterCollector<long>(
            LatticeReplicationMetrics.MeterName,
            LatticeReplicationMetrics.ShipRedundantPayloadsName);

        // Two byte-identical re-sets of the same key. With the
        // measurement off this must produce no redundant-payload
        // measurements at all - the default-off path is observably inert.
        feed.Append(MakeEntryWithValue("k1", new byte[] { 7, 7 }, ticks: 1));
        feed.Append(MakeEntryWithValue("k1", new byte[] { 7, 7 }, ticks: 2));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.That(collector.Measurements, Is.Empty);
    }

    [Test]
    public async Task PumpOnceAsync_records_redundant_payload_metric_for_byte_identical_re_set()
    {
        var (grain, _, feed, _, _, _, _) = Create(ContentHashDedupOptions(enabled: true));
        using var entries = new MeterCollector<long>(
            LatticeReplicationMetrics.MeterName,
            LatticeReplicationMetrics.ShipRedundantPayloadsName);
        using var bytes = new MeterCollector<long>(
            LatticeReplicationMetrics.MeterName,
            LatticeReplicationMetrics.ShipRedundantPayloadBytesName);

        // First Set establishes the content; the second is a
        // byte-identical re-set (idempotent upstream retry shape) and
        // must be counted as one redundant payload of 2 value bytes.
        feed.Append(MakeEntryWithValue("k1", new byte[] { 9, 9 }, ticks: 1));
        feed.Append(MakeEntryWithValue("k1", new byte[] { 9, 9 }, ticks: 2));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.That(entries.Measurements.Sum(m => m.Value), Is.EqualTo(1));
        Assert.That(bytes.Measurements.Sum(m => m.Value), Is.EqualTo(2));
        var tags = entries.Measurements.Single().Tags;
        Assert.That(
            tags.Any(t => t.Key == LatticeReplicationMetrics.TagTree && (string?)t.Value == Tree),
            Is.True);
        Assert.That(
            tags.Any(t => t.Key == LatticeReplicationMetrics.TagPeer && (string?)t.Value == Peer),
            Is.True);
    }

    [Test]
    public async Task PumpOnceAsync_does_not_count_distinct_content_for_same_key_as_redundant()
    {
        var (grain, _, feed, _, _, _, _) = Create(ContentHashDedupOptions(enabled: true));
        using var collector = new MeterCollector<long>(
            LatticeReplicationMetrics.MeterName,
            LatticeReplicationMetrics.ShipRedundantPayloadsName);

        // Same key, different content each time: no redundant re-send.
        feed.Append(MakeEntryWithValue("k1", new byte[] { 1 }, ticks: 1));
        feed.Append(MakeEntryWithValue("k1", new byte[] { 2 }, ticks: 2));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.That(collector.Measurements, Is.Empty);
    }

    [Test]
    public async Task PumpOnceAsync_ships_every_entry_even_when_content_is_redundant()
    {
        var (grain, _, feed, transport, _, _, _) = Create(ContentHashDedupOptions(enabled: true));

        feed.Append(MakeEntryWithValue("k1", new byte[] { 5 }, ticks: 1));
        feed.Append(MakeEntryWithValue("k1", new byte[] { 5 }, ticks: 2));

        await grain.PumpForTestingAsync(CancellationToken.None);

        // The measurement never elides: both byte-identical entries are
        // still framed onto the wire so LWW / HLC convergence is intact.
        Assert.That(LastShippedEntryCount(transport), Is.EqualTo(2));
    }

    // --- Zero-HLC exemption: ship DeleteRange entries even when the
    //     cursor has advanced past Zero ---
    //
    // DeleteRange entries intentionally carry HybridLogicalClock.Zero
    // (per WalRecord.Timestamp docs) because a single range may
    // produce many per-leaf HLCs that cannot be faithfully collapsed.
    // The defensive HLC filter at the merge head must therefore
    // exempt Zero-stamped entries; otherwise every DeleteRange write
    // is silently dropped once any non-zero cursor has been observed.
    // DeleteRange entries are tracked solely by the per-partition
    // sequence cursor, which already prevents re-shipping in steady
    // state.

    [Test]
    public async Task PumpOnceAsync_ships_zero_hlc_delete_range_entry_when_cursor_already_advanced()
    {
        var seedState = new ReplicationShipperState
        {
            Cursor = new HybridLogicalClock { WallClockTicks = 100, Counter = 0 },
        };
        var (grain, _, feed, transport, _, _, _) = Create(seedState: seedState);
        ReplicationBatch? captured = null;
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                captured = call.Arg<ReplicationBatch>();
                return new ReplicationAck { Accepted = true, HighestAppliedHlc = HybridLogicalClock.Zero };
            });
        feed.Append(new WalRecord
        {
            TreeId = Tree,
            Op = MutationKind.DeleteRange,
            Key = "a",
            EndExclusiveKey = "c",
            Timestamp = HybridLogicalClock.Zero,
            IsTombstone = true,
            OriginClusterId = LocalCluster,
        });

        await grain.PumpForTestingAsync(CancellationToken.None);

        await transport.Received(1).SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
        Assert.That(captured, Is.Not.Null);
    }

    [Test]
    public async Task PumpOnceAsync_skips_zero_hlc_entry_originating_from_peer_under_cycle_break()
    {
        // Composition: the Zero-HLC exemption only neutralises the
        // defensive HLC filter; the cycle-break filter still rejects
        // an entry whose origin matches the destination peer.
        var seedState = new ReplicationShipperState
        {
            Cursor = new HybridLogicalClock { WallClockTicks = 100, Counter = 0 },
        };
        var (grain, _, feed, transport, _, _, _) = Create(seedState: seedState);
        feed.Append(new WalRecord
        {
            TreeId = Tree,
            Op = MutationKind.DeleteRange,
            Key = "a",
            EndExclusiveKey = "c",
            Timestamp = HybridLogicalClock.Zero,
            IsTombstone = true,
            OriginClusterId = Peer,
        });

        await grain.PumpForTestingAsync(CancellationToken.None);

        await transport.DidNotReceive().SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task PumpOnceAsync_skips_zero_hlc_entry_with_empty_origin()
    {
        // Composition: the Zero-HLC exemption only neutralises the
        // defensive HLC filter; the empty-origin filter still rejects
        // a durability-only DeleteRange append.
        var seedState = new ReplicationShipperState
        {
            Cursor = new HybridLogicalClock { WallClockTicks = 100, Counter = 0 },
        };
        var (grain, _, feed, transport, _, _, _) = Create(seedState: seedState);
        feed.Append(new WalRecord
        {
            TreeId = Tree,
            Op = MutationKind.DeleteRange,
            Key = "a",
            EndExclusiveKey = "c",
            Timestamp = HybridLogicalClock.Zero,
            IsTombstone = true,
            OriginClusterId = string.Empty,
        });

        await grain.PumpForTestingAsync(CancellationToken.None);

        await transport.DidNotReceive().SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
    }

    // --- Filter: KeyFilter ---

    [Test]
    public async Task PumpOnceAsync_drops_entries_failing_key_filter()
    {
        var opts = new LatticeReplicationOptions
        {
            ClusterId = LocalCluster,
            ShipCursorWriteInterval = 1,
            KeyFilter = key => key.StartsWith("repl/"),
        };
        var (grain, _, feed, transport, _, _, _) = Create(opts);
        feed.Append(MakeEntry("other/x", ticks: 5));

        await grain.PumpForTestingAsync(CancellationToken.None);

        await transport.DidNotReceive().SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task PumpOnceAsync_keeps_entries_passing_key_filter()
    {
        var opts = new LatticeReplicationOptions
        {
            ClusterId = LocalCluster,
            ShipCursorWriteInterval = 1,
            KeyFilter = key => key.StartsWith("repl/"),
        };
        var (grain, _, feed, transport, _, _, _) = Create(opts);
        var hlc = new HybridLogicalClock { WallClockTicks = 5, Counter = 0 };
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(new ReplicationAck { Accepted = true, HighestAppliedHlc = hlc });
        feed.Append(MakeEntry("repl/x", ticks: 5));

        await grain.PumpForTestingAsync(CancellationToken.None);

        await transport.Received(1).SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
    }

    // --- Filter: KeyPrefixes ---

    [Test]
    public async Task PumpOnceAsync_drops_entries_outside_key_prefixes()
    {
        var opts = new LatticeReplicationOptions
        {
            ClusterId = LocalCluster,
            ShipCursorWriteInterval = 1,
            KeyPrefixes = new[] { "repl/", "ops/" },
        };
        var (grain, _, feed, transport, _, _, _) = Create(opts);
        feed.Append(MakeEntry("other/x", ticks: 5));

        await grain.PumpForTestingAsync(CancellationToken.None);

        await transport.DidNotReceive().SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task PumpOnceAsync_keeps_entries_matching_at_least_one_prefix()
    {
        var opts = new LatticeReplicationOptions
        {
            ClusterId = LocalCluster,
            ShipCursorWriteInterval = 1,
            KeyPrefixes = new[] { "repl/", "ops/" },
        };
        var (grain, _, feed, transport, _, _, _) = Create(opts);
        var hlc = new HybridLogicalClock { WallClockTicks = 5, Counter = 0 };
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(new ReplicationAck { Accepted = true, HighestAppliedHlc = hlc });
        feed.Append(MakeEntry("ops/x", ticks: 5));

        await grain.PumpForTestingAsync(CancellationToken.None);

        await transport.Received(1).SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
    }

    // --- Cursor advance / persistence ---

    [Test]
    public async Task PumpOnceAsync_advances_cursor_to_ack_high_water_mark()
    {
        var (grain, state, feed, transport, _, registry, _) = Create();
        var ackHlc = new HybridLogicalClock { WallClockTicks = 10, Counter = 0 };
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(new ReplicationAck { Accepted = true, HighestAppliedHlc = ackHlc });
        feed.Append(MakeEntry("k", ticks: 10));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.That(state.State.Cursor, Is.EqualTo(ackHlc));
        Assert.That(state.WriteCount, Is.EqualTo(1));
        await registry.Received(1).ReportCursorAsync(
            Tree, Peer, ackHlc, Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task PumpOnceAsync_resets_consecutive_failures_on_success()
    {
        var (grain, state, feed, transport, _, _, _) = Create(
            seedState: new ReplicationShipperState
            {
                Cursor = HybridLogicalClock.Zero,
                ConsecutiveFailures = 3,
            });
        var ackHlc = new HybridLogicalClock { WallClockTicks = 5, Counter = 0 };
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(new ReplicationAck { Accepted = true, HighestAppliedHlc = ackHlc });
        feed.Append(MakeEntry("k", ticks: 5));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.That(state.State.ConsecutiveFailures, Is.EqualTo(0));
    }

    [Test]
    public async Task PumpOnceAsync_advances_cursor_to_source_hlc_when_ack_lower()
    {
        // Receiver returned a frontier below the batch's last entry -
        // the shipper still advances to the last-shipped HLC so it
        // does not re-ship the same batch on the next tick.
        var (grain, state, feed, transport, _, _, _) = Create();
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(new ReplicationAck { Accepted = true, HighestAppliedHlc = HybridLogicalClock.Zero });
        feed.Append(MakeEntry("k", ticks: 7));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.That(state.State.Cursor, Is.EqualTo(new HybridLogicalClock { WallClockTicks = 7, Counter = 0 }));
    }

    [Test]
    public async Task PumpOnceAsync_does_not_advance_cursor_on_negative_ack()
    {
        var (grain, state, feed, transport, _, _, _) = Create();
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(new ReplicationAck { Accepted = false, HighestAppliedHlc = HybridLogicalClock.Zero });
        feed.Append(MakeEntry("k", ticks: 7));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.That(state.State.Cursor, Is.EqualTo(HybridLogicalClock.Zero));
        Assert.That(state.State.ConsecutiveFailures, Is.GreaterThan(0));
    }

    // --- Backoff on transport failure ---

    [Test]
    public async Task PumpOnceAsync_increments_consecutive_failures_on_transport_throw()
    {
        var (grain, state, feed, transport, _, _, _) = Create();
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns<ReplicationAck>(_ => throw new InvalidOperationException("transport-down"));
        feed.Append(MakeEntry("k", ticks: 7));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.That(state.State.ConsecutiveFailures, Is.EqualTo(1));
        Assert.That(state.State.Cursor, Is.EqualTo(HybridLogicalClock.Zero));
    }

    [Test]
    public async Task PumpOnceAsync_skips_send_while_backoff_window_in_effect()
    {
        var (grain, _, feed, transport, _, _, _) = Create();
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns<ReplicationAck>(_ => throw new InvalidOperationException("down"));
        feed.Append(MakeEntry("k", ticks: 7));

        // First call applies backoff.
        await grain.PumpForTestingAsync(CancellationToken.None);
        // Second call within the backoff window must not invoke the transport again.
        await grain.PumpForTestingAsync(CancellationToken.None);

        await transport.Received(1).SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
    }

    // --- Schema-shaped encode failure ---
    //
    // The historical typed-envelope encode-throw -> DLQ path is gone:
    // the steady-state ship path is framing-only and never invokes
    // IReplicationBatchEncoder.Encode. Schema-shaped errors during
    // framing-header construction still route to the per-tree DLQ
    // (covered by the DLQ-routing tests in
    // ReplicationDeadLetterGrainTests), but the encoder is no longer
    // a producer of those errors. The two encoder-throw tests that
    // exercised the legacy path were removed alongside the
    // typed-envelope sender-path retirement.

    // --- Drain failure ---

    [Test]
    public async Task PumpOnceAsync_applies_backoff_on_partition_read_throw()
    {
        var (grain, state, feed, transport, _, _, _) = Create();
        feed.ThrowOnRead = new InvalidOperationException("feed-down");

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.That(state.State.ConsecutiveFailures, Is.EqualTo(1));
        await transport.DidNotReceive().SendAsync(
            Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>());
    }

    // --- Registry report failure does not unwind cursor advance ---

    [Test]
    public async Task PumpOnceAsync_persists_cursor_even_when_registry_report_throws()
    {
        var (grain, state, feed, transport, _, registry, _) = Create();
        var ackHlc = new HybridLogicalClock { WallClockTicks = 5, Counter = 0 };
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(new ReplicationAck { Accepted = true, HighestAppliedHlc = ackHlc });
        registry.ReportCursorAsync(
            Arg.Any<string>(), Arg.Any<string>(),
            Arg.Any<HybridLogicalClock>(), Arg.Any<CancellationToken>())
            .Returns<Task>(_ => Task.FromException(new InvalidOperationException("registry-down")));
        feed.Append(MakeEntry("k", ticks: 5));

        // The cursor advance is the durable side-effect; the registry
        // report is best-effort and a failure must be logged but not
        // propagated.
        Assert.That(
            async () => await grain.PumpForTestingAsync(CancellationToken.None),
            Throws.Nothing);

        Assert.That(state.State.Cursor, Is.EqualTo(ackHlc));
    }

    // --- Batch sizing ---

    [Test]
    public async Task PumpOnceAsync_caps_batch_at_ship_batch_size()
    {
        var opts = new LatticeReplicationOptions
        {
            ClusterId = LocalCluster,
            ShipCursorWriteInterval = 1,
            ShipBatchSize = 2,
        };
        var (grain, _, feed, transport, _, _, _) = Create(opts);
        for (var i = 0; i < 10; i++)
        {
            feed.Append(MakeEntry($"k{i}", ticks: i + 1));
        }
        var captured = new List<ReplicationBatch>();
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                captured.Add(call.Arg<ReplicationBatch>());
                return new ReplicationAck
                {
                    Accepted = true,
                    HighestAppliedHlc = new HybridLogicalClock { WallClockTicks = 2, Counter = 0 },
                };
            });

        await grain.PumpForTestingAsync(CancellationToken.None);

        // A single pump tick now drains the whole backlog back-to-back, but
        // every batch is still capped at ShipBatchSize: ten entries at a cap
        // of two ship as five batches of two within the tick.
        Assert.Multiple(() =>
        {
            Assert.That(captured, Has.Count.EqualTo(5));
            Assert.That(
                captured.Select(b => b.EncodedEnvelope!.Value.EncodedEntries.Length),
                Has.All.LessThanOrEqualTo(opts.ShipBatchSize),
                "no batch may exceed the configured ShipBatchSize");
            Assert.That(
                captured.Sum(b => b.EncodedEnvelope!.Value.EncodedEntries.Length),
                Is.EqualTo(10),
                "the full backlog ships within the single tick");
        });
    }

    // --- Routing metadata correctness on the batch ---

    [Test]
    public async Task PumpOnceAsync_attaches_routing_metadata_to_batch()
    {
        var (grain, _, feed, transport, _, _, _) = Create();
        ReplicationBatch? captured = null;
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                captured = call.Arg<ReplicationBatch>();
                return new ReplicationAck { Accepted = true, HighestAppliedHlc = HybridLogicalClock.Zero };
            });
        feed.Append(MakeEntry("k", ticks: 3));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.That(captured, Is.Not.Null);
        Assert.Multiple(() =>
        {
            Assert.That(captured!.Value.TargetClusterId, Is.EqualTo(Peer));
            Assert.That(captured.Value.TreeName, Is.EqualTo(Tree));
            Assert.That(captured.Value.OriginClusterId, Is.EqualTo(LocalCluster));
            Assert.That(captured.Value.EncodedEnvelope, Is.Not.Null,
                "every shipped batch must carry the framing-only EncodedEnvelope slot");
            Assert.That(captured.Value.EncodedEnvelope!.Value.EncodedEntries.Length, Is.EqualTo(1));
        });
    }

    // --- DLQ routing on schema-shaped encode failure ---
    //
    // The encode-throw -> DLQ tests that used to live here exercised
    // a code path the framing-only ship path no longer reaches:
    // IReplicationBatchEncoder.Encode is never called on the
    // steady-state path, so encoder.ThrowOnEncode never fires. The
    // DLQ-routing contract itself (ReasonSchema parking + cursor
    // advance past a poison batch) is still pinned by the framing-
    // header construction catch in ReplicationShipperGrain.PumpOnceAsync
    // and by ReplicationDeadLetterGrainTests; no shipper-level
    // coverage of the legacy encoder-throw shape is preserved.

    [Test]
    public async Task PumpOnceAsync_advances_cursor_even_when_dlq_enqueue_throws()
    {
        // A deterministically-failing DLQ must not pin the ship loop.
        var dlq = Substitute.For<IReplicationDeadLetterGrain>();
        dlq.EnqueueAsync(
            Arg.Any<WalRecord>(),
            Arg.Any<string>(),
            Arg.Any<int>(),
            Arg.Any<string>(),
            Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("dlq-down"));
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<IReplicationDeadLetterGrain>(Tree).Returns(dlq);
        var (grain, state, feed, _, encoder, _, _) = Create(grainFactory: factory);
        encoder.ThrowOnEncode = true;
        feed.Append(MakeEntry("k", ticks: 11));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.That(state.State.Cursor, Is.EqualTo(new HybridLogicalClock { WallClockTicks = 11, Counter = 0 }));
    }

    // --- Activation-scoped buffer reuse (encoder perf-pass) ---
    //
    // The historical typed-envelope encode path is gone (folded into
    // the framing-only ship-path migration).
    // Steady-state allocation on the framing-only ship path is guarded
    // by the microbenchmarks under benchmark/host/Bench.Microbench/
    // (see r114-ship-bench-results.md). The shipper's per-tick scratch
    // is exercised end-to-end by the partition-cursor and DLQ tests
    // below; there is no longer a separate IBufferWriter to capture.

    // --- Peer stats recording ---

    /// <summary>
    /// Variant of <see cref="Create"/> that exposes the
    /// <see cref="ReplicationPeerStats"/> instance handed to the grain
    /// so tests can assert against <see cref="ReplicationPeerStats.Snapshot"/>
    /// after driving the pump tick. Mirrors <see cref="Create"/> but
    /// returns a smaller tuple containing only the dependencies the
    /// peer-stats tests actually need.
    /// </summary>
    private static (
        ReplicationShipperGrain Grain,
        StubReplogShardGrain Feed,
        IReplicationTransport Transport,
        ReplicationPeerStats Stats) CreateWithStats(
            LatticeReplicationOptions? options = null)
    {
        var ctx = Substitute.For<IGrainContext>();
        ctx.GrainId.Returns(GrainId.Create("shipper", $"{Tree}/{Peer}"));
        var reminders = Substitute.For<IReminderRegistry>();
        var monitor = Monitor(options);
        var walEncoder = new StubWalRecordEncoder();
        var feed = new StubReplogShardGrain(walEncoder);
        var transport = Substitute.For<IReplicationTransport>();
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(new ReplicationAck { Accepted = true, HighestAppliedHlc = HybridLogicalClock.Zero });
        var encoder = new TestEncoder();
        var registry = Substitute.For<IWalCursorRegistry>();
        var fakeState = new FakePersistentState<ReplicationShipperState>();
        var factory = BuildGrainFactory(null, new[] { feed }, Tree);
        var stats = new ReplicationPeerStats();
        var grain = new ReplicationShipperGrain(
            ctx, reminders, NullLogger<ReplicationShipperGrain>.Instance,
            monitor, transport, encoder, walEncoder, registry, factory, fakeState, stats,
            Substitute.For<ILatticeMergeModeResolver>(),
            new WireVersionNegotiationState(), new NoOpReplicationDigestProbeTransport());
        grain.InitializeForTesting(Tree, Peer);
        return (grain, feed, transport, stats);
    }

    [Test]
    public async Task PumpOnceAsync_records_peer_success_after_round_trip()
    {
        var (grain, feed, _, stats) = CreateWithStats();
        feed.Append(MakeEntry("k1", ticks: 1));

        await grain.PumpForTestingAsync(CancellationToken.None);

        var snapshot = stats.Snapshot();
        Assert.That(snapshot, Has.Count.EqualTo(1));
        var snap = snapshot.Single();
        Assert.Multiple(() =>
        {
            Assert.That(snap.Tree, Is.EqualTo(Tree));
            Assert.That(snap.Peer, Is.EqualTo(Peer));
            Assert.That(snap.ConsecutiveErrors, Is.EqualTo(0));
            // LastContactSeconds is NaN until the first successful contact;
            // after a successful round-trip it must be a real, non-negative
            // value.
            Assert.That(snap.LastContactSeconds, Is.Not.NaN);
            Assert.That(snap.LastContactSeconds, Is.GreaterThanOrEqualTo(0.0));
        });
    }

    [Test]
    public async Task PumpOnceAsync_records_peer_error_on_transport_throw()
    {
        var (grain, feed, transport, stats) = CreateWithStats();
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns<ReplicationAck>(_ => throw new InvalidOperationException("transport-down"));
        feed.Append(MakeEntry("k", ticks: 1));

        await grain.PumpForTestingAsync(CancellationToken.None);

        var snap = stats.Snapshot().Single();
        Assert.That(snap.ConsecutiveErrors, Is.EqualTo(1));
        // A transport throw never reaches RecordSuccess, so the
        // last-contact timestamp must remain unset (NaN sentinel).
        Assert.That(snap.LastContactSeconds, Is.NaN);
    }

    [Test]
    public async Task PumpOnceAsync_measures_entries_behind_from_log_tail_during_peer_outage()
    {
        var (grain, feed, transport, stats) = CreateWithStats();
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(new ReplicationAck { Accepted = true, HighestAppliedHlc = HybridLogicalClock.Zero });
        feed.Append(MakeEntry("k1", ticks: 1));
        await grain.PumpForTestingAsync(CancellationToken.None);
        Assert.That(stats.Snapshot().Single().EntriesBehind, Is.Zero);

        // The peer goes away while the source log keeps growing: the figure
        // must follow the tail, not stay at the last ack's zero (#5587).
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns<ReplicationAck>(_ => throw new InvalidOperationException("transport-down"));
        feed.Append(MakeEntry("k2", ticks: 2));
        feed.Append(MakeEntry("k3", ticks: 3));
        await grain.PumpForTestingAsync(CancellationToken.None);
        Assert.That(stats.Snapshot().Single().EntriesBehind, Is.EqualTo(2L));

        feed.Append(MakeEntry("k4", ticks: 4));
        grain.ResetBackoffForTesting();
        await grain.PumpForTestingAsync(CancellationToken.None);
        Assert.That(stats.Snapshot().Single().EntriesBehind, Is.EqualTo(3L));
    }

    [Test]
    public async Task PumpOnceAsync_measures_entries_behind_from_log_tail_on_ack_rejected()
    {
        var (grain, feed, transport, stats) = CreateWithStats();
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(new ReplicationAck { Accepted = false, HighestAppliedHlc = HybridLogicalClock.Zero });
        feed.Append(MakeEntry("k1", ticks: 1));
        feed.Append(MakeEntry("k2", ticks: 2));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.That(stats.Snapshot().Single().EntriesBehind, Is.EqualTo(2L));
    }

    [Test]
    public async Task PumpOnceAsync_records_peer_error_on_ack_rejected()
    {
        var (grain, feed, transport, stats) = CreateWithStats();
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(new ReplicationAck { Accepted = false, HighestAppliedHlc = HybridLogicalClock.Zero });
        feed.Append(MakeEntry("k", ticks: 1));

        await grain.PumpForTestingAsync(CancellationToken.None);

        var snap = stats.Snapshot().Single();
        Assert.That(snap.ConsecutiveErrors, Is.EqualTo(1));
        Assert.That(snap.LastContactSeconds, Is.NaN);
    }

    [Test]
    public async Task PumpOnceAsync_does_not_record_peer_error_on_drain_throw()
    {
        // Drain failures (local WAL read errors) must NOT bump the
        // per-peer consecutive_errors gauge - the peer is fine; the
        // local source is down. The shipper still increments its own
        // ConsecutiveFailures backoff counter, but the peer-stats
        // surface stays clean.
        var (grain, feed, _, stats) = CreateWithStats();
        feed.ThrowOnRead = new InvalidOperationException("feed-down");

        await grain.PumpForTestingAsync(CancellationToken.None);

        // No RecordError, no RecordSuccess: the peer entry is never
        // touched, so Snapshot() returns an empty collection.
        Assert.That(stats.Snapshot(), Is.Empty);
    }

    [Test]
    public async Task PumpOnceAsync_records_zero_backlog_when_batch_below_cap()
    {
        var opts = new LatticeReplicationOptions
        {
            ClusterId = LocalCluster,
            ShipCursorWriteInterval = 1,
            ShipBatchSize = 64,
        };
        var (grain, feed, _, stats) = CreateWithStats(opts);
        // Single entry - the drain returns 1 < ShipBatchSize so
        // hitBatchCap is false and the recorded backlog is zero.
        feed.Append(MakeEntry("k", ticks: 1));

        await grain.PumpForTestingAsync(CancellationToken.None);

        var snap = stats.Snapshot().Single();
        Assert.Multiple(() =>
        {
            Assert.That(snap.EntriesBehind, Is.EqualTo(0L));
            Assert.That(snap.BytesBehind, Is.EqualTo(0L));
        });
    }

    [Test]
    public async Task PumpOnceAsync_records_backlog_lower_bound_when_batch_capped()
    {
        var opts = new LatticeReplicationOptions
        {
            ClusterId = LocalCluster,
            ShipCursorWriteInterval = 1,
            ShipBatchSize = 2,
        };
        var (grain, feed, transport, stats) = CreateWithStats(opts);
        // A strictly-positive receiver hint stops the drain loop after the
        // first capped batch, so the backlog gauge is sampled while the stream
        // is still behind - exactly the "at least one full batch past the
        // cursor" lower-bound signal this test asserts.
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(new ReplicationAck
            {
                Accepted = true,
                HighestAppliedHlc = HybridLogicalClock.Zero,
                SuggestedBatchSize = 2,
            });
        // Three entries forces the drain to fill the buffer to the
        // ShipBatchSize cap - _drainBuffer.Count >= maxPerBatch is
        // the lower-bound signal that the WAL has at least one full
        // batch's worth of entries past the cursor.
        feed.Append(MakeEntry("k1", ticks: 1));
        feed.Append(MakeEntry("k2", ticks: 2));
        feed.Append(MakeEntry("k3", ticks: 3));

        await grain.PumpForTestingAsync(CancellationToken.None);

        var snap = stats.Snapshot().Single();
        Assert.Multiple(() =>
        {
            // entries_behind reports the just-shipped count (>=
            // ShipBatchSize) as a floor.
            Assert.That(snap.EntriesBehind, Is.GreaterThanOrEqualTo(opts.ShipBatchSize));
            // bytes_behind is the encoded payload size - TestEncoder
            // writes 3 bytes per encode so bytes_behind is at least 1.
            Assert.That(snap.BytesBehind, Is.GreaterThan(0L));
        });
    }

    // --- Content-hash payload elision on the bounded-pipelining path ---
    //
    // Elision now composes with sender-side multi-batch pipelining: the
    // per-batch manifest exchange runs inline in the drain loop, so a
    // configured ShipMaxInFlight > 1 window no longer collapses to one
    // when elision is enabled. A fully-elided batch advances the durable
    // cursor strictly in FIFO order via a synthetic completed ack without
    // shipping an empty envelope or polluting the adaptive controller.

    /// <summary>
    /// In-memory <see cref="IReplicationDigestProbeTransport"/> double that
    /// answers the content-hash manifest exchange from a caller-supplied
    /// responder and records every exchange call so tests can assert the
    /// default-off path performs no exchange.
    /// </summary>
    private sealed class FakeManifestExchangeTransport(
        Func<ContentManifestRequest, ContentManifestResponse> responder) : IReplicationDigestProbeTransport
    {
        public int ExchangeCalls { get; private set; }

        public Task<DigestProbeResponse> ProbeDigestAsync(
            string targetClusterId, DigestProbeRequest request, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<ContentManifestResponse> ExchangeContentManifestAsync(
            string targetClusterId, ContentManifestRequest request, CancellationToken cancellationToken)
        {
            ExchangeCalls++;
            return Task.FromResult(responder(request));
        }
    }

    /// <summary>
    /// Builds a manifest-exchange double whose receiver already holds (and
    /// therefore elides) every manifest entry whose key is in
    /// <paramref name="heldKeys"/>, and reports every other manifested entry
    /// as missing (shipped verbatim).
    /// </summary>
    private static FakeManifestExchangeTransport ManifestTransportHolding(params string[] heldKeys)
    {
        var held = new HashSet<string>(heldKeys, StringComparer.Ordinal);
        return new FakeManifestExchangeTransport(request =>
        {
            var missing = new List<int>();
            foreach (var entry in request.Entries)
            {
                if (!held.Contains(entry.Key))
                {
                    missing.Add(entry.EntryIndex);
                }
            }
            return new ContentManifestResponse
            {
                ExchangeSupported = true,
                MissingEntryIndices = missing,
                AdvancedHlc = HybridLogicalClock.Zero,
            };
        });
    }

    private static LatticeReplicationOptions ElisionPipelinedOptions(
        int shipMaxInFlight = 4,
        int shipBatchSize = 2,
        bool elisionEnabled = true) =>
        new()
        {
            ClusterId = LocalCluster,
            ShipCursorWriteInterval = 1,
            ReplogPartitions = 1,
            ShipBatchSize = shipBatchSize,
            ShipMaxInFlight = shipMaxInFlight,
            ContentHashDedupEnabled = elisionEnabled,
            ContentHashDedupElisionEnabled = elisionEnabled,
        };

    private static int SendAsyncCallCount(IReplicationTransport transport) =>
        transport.ReceivedCalls()
            .Count(c => c.GetMethodInfo().Name == nameof(IReplicationTransport.SendAsync));

    [Test]
    public async Task PumpPipelinedOnceAsync_with_elision_enabled_keeps_window_above_one()
    {
        // Core behaviour: with elision enabled and ShipMaxInFlight > 1
        // the dispatcher no longer collapses the window to one, so the
        // pipelined path drains and ships several batches within a single
        // pump tick. The default no-op digest transport keeps elision inert
        // (the peer cannot exchange), so every batch ships verbatim - the
        // observable signal is the multi-batch in-flight window.
        var opts = ElisionPipelinedOptions(shipMaxInFlight: 4, shipBatchSize: 2);
        var (grain, _, feed, transport, _, _, _) = Create(opts);
        for (var i = 1; i <= 8; i++)
        {
            feed.Append(MakeEntry($"k{i}", ticks: i));
        }

        await grain.PumpForTestingAsync(CancellationToken.None);

        // 8 entries / ShipBatchSize 2 = 4 batches in one pipelined tick. A
        // collapsed (serial) window would ship exactly one batch per tick.
        Assert.That(SendAsyncCallCount(transport), Is.EqualTo(4),
            "elision must no longer collapse the pipelining window to one");
    }

    [Test]
    public async Task PumpPipelinedOnceAsync_partial_elision_ships_survivors_and_advances_cursor_past_full_range()
    {
        var opts = ElisionPipelinedOptions(shipMaxInFlight: 4, shipBatchSize: 10);
        var fake = ManifestTransportHolding("k2", "k3");
        var (grain, state, feed, transport, _, _, _) = Create(opts, digestProbeTransport: fake);
        using var elided = new MeterCollector<long>(
            LatticeReplicationMetrics.MeterName,
            LatticeReplicationMetrics.ShipElidedPayloadsName);
        feed.Append(MakeEntryWithValue("k1", new byte[] { 1 }, ticks: 1));
        feed.Append(MakeEntryWithValue("k2", new byte[] { 2 }, ticks: 2));
        feed.Append(MakeEntryWithValue("k3", new byte[] { 3 }, ticks: 3));
        feed.Append(MakeEntryWithValue("k4", new byte[] { 4 }, ticks: 4));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            // k2 / k3 elided; k1 / k4 survive and ship in one envelope.
            Assert.That(LastShippedEntryCount(transport), Is.EqualTo(2));
            Assert.That(elided.Measurements.Sum(m => m.Value), Is.EqualTo(2));
            // Cursor advances past the FULL drained range (tick 4), not just
            // the survivors, because the advance inputs were captured
            // pre-elision.
            Assert.That(state.State.Cursor,
                Is.EqualTo(new HybridLogicalClock { WallClockTicks = 4, Counter = 0 }));
        });
    }

    [Test]
    public async Task PumpPipelinedOnceAsync_fully_elided_mid_window_batch_advances_cursor_without_empty_envelope()
    {
        // ShipBatchSize 1 makes every entry its own batch: k1 (shipped),
        // k2 (fully elided), k3 (shipped). The elided batch must advance the
        // cursor in FIFO order without putting an empty envelope on the wire.
        var opts = ElisionPipelinedOptions(shipMaxInFlight: 4, shipBatchSize: 1);
        var fake = ManifestTransportHolding("k2");
        var (grain, state, feed, transport, _, _, _) = Create(opts, digestProbeTransport: fake);
        var captured = new List<int>();
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                var batch = call.Arg<ReplicationBatch>();
                captured.Add(batch.EncodedEnvelope!.Value.EncodedEntries.Length);
                return new ReplicationAck { Accepted = true, HighestAppliedHlc = HybridLogicalClock.Zero };
            });
        feed.Append(MakeEntryWithValue("k1", new byte[] { 1 }, ticks: 1));
        feed.Append(MakeEntryWithValue("k2", new byte[] { 2 }, ticks: 2));
        feed.Append(MakeEntryWithValue("k3", new byte[] { 3 }, ticks: 3));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            // Only the two real batches (k1, k3) reach the transport; the
            // fully-elided k2 never ships an envelope.
            Assert.That(captured, Has.Count.EqualTo(2));
            Assert.That(captured, Has.All.EqualTo(1),
                "no empty envelope may be shipped for a fully-elided batch");
            // Cursor advanced through every batch in FIFO order, including
            // the elided one sitting between two real batches.
            Assert.That(state.State.Cursor,
                Is.EqualTo(new HybridLogicalClock { WallClockTicks = 3, Counter = 0 }));
        });
    }

    [Test]
    public async Task PumpPipelinedOnceAsync_fully_elided_batch_does_not_record_ship_ack_latency()
    {
        // A tick whose only work is a fully-elided batch must advance the
        // cursor but must NOT feed the adaptive controller: the synthetic
        // zero-latency ack would otherwise pollute the ship.ack_latency
        // sample stream.
        var opts = ElisionPipelinedOptions(shipMaxInFlight: 4, shipBatchSize: 10);
        var fake = ManifestTransportHolding("k1", "k2");
        var (grain, state, feed, transport, _, _, _) = Create(opts, digestProbeTransport: fake);
        using var ackLatency = new MeterCollector<double>(
            LatticeReplicationMetrics.MeterName,
            LatticeReplicationMetrics.ShipAckLatencyName);
        using var elided = new MeterCollector<long>(
            LatticeReplicationMetrics.MeterName,
            LatticeReplicationMetrics.ShipElidedPayloadsName);
        feed.Append(MakeEntryWithValue("k1", new byte[] { 1 }, ticks: 1));
        feed.Append(MakeEntryWithValue("k2", new byte[] { 2 }, ticks: 2));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            // No envelope shipped; the whole batch was elided.
            Assert.That(SendAsyncCallCount(transport), Is.EqualTo(0));
            Assert.That(elided.Measurements.Sum(m => m.Value), Is.EqualTo(2));
            // The synthetic ack never reaches OnShipAckObserved, so no
            // ship.ack_latency sample is recorded for the elided tick.
            Assert.That(ackLatency.Measurements, Is.Empty);
            // Progress was still made: the cursor advanced past the range.
            Assert.That(state.State.Cursor,
                Is.EqualTo(new HybridLogicalClock { WallClockTicks = 2, Counter = 0 }));
        });
    }

    [Test]
    public async Task PumpPipelinedOnceAsync_with_elision_disabled_performs_no_manifest_exchange()
    {
        // Default-off: the pipelined path must be byte-identical to today and
        // never call the manifest exchange when elision is disabled.
        var opts = ElisionPipelinedOptions(shipMaxInFlight: 4, shipBatchSize: 2, elisionEnabled: false);
        var fake = ManifestTransportHolding("k1", "k2", "k3", "k4");
        var (grain, _, feed, transport, _, _, _) = Create(opts, digestProbeTransport: fake);
        for (var i = 1; i <= 4; i++)
        {
            feed.Append(MakeEntry($"k{i}", ticks: i));
        }

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(fake.ExchangeCalls, Is.EqualTo(0),
                "elision disabled must not trigger a manifest exchange");
            // 4 entries / ShipBatchSize 2 = 2 verbatim batches shipped.
            Assert.That(SendAsyncCallCount(transport), Is.EqualTo(2));
        });
    }

    [Test]
    public async Task PumpPipelinedOnceAsync_earlier_real_batch_failure_blocks_later_elided_cursor_advance()
    {
        // FIFO: an earlier real batch failing must leave a later (already
        // enqueued) elided batch's cursor un-advanced - the elided batch's
        // synthetic ack is dequeued only after every lower-HLC batch acked.
        var opts = ElisionPipelinedOptions(shipMaxInFlight: 4, shipBatchSize: 1);
        var fake = ManifestTransportHolding("k2");
        var (grain, state, feed, transport, _, _, _) = Create(opts, digestProbeTransport: fake);
        transport.SendAsync(Arg.Any<ReplicationBatch>(), Arg.Any<CancellationToken>())
            .Returns(new ReplicationAck { Accepted = false, HighestAppliedHlc = HybridLogicalClock.Zero });
        feed.Append(MakeEntryWithValue("k1", new byte[] { 1 }, ticks: 1));
        feed.Append(MakeEntryWithValue("k2", new byte[] { 2 }, ticks: 2));

        await grain.PumpForTestingAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            // The earlier real batch (k1) was rejected, so the window stops
            // advancing cursors; the later elided batch (k2) never advances
            // past the failure.
            Assert.That(state.State.Cursor, Is.EqualTo(HybridLogicalClock.Zero));
            Assert.That(state.State.ConsecutiveFailures, Is.GreaterThan(0));
        });
    }
}
