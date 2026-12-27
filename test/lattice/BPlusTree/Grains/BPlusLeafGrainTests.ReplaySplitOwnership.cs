using System.Text;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

public partial class BPlusLeafGrainTests
{
    /// <summary>
    /// A slice of the log is read, a division moves the rows, and only then is the slice applied. That can happen to a read that a
    /// delete waits for. An ordinary drive is stopped before the first row leaves (issue #7047), and applies nothing of its slice.
    /// In production the WAL clean-up asks a leaf that holds the log again, and so does the leaf's own timer; the second drive
    /// here stands for them. The end is the same.
    /// </summary>
    [TestCase(MutationKind.Set, false)]
    [TestCase(MutationKind.Delete, false)]
    [TestCase(MutationKind.Tombstone, false)]
    [TestCase(MutationKind.Set, true)]
    [TestCase(MutationKind.Delete, true)]
    [TestCase(MutationKind.Set, true, true)]
    [TestCase(MutationKind.Delete, true, true)]
    [TestCase(MutationKind.Set, true, true, true)]
    [TestCase(MutationKind.Delete, true, true, true)]
    [TestCase(MutationKind.Set, true, true, true, true)]
    [TestCase(MutationKind.Delete, true, true, true, true)]
    [TestCase(MutationKind.Set, false, false, false, false, true)]
    [TestCase(MutationKind.Delete, true, false, false, false, true)]
    [TestCase(MutationKind.Set, true, true, false, false, true)]
    [TestCase(MutationKind.Set, true, true, true, false, true)]
    [TestCase(MutationKind.Delete, true, true, true, true, true)]
    public async Task Resident_replay_does_not_restore_rows_moved_by_an_interleaved_split(
        MutationKind kind, bool prepared, bool preparedBeforeSplit = false, bool failFirstDelivery = false,
        bool coldRetry = false, bool ordinaryDrive = false)
    {
        var wal = new GrowingWal();
        var (siblingGrain, _, _, _) = CreateGrainWithMaterialiser(
            BuildCoordinator(head: 0),
            seedState: state => state.LowKeyInclusive = "k3");
        await ActivateAsync(siblingGrain);
        var sibling = Substitute.For<IBPlusLeafGrain, IGrainBase>();
        var siblingContext = Substitute.For<IGrainContext>();
        siblingContext.GrainId.Returns(GrainId.Create("leaf", Guid.NewGuid().ToString()));
        ((IGrainBase)sibling).GrainContext.Returns(siblingContext);
        var moved = new Dictionary<string, LwwValue<byte[]>>();
        sibling.MergeEntriesAsync(Arg.Any<Dictionary<string, LwwValue<byte[]>>>())
            .Returns(call =>
            {
                foreach (var (key, value) in call.Arg<Dictionary<string, LwwValue<byte[]>>>())
                    moved[key] = value;
                return siblingGrain.MergeEntriesAsync(call.Arg<Dictionary<string, LwwValue<byte[]>>>());
            });
        sibling.MarkSagaShadowAsync(Arg.Any<Guid>(), Arg.Any<IReadOnlyList<string>>())
            .Returns(call => siblingGrain.MarkSagaShadowAsync(call.Arg<Guid>(), call.Arg<IReadOnlyList<string>>()));
        var deliveries = 0;
        sibling.ApplyPreparedReplayCommitAsync(
                Arg.Any<Guid>(), Arg.Any<List<PendingMutationSnapshot>>(), Arg.Any<HybridLogicalClock>(), Arg.Any<int>())
            .Returns(async call =>
            {
                var failDelivery = failFirstDelivery && ++deliveries == 1;
                if (failDelivery && coldRetry)
                    throw new InvalidOperationException("The destination was unavailable before its WAL append.");
                await siblingGrain.ApplyPreparedReplayCommitAsync(
                    call.Arg<Guid>(), call.Arg<List<PendingMutationSnapshot>>(), call.Arg<HybridLogicalClock>(), call.Arg<int>());
                if (failDelivery)
                    throw new InvalidOperationException("The committed destination's reply was lost.");
            });
        var registry = Substitute.For<ITxRegistryGrain>();
        registry.GetStatusAsync(Arg.Any<Guid>()).Returns(Task.FromResult(TxStatus.Committed));
        registry.GetStatusForTerminalAsync(Arg.Any<Guid>()).Returns(Task.FromResult(TxStatus.Committed));
        registry.GetStatusForSettlementAsync(Arg.Any<Guid>()).Returns(TxStatus.Committed);
        void ConfigureFactory(IGrainFactory factory)
        {
            factory.GetGrain<IBPlusLeafGrain>(Arg.Any<Guid>()).Returns(sibling);
            factory.GetGrain<IBPlusLeafGrain>(Arg.Any<GrainId>()).Returns(sibling);
            factory.GetGrain<ITxRegistryGrain>(Arg.Any<string>()).Returns(registry);
        }
        var (grain, state, _, _) = CreateGrainWithMaterialiser(
            wal.Coordinator,
            seedState: static state => SeedFrontier(state, 0),
            maxLeafKeys: 4,
            configureGrainFactory: ConfigureFactory);
        wal.GrowTo(0);
        await ActivateAsync(grain);
        for (var i = 1; i <= 4; i++)
            await grain.SetAsync($"k{i}", Encoding.UTF8.GetBytes($"v{i}"));
        var transactionId = prepared ? Guid.NewGuid() : Guid.Empty;
        var prepareStamp = new HybridLogicalClock { WallClockTicks = DateTimeOffset.UtcNow.AddDays(1).Ticks };
        wal.GrowTo(prepared ? 6 : 5, offset => new LatticeMutation
        {
            TreeId = MaterialiserTreeId,
            Kind = offset == 6 ? MutationKind.TxCommit : kind,
            Key = offset == 6 ? string.Empty : $"k{offset}",
            Value = kind == MutationKind.Set ? Encoding.UTF8.GetBytes($"committed-v{offset}") : null,
            IsTombstone = kind is MutationKind.Delete or MutationKind.Tombstone,
            IsPrepared = prepared && offset != 6,
            TransactionId = transactionId,
            Timestamp = prepareStamp,
        });

        var reading = new TaskCompletionSource();
        var release = new TaskCompletionSource();
        var reads = 0;
        wal.MaxRecordsPerSlice = preparedBeforeSplit ? 5 : int.MaxValue;
        wal.OnRead = () =>
        {
            if (preparedBeforeSplit && ++reads == 1)
                return Task.CompletedTask;
            reading.TrySetResult();
            return release.Task;
        };
        var drive = ReadAsync();
        await reading.Task.WaitAsync(TimeSpan.FromSeconds(5));
        if (preparedBeforeSplit)
            Assert.That(await grain.GetPendingKeysViaCacheRefreshAsync(), Is.EquivalentTo(new[] { "k1", "k2", "k3", "k4", "k5" }));
        var expectedReplayStamps = new Dictionary<string, HybridLogicalClock>();
        try
        {
            // The read already selected the old ownership window. Complete a
            // real division before delivering that slice to the resident replay.
            var split = await grain.SetAsync("k5", Encoding.UTF8.GetBytes("v5"));
            Assert.Multiple(() =>
            {
                Assert.That(split, Is.Not.Null);
                Assert.That(state.State.HighKeyExclusive, Is.EqualTo("k3"));
                Assert.That(moved.Keys, Is.EquivalentTo(new[] { "k3", "k4", "k5" }));
                Assert.That(grain.EntriesForTest.Keys, Is.EquivalentTo(new[] { "k1", "k2" }));
            });
            foreach (var (key, value) in moved)
            {
                var above = value.Timestamp > prepareStamp ? value.Timestamp : prepareStamp;
                expectedReplayStamps[key] = above with { Counter = above.Counter + 1 };
            }
        }
        finally
        {
            release.TrySetResult();
        }

        if (ordinaryDrive)
        {
            Assert.That(await (Task<LeafStarvationDriveOutcome>)drive, Is.EqualTo(LeafStarvationDriveOutcome.AlreadyDriving), "the division has stopped it");
            Assert.That(deliveries, Is.Zero);
            drive = ReadAsync();
        }

        if (failFirstDelivery)
            Assert.ThrowsAsync<InvalidOperationException>(async () => await drive);
        else
            await drive;
        if (failFirstDelivery)
        {
            Assert.That(await grain.GetPendingKeysViaCacheRefreshAsync(), Is.EquivalentTo(new[] { "k1", "k2", "k3", "k4", "k5" }),
                "An uncertain delivery must retain the source's full prepared bucket for retry.");
            if (coldRetry)
            {
                Assert.That(state.State.UnresolvedReplayWork, Is.Not.Empty,
                    "The checkpointed donor must retain the typed prepares durably.");
                (grain, state, _, _) = CreateGrainWithMaterialiser(
                    wal.Coordinator, maxLeafKeys: 4, configureGrainFactory: ConfigureFactory,
                    recoveredState: state.State);
                await ActivateAsync(grain);
            }
            else
                await ReadAsync();
            Assert.That(deliveries, Is.EqualTo(2));
            Assert.That(await grain.GetPendingKeysViaCacheRefreshAsync(), Is.Empty);
        }

        var topology = await grain.GetTopologyNodeAsync();
        var digest = await grain.GetProjectionDigestAsync();
        var fullRange = await grain.GetProjectionDigestForRangeAsync(null, null);
        Assert.Multiple(() =>
        {
            Assert.That(grain.EntriesForTest.Keys, Is.EquivalentTo(new[] { "k1", "k2" }),
                "A resident replay must not resurrect the sibling's three transferred rows.");
            Assert.That(topology.EntryCount + moved.Count, Is.EqualTo(5));
            Assert.That(digest.EntryCount, Is.EqualTo(2));
            Assert.That(fullRange.EntryCount, Is.EqualTo(2));
            // Issue #5760: the head is exclusive, so the split banks one below it.
            Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(wal.Head - 1),
                "The split's checkpoint hint remains banked while transferred records are consumed.");
            Assert.That(grain.EntriesForTest.Values.All(value => value.IsTombstone),
                Is.EqualTo(kind == MutationKind.Delete),
                "The retained half must still apply its sets, tombstones, and transaction terminal.");
            Assert.That(siblingGrain.EntriesForTest.Count, Is.EqualTo(3));
            if (preparedBeforeSplit)
            {
                Assert.That(siblingGrain.EntriesForTest.Values.All(value => value.IsTombstone),
                    Is.EqualTo(kind == MutationKind.Delete));
                Assert.That(siblingGrain.EntriesForTest.ToDictionary(row => row.Key, row => row.Value.Timestamp),
                    Is.EquivalentTo(expectedReplayStamps),
                    "The receiving leaf stamps each key just above its own row and prepare, not with a foreground wall-clock tick.");
                if (kind == MutationKind.Set)
                    foreach (var (key, value) in siblingGrain.EntriesForTest)
                        Assert.That(Encoding.UTF8.GetString(value.Value!), Is.EqualTo($"committed-v{key[1..]}"));
            }
        });

        Task ReadAsync() => ordinaryDrive ? grain.DriveStarvedCheckpointAsync() : grain.ReadLogForADeleteForTestAsync();
    }

    [TestCase(null, "k3", null, new[] { "k3", "k4", "k5" })]
    [TestCase(null, null, "k3", new[] { "k1", "k2" })]
    [TestCase("k3", null, null, new[] { "k1", "k2" })]
    public async Task Resident_replay_intersects_captured_and_live_spans_after_a_suspended_read(
        string? initialHigh, string? liveLow, string? liveHigh, string[] expectedKeys)
    {
        var wal = new GrowingWal();
        var (grain, state, _, _) = CreateGrainWithMaterialiser(
            wal.Coordinator,
            seedState: state => state.HighKeyExclusive = initialHigh);
        await ActivateAsync(grain);
        wal.GrowTo(5);
        var reading = new TaskCompletionSource();
        var release = new TaskCompletionSource();
        wal.OnRead = () =>
        {
            reading.TrySetResult();
            return release.Task;
        };
        var drive = grain.DriveStarvedCheckpointAsync();
        await reading.Task.WaitAsync(TimeSpan.FromSeconds(5));
        try
        {
            await grain.SetKeyRangeAsync(liveLow, liveHigh);
        }
        finally
        {
            release.TrySetResult();
            await drive;
        }

        Assert.Multiple(() =>
        {
            Assert.That(grain.EntriesForTest.Keys, Is.EquivalentTo(expectedKeys),
                "Narrowing rejects moved keys; widening cannot admit routing-only records excluded by the captured filter.");
            Assert.That(state.State.ProjectionCheckpointOffset, Is.EqualTo(5));
        });
    }
}
