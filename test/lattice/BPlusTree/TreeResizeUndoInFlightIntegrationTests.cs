using System.Collections.Concurrent;
using System.Text;
using Orleans.Hosting;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Testing;
using Orleans.TestingHost;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Issues 3923 and 6466, end to end on a real silo scheduler: an undo issued while
/// a snapshot slice is in flight must be admitted, and the resize must unwind to
/// its pre-resize state without waiting for that slice.
/// <para>
/// The slice is pinned deterministically: an outgoing-call filter holds the
/// coordinator's call to the snapshot slice its phase timer drives, before the
/// call is sent, so the slice stays in flight for as long as the test chooses -
/// the shape of the incidents, where a slow snapshot pass starved every undo and
/// coordinator call. Since issue #6466 the phase turn leaves the slice in flight
/// rather than awaiting it, so the undo, the status reads, and the whole
/// before-swap unwind complete while the slice is still held; the late slice
/// completion is then shown not to disturb the unwound state.
/// </para>
/// <para>
/// Each answer is proven with <see cref="InterleaveProbe"/>: the slice is released
/// only after the undo has unwound, so the claim is never decided by elapsed time
/// (issue #4142).
/// </para>
/// </summary>
[TestFixture]
[Category("Integration")]
public sealed class TreeResizeUndoInFlightIntegrationTests
{
    private TestCluster _cluster = null!;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        var builder = new TestClusterBuilder(initialSilosCount: 1);
        builder.AddSiloBuilderConfigurator<SiloConfigurator>();
        _cluster = builder.Build();
        await _cluster.DeployAsync();
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        SliceGate.ReleaseAll();
        await _cluster.StopAllSilosAsync();
        await _cluster.DisposeAsync();
    }

    [Test]
    public async Task An_undo_issued_while_a_snapshot_slice_is_in_flight_unwinds_without_waiting_for_the_slice()
    {
        var treeId = $"undo-in-flight-{Guid.NewGuid():N}";
        var tree = _cluster.Client.GetGrain<ILattice>(treeId);
        var expected = new Dictionary<string, string>();
        for (var i = 0; i < 24; i++)
        {
            var key = $"k{i:D3}";
            expected[key] = $"v{i}";
            await tree.SetAsync(key, Encoding.UTF8.GetBytes(expected[key]));
        }

        var registry = _cluster.Client.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId);
        var sizingBefore = await registry.GetEntryAsync(treeId);

        var hold = SliceGate.Arm(treeId);
        try
        {
            await tree.ResizeAsync(64, 64);
            await hold.Entered.Task.WaitAsync(InterleaveProbe.HangBound);

            // A snapshot slice is now in flight and stays held until the finally
            // below. Since issue #6466 the phase turn does not await the slice, so
            // the coordinator's turn is free: the undo is admitted, and the
            // before-swap unwind (which aborts the snapshot through the snapshot
            // grain, not through the held call) runs to completion while the
            // slice is still held.
            await InterleaveProbe.AnswersWhileHeldAsync(tree.UndoResizeAsync(), hold.Release.Task,
                "the undo");

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
            var unwound = false;
            while (!unwound && DateTime.UtcNow < deadline)
            {
                var pending = await InterleaveProbe.AnswersWhileHeldAsync(tree.IsResizeUndoPendingAsync(),
                    hold.Release.Task, "the undo-requested status read");
                var complete = await InterleaveProbe.AnswersWhileHeldAsync(tree.IsResizeCompleteAsync(),
                    hold.Release.Task, "the resize status read");
                unwound = complete && !pending;
                if (!unwound) await Task.Delay(100);
            }

            Assert.That(unwound, Is.True,
                "the accepted undo must finish unwinding while the snapshot slice is still in flight");
        }
        finally
        {
            hold.Release.TrySetResult();
        }

        // The late slice, released after the unwind, must not resurrect the
        // resize or move the alias.
        await hold.Completed.Task.WaitAsync(InterleaveProbe.HangBound);
        Assert.That(await tree.IsResizeUndoPendingAsync(), Is.False);
        Assert.That(await tree.IsResizeCompleteAsync(), Is.True);

        var sizingAfter = await registry.GetEntryAsync(treeId);
        var resolved = await registry.ResolveAsync(treeId);
        var reads = new Dictionary<string, string?>();
        foreach (var key in expected.Keys)
        {
            var read = await tree.GetAsync(key);
            reads[key] = read is null ? null : Encoding.UTF8.GetString(read);
        }

        Assert.Multiple(() =>
        {
            Assert.That(resolved, Is.EqualTo(treeId),
                "the logical tree must map back to its pre-resize physical tree");
            Assert.That(sizingAfter?.MaxLeafKeys, Is.EqualTo(sizingBefore?.MaxLeafKeys));
            Assert.That(sizingAfter?.MaxInternalChildren, Is.EqualTo(sizingBefore?.MaxInternalChildren));
            Assert.That(reads, Is.EquivalentTo(expected.Select(e => new KeyValuePair<string, string?>(e.Key, e.Value))));
        });

        // A retry after the unwind is told the undo already succeeded.
        var retry = Assert.ThrowsAsync<InvalidOperationException>(() => tree.UndoResizeAsync());
        Assert.That(retry!.Message, Does.Contain("was already undone at"));
    }

    /// <summary>
    /// Holds <see cref="ITreeSnapshotGrain.RunSnapshotSliceAsync"/> for an armed
    /// tree until the test releases it, keeping the slice in flight, and signals
    /// when the released call has completed.
    /// </summary>
    private sealed class SliceGate : IOutgoingGrainCallFilter
    {
        private static readonly ConcurrentDictionary<string, Hold> Holds = new(StringComparer.Ordinal);

        internal static Hold Arm(string treeId) => Holds.GetOrAdd(treeId, static _ => new Hold());

        internal static void ReleaseAll()
        {
            foreach (var hold in Holds.Values) hold.Release.TrySetResult();
        }

        public async Task Invoke(IOutgoingGrainCallContext context)
        {
            if (context.MethodName == nameof(ITreeSnapshotGrain.RunSnapshotSliceAsync)
                && Holds.TryGetValue(context.TargetId.Key.ToString()!, out var hold))
            {
                hold.Entered.TrySetResult();
                await hold.Release.Task;
                try
                {
                    await context.Invoke();
                }
                finally
                {
                    hold.Completed.TrySetResult();
                }

                return;
            }

            await context.Invoke();
        }
    }

    private sealed class Hold
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Completed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class SiloConfigurator : ISiloConfigurator
    {
        public void Configure(ISiloBuilder siloBuilder)
        {
            siloBuilder.AddLattice((silo, name) => silo.AddMemoryGrainStorage(name));
            siloBuilder.UseInMemoryReminderService();
            siloBuilder.AddOutgoingGrainCallFilter<SliceGate>();
        }
    }
}
