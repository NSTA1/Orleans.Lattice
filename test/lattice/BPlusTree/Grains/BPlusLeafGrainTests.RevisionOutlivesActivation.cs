using System.Reflection;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// A read cache beside a leaf asks it only if the leaf's revision has moved. Here the cache has gone by the revision of an activation already, and that activation is stuck in its shutdown while the
/// leaf runs on another silo. That is another process, so the leaf that runs there has an id of its own here.
/// </summary>
public partial class BPlusLeafGrainTests
{
    /// <summary>A reference to a leaf. Orleans sends each call to where the leaf lives at that moment.</summary>
    public class LeafReference : DispatchProxy
    {
        internal IBPlusLeafGrain Lives { get; set; } = null!;

        protected override object? Invoke(MethodInfo? method, object?[]? args) => method!.Invoke(Lives, args);
    }

    private static async Task<DeferredWorkLeaf> OpenLeafWithAsync(Guid key, params (string Key, string Value)[] rows)
    {
        var leaf = new DeferredWorkLeaf { Key = key, WritesLog = true };
        await leaf.ActivateAsync();
        foreach (var (name, value) in rows)
            await leaf.Grain.SetAsync(name, Utf8(value));
        return leaf;
    }

    [Test]
    public async Task A_cache_beside_an_activation_that_shuts_down_reads_what_was_written_on_the_other_silo()
    {
        var old = await OpenLeafWithAsync(Guid.NewGuid(), ("a", "before"));
        var elsewhere = await OpenLeafWithAsync(Guid.NewGuid(), ("a", "before"));
        var reference = DispatchProxy.Create<IBPlusLeafGrain, LeafReference>();
        ((LeafReference)reference).Lives = old.Grain;
        var cache = CacheBefore(old.Id, reference);
        Assert.That(await cache.GetAsync("a"), Is.EqualTo("before"u8.ToArray()), "precondition");
        Assert.That(BPlusLeafGrain.TryGetLeafRevision(LeafRevisionTables.Of(), old.Id, out _), Is.True, "precondition: the cache goes by the revision");

        var (reached, release) = (new TaskCompletionSource(), new TaskCompletionSource());
        Task Hold()
        {
            reached.TrySetResult();
            return release.Task;
        }

        old.HoldSave = Hold;
        old.State.BeforeWrite = Hold;
        var shutdown = ((IGrainBase)old.Grain).OnDeactivateAsync(new DeactivationReason(DeactivationReasonCode.DirectoryFailure, "its silo lost the entry"), CancellationToken.None);
        await Task.WhenAny(reached.Task, shutdown);
        Assert.That(shutdown.IsCompleted, Is.False, "precondition: the shutdown waits for a store");

        ((LeafReference)reference).Lives = elsewhere.Grain;
        await elsewhere.Grain.SetAsync("a", "after"u8.ToArray());
        await elsewhere.Grain.SetAsync("b", "new"u8.ToArray());
        for (var round = 1; round <= 3; round++)
        {
            await elsewhere.Grain.SetAsync($"c{round}", "newer"u8.ToArray());
            Assert.That(await cache.GetAsync($"c{round}"), Is.EqualTo("newer"u8.ToArray()), $"written last, round {round}");
            Assert.That(await cache.GetAsync("a"), Is.EqualTo("after"u8.ToArray()), $"written anew, round {round}");
            Assert.That(await cache.ExistsAsync("b"), Is.True, $"round {round}");
            Assert.That((await cache.GetManyAsync(["a", "b", $"c{round}"])).Count, Is.EqualTo(3), $"round {round}");
        }

        release.SetResult();
        await shutdown;
        await elsewhere.Grain.SetAsync("d", "last"u8.ToArray());
        Assert.That(await cache.GetAsync("d"), Is.EqualTo("last"u8.ToArray()), "once the old one has gone");
    }
}
