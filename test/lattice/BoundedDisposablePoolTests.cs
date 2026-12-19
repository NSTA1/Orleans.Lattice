namespace Orleans.Lattice.Tests;

/// <summary>
/// The lock-free bounded context pool behind the Zstandard compressors
/// (issue #6890): it keeps at most its capacity, never hands one context to
/// two renters, and disposes every context it drops or holds exactly once.
/// </summary>
[TestFixture]
public class BoundedDisposablePoolTests
{
    private sealed class Context : IDisposable
    {
        private int _inUse;
        private int _disposals;

        public int Disposals => Volatile.Read(ref _disposals);

        public void Enter()
        {
            if (Interlocked.Exchange(ref _inUse, 1) != 0)
                throw new InvalidOperationException("A pooled context was handed to two renters at once.");
        }

        public void Leave() => Volatile.Write(ref _inUse, 0);

        public void Dispose() => Interlocked.Increment(ref _disposals);
    }

    private sealed class Factory
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<Context> _created = new();

        public Context Create()
        {
            var context = new Context();
            _created.Enqueue(context);
            return context;
        }

        public IReadOnlyCollection<Context> Created => _created;
    }

    [Test]
    public void A_returned_context_is_rented_again_rather_than_recreated()
    {
        var factory = new Factory();
        using var pool = new BoundedDisposablePool<Context>(factory.Create, capacity: 4);

        var first = pool.Rent();
        pool.Return(first);

        Assert.Multiple(() =>
        {
            Assert.That(pool.Rent(), Is.SameAs(first));
            Assert.That(factory.Created, Has.Count.EqualTo(1));
        });
    }

    [Test]
    public void A_return_with_every_slot_full_disposes_the_context()
    {
        var factory = new Factory();
        using var pool = new BoundedDisposablePool<Context>(factory.Create, capacity: 2);

        var rented = Enumerable.Range(0, 5).Select(_ => pool.Rent()).ToList();
        foreach (var context in rented)
            pool.Return(context);

        Assert.Multiple(() =>
        {
            Assert.That(pool.PooledCount, Is.EqualTo(2), "The pool keeps only its capacity.");
            Assert.That(rented.Count(c => c.Disposals == 1), Is.EqualTo(3), "Every context it has no room for is disposed.");
            Assert.That(rented.All(c => c.Disposals <= 1), Is.True);
        });
    }

    [Test]
    public async Task Concurrent_renters_never_share_a_context_and_the_pool_stays_bounded()
    {
        var factory = new Factory();
        const int capacity = 3;
        using var pool = new BoundedDisposablePool<Context>(factory.Create, capacity);

        var workers = Enumerable.Range(0, 16).Select(_ => Task.Run(() =>
        {
            for (var i = 0; i < 20_000; i++)
            {
                var context = pool.Rent();
                context.Enter();
                if ((i & 63) == 0)
                    Thread.Yield();
                context.Leave();
                pool.Return(context);
            }
        }));
        await Task.WhenAll(workers);

        var disposed = factory.Created.Count(c => c.Disposals == 1);
        Assert.Multiple(() =>
        {
            Assert.That(pool.PooledCount, Is.LessThanOrEqualTo(capacity));
            Assert.That(factory.Created.All(c => c.Disposals <= 1), Is.True, "No context is disposed twice.");
            Assert.That(pool.PooledCount + disposed, Is.EqualTo(factory.Created.Count), "Every context is either pooled or disposed.");
        });
    }

    [Test]
    public void Dispose_disposes_the_pooled_contexts_and_any_later_return()
    {
        var factory = new Factory();
        var pool = new BoundedDisposablePool<Context>(factory.Create, capacity: 4);
        var a = pool.Rent();
        var b = pool.Rent();
        var outstanding = pool.Rent();
        pool.Return(a);
        pool.Return(b);

        pool.Dispose();
        pool.Return(outstanding);

        Assert.Multiple(() =>
        {
            Assert.That(new[] { a, b, outstanding }.Select(c => c.Disposals), Is.All.EqualTo(1));
            Assert.That(pool.PooledCount, Is.Zero);
        });
    }

    [Test]
    public async Task A_return_racing_dispose_is_disposed_exactly_once()
    {
        for (var round = 0; round < 500; round++)
        {
            var factory = new Factory();
            var pool = new BoundedDisposablePool<Context>(factory.Create, capacity: 8);
            var rented = Enumerable.Range(0, 8).Select(_ => pool.Rent()).ToArray();

            using var start = new ManualResetEventSlim();
            var returns = Task.Run(() =>
            {
                start.Wait();
                foreach (var context in rented)
                    pool.Return(context);
            });
            var dispose = Task.Run(() =>
            {
                start.Wait();
                pool.Dispose();
            });
            start.Set();
            await Task.WhenAll(returns, dispose);

            Assert.That(rented.Select(c => c.Disposals), Is.All.EqualTo(1), $"Round {round}: every context is disposed exactly once.");
        }
    }
}
