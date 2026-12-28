namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The leaves of this silo that have opened and still owe the divisions of a large merge
/// (<see cref="State.LeafNodeState.DividesOnAfterMerge"/>). If shard roots stopped after a resize there can be
/// hundreds. Nobody waits for these divisions, but each logs the moved rows again, which every leaf that opens
/// later has to read past, and wakes the leaves beside it. So only a few run at a time, and none begins while
/// an opening waits for its replay permit.
/// </summary>
/// <remarks>
/// A leaf that waits has no timer and makes no call. Whoever gives a place back passes it to the next leaf.
/// Only while openings hold every division back does one timer for the whole silo look again. A place is taken
/// back after <see cref="PlaceLimit"/>, so a division that hangs, or a leaf that ended without saying so, holds
/// the others up no longer than that. The leaf itself goes on by its own timer.
/// </remarks>
internal sealed class OpenedLeafDivisionQueue(Func<bool> openingsWait, TimeProvider time)
{
    /// <summary>How many of these leaves divide at a time.</summary>
    internal const int Places = 2;

    /// <summary>How long one leaf may hold its place.</summary>
    internal static readonly TimeSpan PlaceLimit = TimeSpan.FromSeconds(30);

    /// <summary>How soon the silo looks again whether openings still wait for a permit.</summary>
    internal static readonly TimeSpan PermitPoll = TimeSpan.FromSeconds(5);

    private readonly object _sync = new();
    private readonly Queue<Place> _waiting = new();
    private int _taken;
    private ITimer? _look;

    public OpenedLeafDivisionQueue()
        : this(static () => BPlusLeafGrain.QueuedReplayPermitWaiters > 0, TimeProvider.System)
    {
    }

    /// <summary>Leaves waiting for a place, those that no longer want one included. For unit tests.</summary>
    internal int Waiting
    {
        get
        {
            lock (_sync)
                return _waiting.Count;
        }
    }

    /// <summary>Queues a leaf. It has its turn at once if nothing holds it up.</summary>
    public Place Enter()
    {
        var place = new Place(this);
        lock (_sync)
            _waiting.Enqueue(place);
        PassOn();
        return place;
    }

    private void PassOn()
    {
        lock (_sync)
        {
            while (_waiting.TryPeek(out var next))
            {
                if (!next.IsOver)
                {
                    if (_taken >= Places)
                        return;
                    if (openingsWait())
                    {
                        LookAgainLater();
                        return;
                    }

                    _taken++;
                    next.Begin(time);
                }

                _waiting.Dequeue();
            }
        }
    }

    private void LookAgainLater()
    {
        if (_look is not null)
            return;

        using (ExecutionContext.SuppressFlow())
            _look = time.CreateTimer(static queue => ((OpenedLeafDivisionQueue)queue!).LookAgain(), this, PermitPoll, Timeout.InfiniteTimeSpan);
    }

    private void LookAgain()
    {
        lock (_sync)
        {
            _look?.Dispose();
            _look = null;
        }

        PassOn();
    }

    /// <summary>One leaf's place in the queue, and then its turn to divide.</summary>
    internal sealed class Place(OpenedLeafDivisionQueue queue) : IDisposable
    {
        private readonly TaskCompletionSource<bool> _turn = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private ITimer? _limit;
        private int _over;
        private bool _begun;

        /// <summary><see langword="true"/> once the leaf may divide, <see langword="false"/> if it left before.</summary>
        public Task<bool> Turn => _turn.Task;

        /// <summary>Whether the leaf's turn has come and it still holds its place.</summary>
        public bool IsTurn => _turn.Task is { IsCompletedSuccessfully: true, Result: true } && !IsOver;

        internal bool IsOver => Volatile.Read(ref _over) != 0;

        /// <summary>Called under the queue's lock.</summary>
        internal void Begin(TimeProvider time)
        {
            _begun = true;
            using (ExecutionContext.SuppressFlow())
                _limit = time.CreateTimer(static place => ((Place)place!).Dispose(), this, PlaceLimit, Timeout.InfiniteTimeSpan);
            _turn.TrySetResult(true);
        }

        /// <summary>The leaf has divided, or no longer wants to. Passes its place on. Safe to repeat.</summary>
        public void Dispose()
        {
            lock (queue._sync)
            {
                if (IsOver)
                    return;

                Volatile.Write(ref _over, 1);
                if (_begun)
                    queue._taken--;
            }

            _limit?.Dispose();
            _turn.TrySetResult(false);
            queue.PassOn();
        }
    }
}
