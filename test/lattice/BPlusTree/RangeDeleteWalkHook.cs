using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.BPlusTree;

/// <summary>
/// Lets a fixture act while a range delete runs (#6962): once just before the delete's first
/// walk leaves its router, after the delete has issued its stamp; once just after that walk
/// has returned; and before every walk, with the shard it goes to.
/// </summary>
internal sealed class RangeDeleteWalkHook : IOutgoingGrainCallFilter
{
    private static string? _tree;
    private static Func<Task>? _before;
    private static Func<Task>? _after;
    private static Func<int, Task>? _eachWalk;

    /// <summary>Runs <paramref name="action"/> once, before the first walk of <paramref name="tree"/>.</summary>
    public static void Arm(string tree, Func<Task> action, Func<int, Task>? eachWalk = null)
    {
        _before = action;
        _eachWalk = eachWalk;
        _tree = tree;
    }

    /// <summary>Runs <paramref name="action"/> once, after the first walk of <paramref name="tree"/>.</summary>
    public static void ArmAfter(string tree, Func<Task> action)
    {
        _after = action;
        _tree = tree;
    }

    /// <summary>Forgets every action.</summary>
    public static void Disarm()
    {
        _tree = null;
        _before = _after = null;
        _eachWalk = null;
    }

    /// <inheritdoc />
    public async Task Invoke(IOutgoingGrainCallContext context)
    {
        var target = context.TargetId.Key.ToString()!;
        var isWalk = _tree is { } tree
            && context.InterfaceMethod.DeclaringType == typeof(IShardRootGrain)
            && context.MethodName.StartsWith("DeleteRange", StringComparison.Ordinal)
            && target.StartsWith(tree + "/", StringComparison.Ordinal);
        if (isWalk && Interlocked.Exchange(ref _before, null) is { } before)
        {
            await RunAsync(before);
        }

        if (isWalk && _eachWalk is { } eachWalk)
        {
            await RunAsync(() => eachWalk(int.Parse(target.AsSpan(target.LastIndexOf('/') + 1), System.Globalization.CultureInfo.InvariantCulture)));
        }

        await context.Invoke();
        if (isWalk && Interlocked.Exchange(ref _after, null) is { } after)
        {
            await RunAsync(after);
        }
    }

    private static async Task RunAsync(Func<Task> action)
    {
        Task run;
        using (ExecutionContext.SuppressFlow())
        {
            // The delete's own request context must not reach the action's calls.
            run = Task.Run(action);
        }

        await run;
    }
}
