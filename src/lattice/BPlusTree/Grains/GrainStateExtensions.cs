namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Non-null access to the state of a <see cref="GrainState{T}"/> row read through
/// <see cref="Orleans.Storage.IGrainStorage"/>.
/// </summary>
internal static class GrainStateExtensions
{
    /// <summary>
    /// Returns <paramref name="row"/>'s state, which the row helpers always normalise to a
    /// default instance on read, throwing if a storage provider broke that contract.
    /// </summary>
    internal static T RequiredState<T>(this GrainState<T> row)
        => row.State ?? throw new InvalidOperationException(
            $"The grain storage row for {typeof(T).Name} has no state.");
}
