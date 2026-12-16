using Orleans.Serialization;

namespace Orleans.Lattice.Api.Mcp.RepoContext;

/// <summary>
/// Deserialization helpers for repository-context records that are never stored as a
/// serialized <see langword="null"/>. The Orleans serializer surfaces its result as
/// nullable; these helpers state the non-null contract once and fail loudly, naming the
/// record type, if a stored payload ever violates it, rather than letting a null flow on
/// into a later dereference.
/// </summary>
internal static class RepoContextSerialization
{
    /// <summary>Deserializes a record that must not be <see langword="null"/>.</summary>
    /// <typeparam name="T">The record type.</typeparam>
    /// <param name="serializer">The serializer.</param>
    /// <param name="bytes">The serialized record.</param>
    /// <returns>The deserialized record.</returns>
    /// <exception cref="InvalidOperationException">The payload deserialized to <see langword="null"/>.</exception>
    internal static T DeserializeRequired<T>(this Serializer serializer, byte[] bytes)
        => serializer.Deserialize<T>(bytes) ?? throw NullRecord(typeof(T));

    /// <summary>Deserializes a record that must not be <see langword="null"/>.</summary>
    /// <typeparam name="T">The record type.</typeparam>
    /// <param name="serializer">The serializer.</param>
    /// <param name="bytes">The serialized record.</param>
    /// <returns>The deserialized record.</returns>
    /// <exception cref="InvalidOperationException">The payload deserialized to <see langword="null"/>.</exception>
    internal static T DeserializeRequired<T>(this Serializer<T> serializer, byte[] bytes)
        => serializer.Deserialize(bytes) ?? throw NullRecord(typeof(T));

    private static InvalidOperationException NullRecord(Type type)
        => new($"A stored repository-context {type.Name} payload deserialized to null.");
}
