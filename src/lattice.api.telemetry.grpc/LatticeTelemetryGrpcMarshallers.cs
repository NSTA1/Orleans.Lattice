using System.Buffers;
using Grpc.Core;
using Orleans.Serialization;
using GrpcDeserializationContext = Grpc.Core.DeserializationContext;

namespace Orleans.Lattice.Api.Telemetry.Grpc;

/// <summary>
/// Builds gRPC <see cref="Marshaller{T}"/> instances that delegate to the Orleans
/// serializer, so every telemetry wire message rides the same versioned,
/// additive-only serialization contract the facade DTOs already use. The
/// buffer-writer hand-off writes the encoded payload straight into the gRPC
/// stream's <see cref="IBufferWriter{T}"/> without an intermediate array, and the
/// read path decodes in place from a single-segment payload, renting from
/// <see cref="ArrayPool{T}"/> only for the rarer multi-segment case.
/// </summary>
internal static class LatticeTelemetryGrpcMarshallers
{
    /// <summary>
    /// Builds a contextual <see cref="Marshaller{T}"/> for <typeparamref name="T"/>
    /// bound to the supplied Orleans <paramref name="serializer"/>.
    /// </summary>
    /// <typeparam name="T">The wire message type.</typeparam>
    /// <param name="serializer">The Orleans serializer for <typeparamref name="T"/>.</param>
    /// <returns>A marshaller that encodes and decodes <typeparamref name="T"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="serializer"/> is <see langword="null"/>.</exception>
    public static Marshaller<T> Create<T>(Serializer<T> serializer)
        where T : class
    {
        ArgumentNullException.ThrowIfNull(serializer);

        return Marshallers.Create<T>(
            serializer: (value, context) =>
            {
                serializer.Serialize(value, context.GetBufferWriter());
                context.Complete();
            },
            deserializer: context => Deserialize(serializer, context));
    }

    private static T Deserialize<T>(Serializer<T> serializer, GrpcDeserializationContext context)
    {
        var sequence = context.PayloadAsReadOnlySequence();
        if (sequence.IsSingleSegment)
        {
            return serializer.Deserialize(sequence.First.Span) ?? throw new InvalidOperationException("The gRPC message payload deserialized to null.");
        }

        var length = checked((int)sequence.Length);
        var rented = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            sequence.CopyTo(rented);
            return serializer.Deserialize(new ReadOnlySpan<byte>(rented, 0, length)) ?? throw new InvalidOperationException("The gRPC message payload deserialized to null.");
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }
}
