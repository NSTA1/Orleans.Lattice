using System.Buffers;
using Grpc.Core;
using Orleans.Serialization;
using GrpcDeserializationContext = Grpc.Core.DeserializationContext;

namespace Orleans.Lattice.Api.Data.Grpc;

/// <summary>
/// Builds gRPC <see cref="Marshaller{T}"/> instances that delegate to the
/// Orleans serializer, so every data-API wire message rides the same versioned,
/// additive-only serialization contract the facade DTOs already use. The
/// buffer-writer hand-off writes the encoded payload straight into the gRPC
/// stream's <see cref="IBufferWriter{T}"/> without an intermediate array.
/// </summary>
internal static class LatticeDataApiGrpcMarshallers
{
    /// <summary>
    /// Builds a contextual <see cref="Marshaller{T}"/> for <typeparamref name="T"/>
    /// bound to the supplied Orleans <paramref name="serializer"/>.
    /// </summary>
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
        // A multi-segment payload is read in place rather than copied into a
        // pooled buffer: a SetMany request is batch-sized, and a megabyte
        // rental returned to the shared pool from every core stays parked
        // there after the import drains (#6150).
        var sequence = context.PayloadAsReadOnlySequence();
        var value = sequence.IsSingleSegment
            ? serializer.Deserialize(sequence.First.Span)
            : serializer.Deserialize(sequence);
        return value ?? throw new InvalidOperationException("The gRPC message payload deserialized to null.");
    }
}
