using System.Text;
using Grpc.Core;
using Grpc.Core.Interceptors;
using Grpc.Net.Client;
using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.Explorer.EndToEnd.HostContract;
using Orleans.Serialization;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Estate;

/// <summary>API-level access to the estate as a user, for arranging and verifying state a journey is not itself exercising.</summary>
public sealed partial class JourneyEstate
{
    private static readonly Lazy<IServiceProvider> SerializerProvider = new(() =>
        new ServiceCollection().AddSerializer().BuildServiceProvider());

    private readonly Dictionary<string, GrpcChannel> _channels = new(StringComparer.Ordinal);

    /// <summary>
    /// The Orleans serialization services a facade's gRPC client is created over
    /// (for example <c>LatticeDataApiGrpcClient.Create(estate.Invoker(), JourneyEstate.Serialization)</c>).
    /// </summary>
    public static IServiceProvider Serialization => SerializerProvider.Value;

    /// <summary>
    /// A gRPC call invoker that reaches <paramref name="region"/> through its gateway, over TLS
    /// verified against the run's CA, signed in as <paramref name="user"/> with a Basic
    /// credential - exactly what the Explorer sends on that user's behalf.
    /// </summary>
    /// <param name="user">The subject id; <see cref="JourneyEstateOptions.Administrator"/> by default.</param>
    /// <param name="password">The password; the directory's by default. Pass another to be refused.</param>
    /// <param name="region">The region.</param>
    /// <param name="tenant">The tenant to assert, or <see langword="null"/> for none.</param>
    public CallInvoker Invoker(string user = JourneyEstateOptions.Administrator, string? password = null, string region = West, string? tenant = null) =>
        SignedIn(ChannelFor(region, () => RegionOf(region).GatewayAddress), user, password, tenant);

    /// <summary>
    /// One gRPC call invoker per silo of <paramref name="region"/> that is running now, each
    /// reaching that silo directly rather than through the gateway, signed in as
    /// <paramref name="user"/> exactly as <see cref="Invoker"/> is. A call made through one is
    /// answered by that silo alone, so a journey can observe state that converges per silo -
    /// the authorization policy snapshot, for one - on every silo rather than on whichever
    /// silo the gateway happened to pick.
    /// </summary>
    /// <param name="user">The subject id; <see cref="JourneyEstateOptions.Administrator"/> by default.</param>
    /// <param name="region">The region.</param>
    /// <param name="tenant">The tenant to assert, or <see langword="null"/> for none.</param>
    /// <returns>The running silos and their invokers.</returns>
    public IReadOnlyList<(JourneySiloHost Silo, CallInvoker Invoker)> SiloInvokers(string user = JourneyEstateOptions.Administrator, string region = West, string? tenant = null) =>
        RegionOf(region).Silos
            .Where(silo => silo.IsRunning)
            .Select(silo => (silo, SignedIn(ChannelFor($"{region}/silo:{silo.GrpcPort}", () => new Uri($"https://127.0.0.1:{silo.GrpcPort}/")), user, null, tenant)))
            .ToList();

    private GrpcChannel ChannelFor(string key, Func<Uri> address)
    {
        lock (_channels)
        {
            if (!_channels.TryGetValue(key, out var channel))
            {
                var handler = new SocketsHttpHandler { EnableMultipleHttp2Connections = true };
                handler.SslOptions.RemoteCertificateValidationCallback = JourneyHostEnvironment.TrustOnly(_certificates.Authority);
                channel = GrpcChannel.ForAddress(address(), new GrpcChannelOptions { HttpHandler = handler, DisposeHttpClient = true });
                _channels[key] = channel;
            }

            return channel;
        }
    }

    private CallInvoker SignedIn(GrpcChannel channel, string user, string? password, string? tenant)
    {
        var authorization = "Basic " + Convert.ToBase64String(Encoding.UTF8.GetBytes(user + ":" + (password ?? PasswordOf(user))));
        return channel.Intercept(metadata =>
        {
            metadata.Add("authorization", authorization);
            if (!string.IsNullOrEmpty(tenant))
            {
                metadata.Add(LatticeActiveTenantAssertion.DefaultHeaderName, tenant);
            }

            return metadata;
        });
    }
}
