using Microsoft.Extensions.DependencyInjection;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Explorer.EndToEnd.Hosts.Silo;

/// <summary>
/// A test-only incoming grain-call filter that puts every forced storage-usage measurement
/// (<c>ILatticeStorageUsage.GetReportAsync(forceRefresh: true, ...)</c>) behind
/// <see cref="JourneyStorageUsageRefreshHold"/>. With no live arm, the call passes straight
/// through. Registered only with the fault seams on.
/// </summary>
internal sealed class JourneyStorageUsageHoldFilter(JourneyStorageUsageRefreshHold hold) : IIncomingGrainCallFilter
{
    /// <inheritdoc />
    public async Task Invoke(IIncomingGrainCallContext context)
    {
        if (context.InterfaceMethod is { Name: nameof(ILatticeStorageUsage.GetReportAsync) } method
            && method.DeclaringType == typeof(ILatticeStorageUsage)
            && context.Request.GetArgument(0) is true)
        {
            var cancellationToken = context.Request.GetArgument(1) is CancellationToken token ? token : CancellationToken.None;
            await hold.HoldAsync(cancellationToken).ConfigureAwait(false);
        }

        await context.Invoke().ConfigureAwait(false);
    }

    /// <summary>Registers the hold and the filter.</summary>
    /// <param name="services">The silo's services.</param>
    public static void Register(IServiceCollection services)
    {
        services.AddSingleton(sp => new JourneyStorageUsageRefreshHold(sp.GetService<TimeProvider>() ?? TimeProvider.System));
        services.AddSingleton<IIncomingGrainCallFilter, JourneyStorageUsageHoldFilter>();
    }
}
