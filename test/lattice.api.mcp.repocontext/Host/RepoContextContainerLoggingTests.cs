using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Orleans.Lattice.Api.Mcp.RepoContext.Host;

namespace Orleans.Lattice.Api.Mcp.RepoContext.Tests.Host;

/// <summary>
/// Pins what the container's log filters quieten, through the host's real
/// <see cref="RepoContextHostBuilder.ConfigureContainerLogging"/> rather than a
/// re-statement of its rules, so a filter that drifts from the category it was
/// written for - or widens past it - is caught.
/// </summary>
[TestFixture]
public sealed class RepoContextContainerLoggingTests
{
    private static ILoggerFactory ContainerLoggerFactory(ServiceProvider services) =>
        services.GetRequiredService<ILoggerFactory>();

    private static ServiceProvider BuildContainerLogging()
    {
        var services = new ServiceCollection();
        services.AddLogging(logging =>
        {
            RepoContextHostBuilder.ConfigureContainerLogging(logging);

            // A sink of our own, so enablement is decided by the filter rules and
            // not by whether the console provider happens to be present.
            logging.AddProvider(NullLoggerProvider.Instance);
        });
        return services.BuildServiceProvider();
    }

    [Test]
    public void ConfigureContainerLogging_quietens_the_wal_gc_floor_holder_classification_alone()
    {
        using var services = BuildContainerLogging();
        var factory = ContainerLoggerFactory(services);

        // Read from the library's own constant: the host spells the category out
        // because it cannot see the constant, so this is what ties the two.
        var classification = factory.CreateLogger(LatticeWalGcScheduler.FloorHolderClassificationLogCategory);
        var scheduler = factory.CreateLogger<LatticeWalGcScheduler>();

        Assert.Multiple(() =>
        {
            Assert.That(classification.IsEnabled(LogLevel.Information), Is.False,
                "the per-sweep floor-holder classification line must be filtered out of the container log");
            Assert.That(classification.IsEnabled(LogLevel.Warning), Is.True,
                "warnings on the classification category must still reach the container log");
            Assert.That(scheduler.IsEnabled(LogLevel.Information), Is.True,
                "the scheduler's other Information lines (repair episodes, unblocked trees, retired "
                + "orphan pins) must keep their level; only the classification line is quietened");
        });
    }

    [Test]
    public void ConfigureContainerLogging_quietens_the_wal_gc_floor_holder_repair_progress_lines()
    {
        using var services = BuildContainerLogging();
        var factory = ContainerLoggerFactory(services);

        var repair = factory.CreateLogger(LatticeWalGcScheduler.FloorHolderRepairLogCategory);
        var scheduler = factory.CreateLogger<LatticeWalGcScheduler>();

        Assert.Multiple(() =>
        {
            Assert.That(repair.IsEnabled(LogLevel.Information), Is.False,
                "the per-sweep and per-leaf floor-holder repair lines must be filtered out of the container log");
            Assert.That(repair.IsEnabled(LogLevel.Warning), Is.True,
                "warnings on the repair category must still reach the container log");
            Assert.That(scheduler.IsEnabled(LogLevel.Information), Is.True,
                "the repair episode start and end lines stay on the scheduler's own category at Information");
        });
    }

    [Test]
    public void ConfigureContainerLogging_quietens_polly_success_lines_and_keeps_its_retries()
    {
        using var services = BuildContainerLogging();
        var polly = ContainerLoggerFactory(services).CreateLogger("Polly");

        Assert.Multiple(() =>
        {
            Assert.That(polly.IsEnabled(LogLevel.Information), Is.False,
                "Polly logs every first-try placement at Information; those lines must be filtered");
            Assert.That(polly.IsEnabled(LogLevel.Warning), Is.True,
                "Polly logs a retried attempt at Warning, which must still reach the container log");
        });
    }
}
