using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.Fakes;

/// <summary>
/// A scripted <see cref="IEstateLoadGate"/> for the tests of estate load
/// shedding's maintenance consumers (epic #6907, item #6915). Work touching a
/// target in <see cref="Shedding"/> - or any target at all while
/// <see cref="ShedEverything"/> is set - defers, stamped at <see cref="Now"/>,
/// until its stamp is <see cref="MaxDeferral"/> old, and then admits overdue
/// with a trickle-token ticket. Everything else admits. Every ask and every
/// token release is recorded, under a lock, so a silo's grains may share one.
/// </summary>
internal sealed class ScriptedEstateLoadGate : IEstateLoadGate
{
    private readonly object _gate = new();
    private long _lastTicket;

    /// <summary>One ask of the gate.</summary>
    /// <param name="Kind">The kind of work.</param>
    /// <param name="Targets">The targets the work touches.</param>
    /// <param name="DeferredSince">The stamp the consumer passed in.</param>
    /// <param name="Decision">The decision the gate returned.</param>
    internal sealed record Ask(
        EstateWorkKind Kind, StorageTargetKey[] Targets, DateTimeOffset? DeferredSince, EstateAdmissionDecision Decision);

    /// <inheritdoc />
    public bool IsEnabled { get; set; } = true;

    /// <summary>When set, every non-empty target sheds.</summary>
    public bool ShedEverything { get; set; }

    /// <summary>The targets that shed.</summary>
    public HashSet<StorageTargetKey> Shedding { get; } = [];

    /// <summary>The gate's clock: the stamp of a first deferral, and the overdue reference.</summary>
    public DateTimeOffset Now { get; set; } = new(2026, 12, 21, 12, 0, 0, TimeSpan.Zero);

    /// <summary>How long work defers before it runs overdue.</summary>
    public TimeSpan MaxDeferral { get; set; } = LatticeOptions.DefaultEstateLoadSheddingMaxDeferral;

    /// <summary>Every ask, in order.</summary>
    public List<Ask> Asks { get; } = [];

    /// <summary>Every ticket whose tokens were released, in order.</summary>
    public List<long> ReleasedTickets { get; } = [];

    /// <summary>The asks for one kind of work.</summary>
    /// <param name="kind">The kind of work.</param>
    public IReadOnlyList<Ask> AsksFor(EstateWorkKind kind)
    {
        lock (_gate)
        {
            return Asks.Where(a => a.Kind == kind).ToList();
        }
    }

    /// <inheritdoc />
    public bool IsAnyTargetShedding => ShedEverything || Shedding.Count > 0;

    /// <inheritdoc />
    public EstateLoadState GetState(StorageTargetKey target)
        => !target.IsEmpty && (ShedEverything || Shedding.Contains(target)) ? EstateLoadState.Shedding : EstateLoadState.Normal;

    /// <inheritdoc />
    public EstateAdmission TryAdmit(EstateWorkKind kind, StorageTargetKey target, DateTimeOffset? deferredSince)
        => TryAdmit(kind, new ReadOnlySpan<StorageTargetKey>(in target), deferredSince);

    /// <inheritdoc />
    public EstateAdmission TryAdmit(EstateWorkKind kind, ReadOnlySpan<StorageTargetKey> targets, DateTimeOffset? deferredSince)
    {
        var shedding = false;
        foreach (var target in targets)
        {
            if (GetState(target) == EstateLoadState.Shedding)
            {
                shedding = true;
                break;
            }
        }

        var asked = targets.ToArray();
        lock (_gate)
        {
            EstateAdmission admission;
            if (!IsEnabled || !shedding)
            {
                admission = EstateAdmission.Admit(deferredSince);
            }
            else
            {
                var stamp = deferredSince ?? Now;
                admission = Now - stamp >= MaxDeferral
                    ? EstateAdmission.Overdue(stamp, this, ++_lastTicket)
                    : EstateAdmission.Defer(stamp);
            }

            Asks.Add(new Ask(kind, asked, deferredSince, admission.Decision));
            return admission;
        }
    }

    /// <inheritdoc />
    public void ReleaseTrickleTokens(long ticket)
    {
        lock (_gate)
        {
            ReleasedTickets.Add(ticket);
        }
    }

    /// <summary>
    /// Registers this gate and a <see cref="StorageTargetResolver"/> into
    /// <paramref name="services"/>, the way <c>AddLattice</c> does for a silo.
    /// The resolver's catalog registers no provider, so the grain-state target
    /// is <see cref="GrainStateTarget"/> and every WAL partition resolves to
    /// its catalog key's fallback, <see cref="WalTarget"/>.
    /// </summary>
    /// <param name="services">The activation's service collection.</param>
    public IServiceCollection AddTo(IServiceCollection services)
    {
        services.AddSingleton<IEstateLoadGate>(this);
        services.AddSingleton(Targets);
        return services;
    }

    /// <summary>The activation services of a grain whose maintenance this gate governs.</summary>
    public IServiceProvider Services() => AddTo(new ServiceCollection()).BuildServiceProvider();

    /// <summary>
    /// Wires this gate and the target resolver into a substituted
    /// <see cref="IServiceProvider"/>.
    /// </summary>
    /// <param name="services">The substituted activation services.</param>
    public void WireInto(IServiceProvider services)
    {
        services.GetService(typeof(IEstateLoadGate)).Returns(this);
        services.GetService(typeof(StorageTargetResolver)).Returns(Targets);
    }

    /// <summary>The target resolver registered beside this gate.</summary>
    public StorageTargetResolver Targets { get; } = BuildTargets();

    /// <summary>The target of a WAL partition pinned to <paramref name="catalogKey"/>.</summary>
    /// <param name="catalogKey">The partition's WAL catalog key.</param>
    public static StorageTargetKey WalTarget(string catalogKey = IWalStorageProviderCatalog.DefaultProviderKey)
        => StorageTargetKey.ForWalProvider(catalogKey);

    private static StorageTargetResolver BuildTargets()
    {
        var monitor = Substitute.For<Microsoft.Extensions.Options.IOptionsMonitor<LatticeOptions>>();
        monitor.Get(Arg.Any<string>()).Returns(new LatticeOptions());
        var options = new LatticeOptionsResolver(
            Substitute.For<IGrainFactory>(), monitor, logger: null, walProviderCatalog: Substitute.For<IWalStorageProviderCatalog>());
        return new StorageTargetResolver(options, new ServiceCollection().BuildServiceProvider());
    }

    /// <summary>The Lattice grain-state target a resolver over no grain storage reports.</summary>
    public static StorageTargetKey GrainStateTarget => StorageTargetKey.ForGrainStorage(LatticeOptions.StorageProviderName);
}
