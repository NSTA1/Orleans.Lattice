using System.Globalization;
using System.Runtime.InteropServices;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice;

/// <summary>
/// Connects the storage-pressure evidence to the estate load governor, per
/// storage target (epic #6907, item #6911). Once every
/// <see cref="EstateLoadTargetMachine.WindowLength"/> it reads what each
/// target recorded in the window and reports the target to
/// <see cref="IEstateLoadInput"/>: a trip when one of the inputs below holds,
/// otherwise clean, so a clean window counts toward recovery at once.
/// </summary>
/// <remarks>
/// <para>
/// <b>Inputs.</b> Only precise inputs are used, because a false trip costs WAL
/// growth. A target trips in a window when:
/// </para>
/// <list type="bullet">
/// <item><description><see cref="EstateLoadCause.Throttle"/> - at least
/// <see cref="ThrottleRetryPercent"/>% of at least
/// <see cref="ThrottleMinimumRequests"/> storage requests were retried for
/// throttling or unavailability;</description></item>
/// <item><description><see cref="EstateLoadCause.WalSaturation"/> - a WAL
/// partition placed on the target crossed its own Saturated threshold for
/// dispatch timeouts, provider failures or flush latency (see
/// <see cref="WalAcutePartitionLedger"/>). Drain lag, pin latency and admission
/// depth never trip: they are retention or pipelining signals that deferring
/// GC would make worse;</description></item>
/// <item><description><see cref="EstateLoadCause.BackgroundStall"/> - a
/// background call failed on storage: a WAL GC head read, scan page or trim, a
/// materialiser-pin census that timed out (against the grain-state target), or
/// a starvation drive's slice read given up at its deadline;</description></item>
/// <item><description><see cref="EstateLoadCause.StorageStall"/> - any call,
/// foreground or background, took at least
/// <see cref="LatticeOptions.EstateStorageStallThreshold"/>.</description></item>
/// </list>
/// <para>
/// When several inputs hold for one target in the same window, the trip names
/// the most specific, in the order listed. A trip on one target never touches
/// another: every input is read against the target its call reached.
/// </para>
/// <para>
/// <b>Evidence</b> is the process's <see cref="StoragePressureRecorder"/>
/// tallies, read as the difference between two windows, and the silo's
/// <see cref="WalAcutePartitionLedger"/>, drained each window. The tallies are
/// process-wide while the governor is per silo, so in a test cluster running
/// several silos in one process every silo's evaluator sees every silo's calls.
/// Calls recorded before the evaluator starts are never judged.
/// </para>
/// <para>
/// <b>Lifecycle.</b> When the silo starts the evaluator binds the stall
/// threshold (<see cref="StoragePressureRecorder.ConfigureStallThreshold"/>),
/// enables the WAL ledger and arms its own one-shot window timer, re-armed after
/// each window. With <see cref="LatticeOptions.EstateLoadSheddingEnabled"/>
/// false it does none of these. Options are read once, from the default
/// (unnamed) <see cref="LatticeOptions"/>.
/// </para>
/// <para>
/// <b>Cost.</b> A window in which nothing tripped reads a handful of counters
/// per target and allocates nothing. Only a trip formats its evidence.
/// </para>
/// </remarks>
internal sealed class EstateLoadInputEvaluator : IHostedService, IDisposable
{
    /// <summary>The fewest storage requests a window must carry before its throttle ratio is judged.</summary>
    internal const int ThrottleMinimumRequests = 50;

    /// <summary>The share of a window's storage requests, in percent, that must be throttle retries to trip.</summary>
    internal const int ThrottleRetryPercent = 1;

    private readonly IEstateLoadInput _input;
    private readonly StorageTargetResolver? _targets;
    private readonly WalAcutePartitionLedger? _walSaturation;
    private readonly Func<StoragePressureTally[]> _tallies;
    private readonly ILogger _logger;
    private readonly TimeProvider _time;
    private readonly bool _enabled;
    private readonly TimeSpan _stallThreshold;
    private readonly List<(string TreeId, int Partition, WalSaturationCause Cause)> _acutePartitions = [];
    private readonly List<WalSaturatedTarget> _walSaturated = [];

    // Parallel to the recorder's append-only tally array: what each target had
    // recorded at the end of the previous window.
    private TargetWindow[] _windows = [];
    private ITimer? _timer;
    private int _disposed;

    /// <summary>
    /// Builds the silo's evaluator from the default (unnamed) options, judging
    /// the process's <see cref="StoragePressureRecorder"/> tallies.
    /// </summary>
    /// <param name="options">The Lattice options monitor.</param>
    /// <param name="input">The governor's input.</param>
    /// <param name="targets">Names the storage target a WAL partition is placed on.</param>
    /// <param name="walSaturation">The WAL partitions whose own acute input crossed its threshold.</param>
    /// <param name="logger">The evaluator's logger.</param>
    /// <param name="timeProvider">The clock; <see cref="TimeProvider.System"/> when omitted.</param>
    public EstateLoadInputEvaluator(
        IOptionsMonitor<LatticeOptions> options,
        IEstateLoadInput input,
        StorageTargetResolver targets,
        WalAcutePartitionLedger walSaturation,
        ILogger<EstateLoadInputEvaluator> logger,
        TimeProvider? timeProvider = null)
        : this(ReadOptions(options), input, targets, walSaturation, logger, timeProvider ?? TimeProvider.System, RegisteredTallies)
    {
    }

    /// <summary>Builds an evaluator over explicit options and tallies. Test seam.</summary>
    /// <param name="options">The options to read the estate load-shedding knobs from.</param>
    /// <param name="input">The governor's input.</param>
    /// <param name="targets">Names a WAL partition's target, or <see langword="null"/> to judge no WAL saturation.</param>
    /// <param name="walSaturation">The acute WAL partition ledger, or <see langword="null"/> for none.</param>
    /// <param name="logger">The evaluator's logger.</param>
    /// <param name="timeProvider">The clock.</param>
    /// <param name="tallies">Returns the tallies to judge; an array that only ever grows at its end.</param>
    internal EstateLoadInputEvaluator(
        LatticeOptions options,
        IEstateLoadInput input,
        StorageTargetResolver? targets,
        WalAcutePartitionLedger? walSaturation,
        ILogger logger,
        TimeProvider timeProvider,
        Func<StoragePressureTally[]> tallies)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(tallies);
        _input = input;
        _targets = targets;
        _walSaturation = targets is null ? null : walSaturation;
        _logger = logger;
        _time = timeProvider;
        _tallies = tallies;
        _enabled = options.EstateLoadSheddingEnabled;
        _stallThreshold = options.EstateStorageStallThreshold;
    }

    /// <summary>The WAL acute-partition ledger this evaluator drains, or <see langword="null"/>. Test seam.</summary>
    internal WalAcutePartitionLedger? WalSaturation => _walSaturation;

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (!_enabled || _timer is not null || Volatile.Read(ref _disposed) != 0)
            return Task.CompletedTask;

        StoragePressureRecorder.ConfigureStallThreshold(_stallThreshold);
        _walSaturation?.Enable();
        Baseline();
        _timer = _time.CreateTimer(
            static state => ((EstateLoadInputEvaluator)state!).OnWindow(),
            this,
            EstateLoadTargetMachine.WindowLength,
            Timeout.InfiniteTimeSpan);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task StopAsync(CancellationToken cancellationToken)
    {
        Dispose();
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        _timer?.Dispose();
    }

    /// <summary>
    /// Judges every target over the window since the previous call and reports
    /// each one to the governor: tripped on the most specific input that holds,
    /// clean otherwise. Driven by the window timer; not safe to call
    /// concurrently with itself.
    /// </summary>
    internal void EvaluateWindow()
    {
        CollectWalSaturation();

        var tallies = _tallies();
        if (_windows.Length < tallies.Length)
            Array.Resize(ref _windows, tallies.Length);

        for (var i = 0; i < tallies.Length; i++)
        {
            var tally = tallies[i];
            ref var window = ref _windows[i];
            var current = tally.ReadCounters();

            // A tally this evaluator has not seen was created since the last
            // window, so everything it holds was recorded in this one.
            var delta = ReferenceEquals(window.Tally, tally) ? current.Since(window.Prior) : current;
            window = new TargetWindow(tally, current);
            Judge(tally.Target, delta);
        }

        // WAL partitions placed on a target this process has recorded no call
        // against still trip it.
        var saturated = CollectionsMarshal.AsSpan(_walSaturated);
        for (var i = 0; i < saturated.Length; i++)
        {
            if (!saturated[i].Reported)
                ReportWalSaturation(ref saturated[i]);
        }

        _walSaturated.Clear();
    }

    private static LatticeOptions ReadOptions(IOptionsMonitor<LatticeOptions> options)
    {
        ArgumentNullException.ThrowIfNull(options);
        return options.Get(Options.DefaultName);
    }

    private static StoragePressureTally[] RegisteredTallies() => StoragePressureRecorder.Registered;

    private static bool IsThrottled(StoragePressureCounters window) =>
        window.Requests >= ThrottleMinimumRequests
        && window.ThrottleRetries * 100 >= window.Requests * ThrottleRetryPercent;

    private static bool IsAcute(WalSaturationCause cause) =>
        cause is WalSaturationCause.DispatchTimeouts or WalSaturationCause.ProviderFailures or WalSaturationCause.FlushLatency;

    private void Baseline()
    {
        var tallies = _tallies();
        var windows = new TargetWindow[tallies.Length];
        for (var i = 0; i < tallies.Length; i++)
            windows[i] = new TargetWindow(tallies[i], tallies[i].ReadCounters());

        _windows = windows;
    }

    private void OnWindow()
    {
        if (Volatile.Read(ref _disposed) != 0)
            return;

        try
        {
            EvaluateWindow();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Estate load input evaluation failed; continuing on the next window.");
        }

        try
        {
            if (Volatile.Read(ref _disposed) == 0)
                _timer?.Change(EstateLoadTargetMachine.WindowLength, Timeout.InfiniteTimeSpan);
        }
        catch (ObjectDisposedException)
        {
            // Disposed between the check and the re-arm; nothing to schedule.
        }
    }

    private void Judge(StorageTargetKey target, StoragePressureCounters window)
    {
        if (target.IsEmpty)
            return;

        var walSaturated = IndexOfWalSaturated(target);
        if (IsThrottled(window))
        {
            if (walSaturated >= 0)
                CollectionsMarshal.AsSpan(_walSaturated)[walSaturated].Reported = true;

            _input.ReportTrip(target, EstateLoadCause.Throttle, string.Create(
                CultureInfo.InvariantCulture,
                $"{window.ThrottleRetries} of {window.Requests} storage requests were retried for throttling or unavailability"));
            return;
        }

        if (walSaturated >= 0)
        {
            ReportWalSaturation(ref CollectionsMarshal.AsSpan(_walSaturated)[walSaturated]);
            return;
        }

        if (window.BackgroundFailures > 0)
        {
            _input.ReportTrip(target, EstateLoadCause.BackgroundStall, string.Create(
                CultureInfo.InvariantCulture,
                $"{window.BackgroundFailures} background storage call(s) failed"));
            return;
        }

        if (window.Stalls > 0)
        {
            _input.ReportTrip(target, EstateLoadCause.StorageStall, string.Create(
                CultureInfo.InvariantCulture,
                $"{window.Stalls} storage call(s) took at least {StoragePressureRecorder.StallThreshold.TotalSeconds:0.###} s"));
            return;
        }

        _input.ReportClean(target);
    }

    private void ReportWalSaturation(ref WalSaturatedTarget saturated)
    {
        saturated.Reported = true;
        _input.ReportTrip(saturated.Target, EstateLoadCause.WalSaturation, string.Create(
            CultureInfo.InvariantCulture,
            $"WAL partition {saturated.Partition} of tree '{saturated.TreeId}' crossed its {WalSaturationSampler.CauseTagValue(saturated.Cause)} saturation threshold"));
    }

    private void CollectWalSaturation()
    {
        if (_walSaturation is null || _targets is null || _walSaturation.Drain(_acutePartitions) == 0)
            return;

        foreach (var (treeId, partition, cause) in _acutePartitions)
        {
            if (!IsAcute(cause))
                continue;

            StorageTargetKey target;
            try
            {
                // The placement this silo last read for the tree; a partition
                // it cannot place is not attributed to any target.
                if (!_targets.TryResolveObservedWalPartition(treeId, partition, out target) || target.IsEmpty)
                    continue;
            }
            catch (Exception)
            {
                continue;
            }

            if (IndexOfWalSaturated(target) < 0)
                _walSaturated.Add(new WalSaturatedTarget(target, treeId, partition, cause));
        }

        _acutePartitions.Clear();
    }

    private int IndexOfWalSaturated(StorageTargetKey target)
    {
        var saturated = CollectionsMarshal.AsSpan(_walSaturated);
        for (var i = 0; i < saturated.Length; i++)
        {
            if (saturated[i].Target.Equals(target))
                return i;
        }

        return -1;
    }

    /// <summary>A target's tally and what it had recorded at the end of the previous window.</summary>
    private readonly record struct TargetWindow(StoragePressureTally? Tally, StoragePressureCounters Prior);

    /// <summary>A target one of whose WAL partitions crossed an acute threshold this window.</summary>
    private struct WalSaturatedTarget(StorageTargetKey target, string treeId, int partition, WalSaturationCause cause)
    {
        public readonly StorageTargetKey Target = target;
        public readonly string TreeId = treeId;
        public readonly int Partition = partition;
        public readonly WalSaturationCause Cause = cause;
        public bool Reported;
    }
}
