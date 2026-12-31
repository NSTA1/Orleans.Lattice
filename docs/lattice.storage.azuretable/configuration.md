---
agent_spec: "docs/agents/deployment.yaml"
---

# Configuration

This document covers `AzureTableWalStorageOptions`, the public configuration surface for `Orleans.Lattice.Storage.AzureTable`. Register the provider with `AddAzureTableWalStorage`; see [API Reference](api.md) for public types and [Architecture](architecture.md) for behavioural details.

## Registering the provider

```csharp verify
using Orleans.Lattice.Storage.AzureTable;

siloBuilder.AddAzureTableWalStorage(o =>
{
    o.ConnectionString = "UseDevelopmentStorage=true";
    o.TableName = "OrleansLatticeWal";
});
```

Each registration must configure **exactly one** authentication mode. The connection-string form above is one option; the three registrations below show the other mutually exclusive alternatives - pick whichever one matches your deployment, not more than one:

```csharp verify
using Azure.Core;
using Azure.Data.Tables;
using Orleans.Lattice.Storage.AzureTable;

TokenCredential tokenCredential = null!;
TableSharedKeyCredential sharedKeyCredential = null!;
TableServiceClient serviceClient = null!;

siloBuilder.AddAzureTableWalStorage(o =>
{
    o.ServiceUri = new Uri("https://account.table.core.windows.net");
    o.TokenCredential = tokenCredential;
});

siloBuilder.AddAzureTableWalStorage(o =>
{
    o.ServiceUri = new Uri("https://account.table.core.windows.net");
    o.SharedKeyCredential = sharedKeyCredential;
});

siloBuilder.AddAzureTableWalStorage(o =>
{
    o.ServiceClient = serviceClient;
});
```

## Options Reference - `AzureTableWalStorageOptions`

### Authentication and client

| Option | Type | Default |
|---|---|---|
| [`ConnectionString`](#connectionstring) | `string?` | `null` |
| [`ServiceUri`](#serviceuri) | `Uri?` | `null` |
| [`TokenCredential`](#tokencredential) | `TokenCredential?` | `null` |
| [`SharedKeyCredential`](#sharedkeycredential) | `TableSharedKeyCredential?` | `null` |
| [`ServiceClient`](#serviceclient) | `TableServiceClient?` | `null` |
| [`TableName`](#tablename) | `string` | `"OrleansLatticeWal"` |
| [`ConfigureClientOptions`](#configureclientoptions) | `Action<TableClientOptions>?` | `null` |

### Retry options

| Option | Type | Default |
|---|---|---|
| [`RetryMaxAttempts`](#retrymaxattempts) | `int?` | `null` |
| [`RetryDelay`](#retrydelay) | `TimeSpan?` | `null` |
| [`RetryMaxDelay`](#retrymaxdelay) | `TimeSpan?` | `null` |
| [`RetryNetworkTimeout`](#retrynetworktimeout) | `TimeSpan?` | `10 s` |
| [`RetryMode`](#retrymode) | `RetryMode?` | `null` |

### Commit pipeline options

| Option | Type | Default |
|---|---|---|
| [`PipelinePhaseTwoCommits`](#pipelinephasetwocommits) | `bool` | `false` |
| [`EliminateCandidateRowOnHotPath`](#eliminatecandidaterowonhotpath) | `bool` | `true` |
| [`PipelinedPhaseTwoFaultHandler`](#pipelinedphasetwofaulthandler) | `Action<Exception>?` | `null` |
| [`PhaseTwoCoalescingWindow`](#phasetwocoalescingwindow) | `TimeSpan` | 5 ms |
| [`PhaseTwoCommitTimeout`](#phasetwocommittimeout) | `TimeSpan?` | 12 seconds |
| [`PhaseOneTransientRetryMaxAttempts`](#phaseonetransientretrymaxattempts) | `int` | `2` |
| [`PhaseOneTransientRetryBaseDelay`](#phaseonetransientretrybasedelay) | `TimeSpan` | 25 ms |

### Read options

| Option | Type | Default |
|---|---|---|
| [`ReadBatchFetchConcurrency`](#readbatchfetchconcurrency) | `int` | `8` |

### Saturation options

| Option | Type | Default |
|---|---|---|
| [`HonorSaturationSignal`](#honorsaturationsignal) | `bool` | `true` |
| [`SaturationShortCircuitCooldown`](#saturationshortcircuitcooldown) | `TimeSpan` | 2 seconds |

### Trim options

| Option | Type | Default |
|---|---|---|
| [`TrimFullSweepInterval`](#trimfullsweepinterval) | `TimeSpan` | 6 hours |

### Compression options

| Option | Type | Default |
|---|---|---|
| [`Compression`](#compression) | `LatticeCompression` | `Zstd` |
| [`CompressionMinPayloadBytes`](#compressionminpayloadbytes) | `int` | 256 |

Every non-null default above is also published as a public member of `AzureTableWalStorageOptions`: the constants `DefaultTableName`, `DefaultPipelinePhaseTwoCommits`, `DefaultEliminateCandidateRowOnHotPath`, `DefaultHonorSaturationSignal`, `DefaultPhaseOneTransientRetryMaxAttempts`, `DefaultReadBatchFetchConcurrency`, `DefaultCompression`, and `DefaultCompressionMinPayloadBytes`, and the `static readonly` `TimeSpan` fields `DefaultRetryNetworkTimeout`, `DefaultPhaseTwoCoalescingWindow`, `DefaultPhaseTwoCommitTimeout`, `DefaultSaturationShortCircuitCooldown`, `DefaultTrimFullSweepInterval`, and `DefaultPhaseOneTransientRetryBaseDelay`. `DefaultPhaseOneTransientRetryMaxDelay` (250 ms) is not an option's default but the fixed cap on the phase-1 retry backoff.

## Option guidance

### `ConnectionString`

Storage account connection string. Use this for Azurite, development, or deployments that manage secrets outside the Azure identity stack. Mutually exclusive with `ServiceUri`, credentials, and `ServiceClient`.

### `ServiceUri`

Azure Table service endpoint. Pair it with exactly one credential: `TokenCredential` or `SharedKeyCredential`.

### `TokenCredential`

Azure identity credential used with `ServiceUri`. This is the preferred production shape for managed identity or workload identity.

### `SharedKeyCredential`

Shared-key credential used with `ServiceUri`. Mutually exclusive with `TokenCredential`.

### `ServiceClient`

Pre-built `TableServiceClient` supplied by the host. When set, the provider uses it verbatim. `ConfigureClientOptions`, retry knobs, and provider-attached Azure SDK policies do not modify the supplied client; the host owns its options, pipeline, and lifetime.

### `TableName`

Azure Table name used for WAL storage. Defaults to `AzureTableWalStorageOptions.DefaultTableName`. The table is created on first use. Use distinct table names when sharing one storage account across independent Lattice deployments.

### `ConfigureClientOptions`

Callback used only when the provider constructs a `TableServiceClient`. Retry knobs are applied before this callback, so callback changes have final say. Add custom policies with `AddPolicy` rather than replacing the whole retry setup unless you intentionally want to own it.

### `RetryMaxAttempts`

Overrides the Azure SDK retry count after the initial attempt. `null` leaves the SDK default. `0` disables retries. Must be non-negative.

### `RetryDelay`

Overrides the Azure SDK base retry delay. `null` leaves the SDK default. Must be non-negative and must not exceed `RetryMaxDelay` when both are set.

### `RetryMaxDelay`

Overrides the Azure SDK maximum retry delay. `null` leaves the SDK default. Must be non-negative and at least `RetryDelay` when both are set.

### `RetryNetworkTimeout`

Overrides the Azure SDK per-attempt network timeout. Defaults to `10 s` - a finite bound below the WAL flush budget so a stuck request surfaces a fault into the WAL shard's failure handler (which releases and recovers the slot) instead of being abandoned while the transport zombies on for the SDK's unbounded ~100 s default. Set to `null` to restore the SDK default; must be positive when set. Prevents one stuck request from occupying a WAL slot - and, under a sustained storage brown-out, accumulating into hundreds of zombie attempts that self-sustain the brown-out.

### `RetryMode`

Overrides the Azure SDK retry mode. `null` leaves the SDK default, usually exponential backoff.

```csharp verify
using Azure.Core;
using Orleans.Lattice.Storage.AzureTable;

siloBuilder.AddAzureTableWalStorage(o =>
{
    o.ConnectionString = "UseDevelopmentStorage=true";
    o.RetryMaxAttempts = 2;
    o.RetryDelay = TimeSpan.FromMilliseconds(50);
    o.RetryMaxDelay = TimeSpan.FromSeconds(1);
    o.RetryNetworkTimeout = TimeSpan.FromSeconds(5);
    o.RetryMode = RetryMode.Exponential;
});
```

### `PipelinePhaseTwoCommits`

When `false`, the default, an append returns only after its own completion is stored, so a confirmed append is in the log. A failed completion surfaces on the append it belongs to.

> **Warning:** `true` can lose acknowledged writes. An append then returns while its own completion is still open, and when that completion does not land, the batch can be deleted by recovery without an error to its caller. See [Acknowledged writes lost under pipelining](architecture.md#acknowledged-writes-lost-under-pipelining-issue-7016). The provider logs a warning at start while the option is on.

The default costs a single append the wait for its completion. Under load the shard commits all waiting batches in one transaction, so appends in flight together share that cost. Calls still wait longer: on local storage emulators, beside heavy batches and range deletes, point writes, atomic batches and scans took 1.3 to 1.7 times as long as before the default changed ([#7016](https://github.com/NSTA1/Orleans.Lattice/issues/7016)). Not measured on Azure.

With `true` there is also a bounded read visibility lag: the trailing batch on a shard is not readable until its completion lands. The reported highest offset does not lag. Callers that need read-after-write in that mode await the provider's phase-two flush barrier; see [Architecture](architecture.md#read-visibility-lag-under-pipelining).

While the option is on, the provider stores no [packed batches](architecture.md#packed-batches), so every append takes two storage calls.

The option can be changed with a rolling restart: both modes read the same stored formats, and silos in different modes can share the storage.

### `EliminateCandidateRowOnHotPath`

When `true`, the provider removes an extra recovery-marker write from the normal append path. Recovery finds an interrupted batch by its stored entry rows and the committed shard tail in either mode, so the option can be changed in both directions. Releases up to 10.6.0 that run with `false` look for the recovery marker only: before you move from `true` to `false` on such a release, drain pending appends and let reconciliation complete with `true`. In a rolling upgrade from one that runs with `false`, keep `false` until the last of its silos is gone.

### `PipelinedPhaseTwoFaultHandler`

Optional observer invoked once for every pipelined completion that faults, whether or not a successor append later observes the same fault, so a fault on a shard that goes idle before a successor append arrives still reaches the application. Because one fault can be reported both here and to that successor, the delegate should be idempotent and observability-only. Exceptions thrown by the delegate are ignored. It is never invoked when `PipelinePhaseTwoCommits` is `false`, because every append then observes its own completion.

```csharp verify
using Orleans.Lattice.Storage.AzureTable;

siloBuilder.AddAzureTableWalStorage(o =>
{
    o.ConnectionString = "UseDevelopmentStorage=true";
    o.PipelinedPhaseTwoFaultHandler = static ex => _ = ex.Message;
});
```

### `PhaseTwoCoalescingWindow`

Maximum wait after the first pending completion arrives so more completions can be coalesced into the same Azure Table transaction. The completion waits only while another append of the same shard is writing its entry rows, and leaves once all of those have arrived ([#7113](https://github.com/NSTA1/Orleans.Lattice/issues/7113)). With `PipelinePhaseTwoCommits` on, it always waits the full time. Default is 5 ms. Must be non-negative. Use `TimeSpan.Zero` to commit as soon as work is available.

### `PhaseTwoCommitTimeout`

Per-commit deadline for the ordered completion transaction. Default is 12 seconds. Set to `null` to make completion unbounded, or set a positive `TimeSpan` tuned above the worst commit latency a browned-out account produces and below the silo-level timeout.

The deadline bounds how long the shard waits, not the transaction: on a timeout the waiting batches fail fast, but the abandoned transaction keeps running to a real outcome, because the service may already hold it and can still apply it. The shard's post-failure resync waits for it before reading the log, so the writer never resumes beneath rows that transaction then writes. A transaction still running 60 seconds after it was abandoned is cancelled so the wait stays bounded.

The 12-second default comes from multi-silo real-Azure measurement: one storage account under about 36k keys/s had a 6-9 second latency brown-out in which completion transactions took up to 6 seconds. The former 3-second default tripped on every shard at once and turned that brown-out into a failure storm; with no deadline the same run failed no keys. 12 seconds leaves 2x headroom over that worst case while staying below the 15-second WAL flush timeout and the silo request timeout, so a genuinely wedged shard is still broken.

```csharp verify
using Orleans.Lattice.Storage.AzureTable;

var options = new AzureTableWalStorageOptions
{
    ConnectionString = "UseDevelopmentStorage=true",
    PhaseTwoCommitTimeout = TimeSpan.FromSeconds(30),
};
```

### `PhaseOneTransientRetryMaxAttempts`

Number of additional in-place retries the provider issues when a phase-1 batch commit faults transiently. Each retry resubmits the byte-identical batch at the same offsets, so an already-durable prior attempt is resolved as an idempotent-replay success and a genuine offset collision still surfaces immediately without retry. Default is 2 (three attempts total); each retry increments `orleans.lattice.provider.phase1.transient_retries`. Set to 0 to surface every transient fault immediately. This knob is not validated: a negative value is treated as 0. A fault surfaced after any attempt that may still commit - a retried one, a timeout, a transient status or a transport failure - is reported to the WAL shard as an unknown outcome, so the shard fences the batch's offsets until the batch's first entry row is present or 60 seconds pass without it ([Abandoned flushes](../lattice/wal.md#abandoned-flushes-holes-and-the-trim-watermark)).

### `PhaseOneTransientRetryBaseDelay`

Base delay for the jittered backoff between phase-1 transient retries. The wait before the n-th retry (1-based) is a random value in `[0, BaseDelay * n)`, capped at 250 ms (`AzureTableWalStorageOptions.DefaultPhaseOneTransientRetryMaxDelay`), so multiple hot shards do not retry in lockstep. Default is 25 ms. Set to `TimeSpan.Zero` to retry without delay. This knob is not validated: a negative value also retries without delay.

### `ReadBatchFetchConcurrency`

How many per-batch row queries one WAL read may have in flight at once. Every appended batch is its own table partition, so a read over many small batches costs one query per batch; issued one after another, a 256-entry replay slice over batches of about seven entries is about 39 round trips, which made a cold-restart leaf replay take minutes against remote storage (issue #5877). Above `1`, a read starts the queries for the next batches its window needs while it consumes the current one.

What a read returns does not change: rows are consumed strictly in offset order, so the entries, their order, the entry cap and a filtered read's trailing routing-only entry are identical to the serial read. A batch is started early only while the batches already in flight cannot fill the window by their manifest extents, so no batch is queried that the serial read would not have queried; when the extents over-state the rows present, the window is filled by later rounds.

The manifest rows that locate those batches are read a page at a time (issue #6166). The first page holds about as many rows as the read's entry cap can span, since a batch holds at most 100 entries; each later page is four times larger, up to the service's 1,000-row page. Only each row's key and last offset are read. A read far behind the tail therefore no longer receives up to 1,000 manifest rows to use a handful of them.

Default is 8. `1` restores the serial read, and values below `1` are treated as `1`. The cost is request rate: peak table queries per second scale with this value times the number of concurrent readers, which during a cold restart is the silo's WAL replay permit count (`LatticeOptions.WalMaterialiserMaxConcurrentReplays`). Lower it if the account throttles reads.

```csharp verify
using Orleans.Lattice.Storage.AzureTable;

var serialReads = new AzureTableWalStorageOptions
{
    ConnectionString = "UseDevelopmentStorage=true",
    ReadBatchFetchConcurrency = 1,
};
```

### `HonorSaturationSignal`

When `true`, and when `IWalSaturationSignal` is registered, the provider attaches `SaturationAwareRetryPolicy` to clients it constructs. The first attempt reaches the network; retry attempts can short-circuit while aggregate WAL state is saturated. A WAL read whose retry is short-circuited surfaces as a `LatticeSaturatedException`, not as a raw `503`. Set to `false` to leave Azure SDK retries unguarded.

### `SaturationShortCircuitCooldown`

Sticky window after the last saturated observation during which retry attempts continue to short-circuit. Default is 2 seconds. Must be non-negative. Set to `TimeSpan.Zero` to consult only the present aggregate state.

```csharp verify
using Orleans.Lattice.Storage.AzureTable;

var optionsWithCooldownOverride = new AzureTableWalStorageOptions
{
    ConnectionString = "UseDevelopmentStorage=true",
    HonorSaturationSignal = true,
    SaturationShortCircuitCooldown = TimeSpan.FromSeconds(5),
};
```

### `TrimFullSweepInterval`

Least time between two trims of one WAL partition, on one provider instance, that sweep its batch partitions from the first rather than from the previous trim watermark. Default is 6 hours. Must be non-negative; `TimeSpan.Zero` makes every trim a full sweep. A provider instance schedules the first full sweep of each WAL partition at a random point within one interval of first trimming it, so a restart does not line up every partition's full sweep at once. A full sweep reaches entry rows that no commit metadata names and that landed below an earlier watermark - the rows a refused or failed append leaves when its writer stops before reconciling - at the cost of extra query pages over the range earlier trims emptied. See [Trim and the sweep](architecture.md#trim-and-the-sweep).

```csharp verify
using Orleans.Lattice.Storage.AzureTable;

var optionsWithDailyFullSweep = new AzureTableWalStorageOptions
{
    ConnectionString = "UseDevelopmentStorage=true",
    TrimFullSweepInterval = TimeSpan.FromHours(24),
};
```

### `Compression`

Stored WAL payload compression algorithm. Default is `LatticeCompression.Zstd`; set `LatticeCompression.None` to store payloads verbatim. Rows are self-describing, so changing this option affects newly written rows while older rows continue to decode with their recorded tags.

Compression also decides whether a large entry fits. Each entry is stored in one binary property, which the Azure Table service limits to 64 KiB, measured on the stored bytes. With `LatticeCompression.None`, or for a payload compression cannot shrink, an entry fails as soon as its encoded record exceeds 64 KiB; a compressible one fits while its compressed form stays under the limit. See [Architecture](architecture.md#transactional-batch-contract).

### `CompressionMinPayloadBytes`

Minimum encoded payload size at which compression is attempted. Default is 256 bytes. Must be non-negative. Ignored when `Compression` is `LatticeCompression.None`.

```csharp verify
using Orleans.Lattice;
using Orleans.Lattice.Storage.AzureTable;

siloBuilder.AddAzureTableWalStorage(o =>
{
    o.ConnectionString = "UseDevelopmentStorage=true";
    o.Compression = LatticeCompression.None;
    o.CompressionMinPayloadBytes = 0;
});
```

## Validation

When the provider is constructed it rejects a negative `CompressionMinPayloadBytes` (`ArgumentOutOfRangeException`), a registered `ILatticeCompressor` that claims `LatticeCompression.None` or shares an algorithm tag with another registered compressor (`ArgumentException`), and a `Compression` algorithm other than `None` for which no `ILatticeCompressor` is registered (`InvalidOperationException`).

At first use - when it builds its Azure SDK client and creates the table - the provider validates the following, throwing `InvalidOperationException` on a violation:

- Exactly one authentication mode is configured.
- `TableName` is non-empty.
- Credential modes are mutually exclusive.
- Retry values are within valid ranges.
- `RetryDelay` does not exceed `RetryMaxDelay` when both are set.
- `PhaseTwoCoalescingWindow`, `SaturationShortCircuitCooldown` and `TrimFullSweepInterval` are non-negative.
- `PhaseTwoCommitTimeout` is positive when set.
- `CompressionMinPayloadBytes` is non-negative.

## See also

- [Core WAL Storage Providers](../lattice/wal-storage-providers.md) - provider seam and placement.
- [WAL tuning](../lattice/wal-tuning.md) - batch sizing and provider saturation envelope.
- [WAL saturation signal](../lattice/wal-saturation-signal.md) - saturation classifier used by retry short-circuiting.
