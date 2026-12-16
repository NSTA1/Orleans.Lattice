# Durable active-active integration suite

This project exercises grain-call-intensive replication and recovery paths that
are difficult to validate with isolated grain tests. It runs two independent
Orleans sites against Azurite and uses the production Lattice registration,
replication driver, shipper, WAL encoder, replication applier, cursor, and
high-water-mark paths.

The suite, `DurableActiveActiveTests`, is categorized as `Integration` and
`AzureStorageEmulator`. A single
`DurableActiveActiveClusterFixture` is shared by its scenarios. Each
scenario uses its own pre-minted LWW-register tree, so durable state can remain
in place for the whole fixture without tests depending on execution order.

The project also holds two materialised-view topology fixtures, described under
[Materialised-view topologies](#materialised-view-topologies):
`MaterialisedViewTopologyTests`, which stands up its own instance of the same
two-site fixture, and `MaterialisedViewTopologyStartupIntegrationTests`, which
needs no Azurite.

It also carries per-project hygiene fixtures - `DeletionMandateHygieneTests`,
`EmDashHygieneTests`, `IntegrationCategoryHygieneTests` and
`MojibakeHygieneTests` - which are uncategorized, need no Azurite, and are not
selected by the emulator filter under [Running locally](#running-locally).

## Topology

Each site is a separate `TestCluster` with its own cluster identity and service
provider. The sites share an Orleans service ID so a cold restart can reconstruct
the same logical site, but they do not share membership or grain activations.
Each site owns separate grain-state, reminder, and WAL tables. All six tables
have run-unique names, and fixture disposal attempts their best-effort deletion.

```mermaid
flowchart LR
    subgraph SiteA["Site A - independent TestCluster"]
        ClientA["Cluster client A"]
        LatticeA["ILattice grains"]
        WalA["Azure Table WAL provider"]
        ShipperA["Per-tree, Site B shipper"]
        ClientA --> LatticeA
        LatticeA --> WalA
        ShipperA -->|"Read"| WalA
    end

    subgraph SiteB["Site B - independent TestCluster"]
        ClientB["Cluster client B"]
        LatticeB["ILattice grains"]
        WalB["Azure Table WAL provider"]
        ShipperB["Per-tree, Site A shipper"]
        ClientB --> LatticeB
        LatticeB --> WalB
        ShipperB -->|"Read"| WalB
    end

    Transport["FaultInjectingReplicationTransport"]
    ShipperA -->|"ReplicationBatch A -> B"| Transport
    Transport -->|"Decode and apply"| LatticeB
    ShipperB -->|"ReplicationBatch B -> A"| Transport
    Transport -->|"Decode and apply"| LatticeA

    subgraph Azurite["Azurite durable boundary"]
        StateA[("Site A grain state")]
        ReminderA[("Site A reminders")]
        WalTableA[("Site A WAL")]
        StateB[("Site B grain state")]
        ReminderB[("Site B reminders")]
        WalTableB[("Site B WAL")]
    end

    LatticeA -.-> StateA
    ShipperA -.-> StateA
    ShipperA -.-> ReminderA
    WalA -.-> WalTableA
    LatticeB -.-> StateB
    ShipperB -.-> StateB
    ShipperB -.-> ReminderB
    WalB -.-> WalTableB
```

The transport is in-process, but the replication payload follows the production
shape. It routes by cluster ID, decodes the framed entries with the destination
site's canonical `IWalRecordEncoder`, invokes its `IReplicationApplier`, and
returns the receiver high-water mark in the acknowledgement. Fault controls are
inserted around this path rather than replacing the shipper or applier.

```mermaid
sequenceDiagram
    participant Writer as Site A ILattice
    participant WAL as Site A durable WAL
    participant SenderState as Site A durable shipper state
    participant CursorRegistry as Site A cursor registry
    participant Shipper as Site A shipper
    participant Transport as Fault transport
    participant Decoder as Site B WAL decoder
    participant Applier as Site B replication applier
    participant State as Site B durable state and HWM

    Writer->>WAL: Append local mutation
    SenderState-->>Shipper: Restore durable peer cursor
    WAL->>Shipper: Read from durable peer cursor
    Shipper->>Transport: Send framed replication batch
    Note over Transport,Applier: Partition, apply-boundary gate, or lost-ack fault may be injected
    Transport->>Decoder: Decode destination records
    Decoder->>Applier: ApplyBatchAsync
    Applier->>State: Merge mutation and advance receiver HWM
    State-->>Applier: Durable apply completes
    Applier-->>Transport: ApplyResult with high-water mark
    Transport-->>Shipper: ReplicationAck
    Shipper->>SenderState: Persist advanced peer cursor
    Shipper->>CursorRegistry: Report safe trim frontier
```

## Fixture lifecycle

- `OneTimeSetUp` probes Azurite and starts both sites once.
- The scenario tree IDs, plus the replicated source and view trees of the
  materialised-view topologies, are placed in both sites' replicated-tree
  map before startup, allowing the production replication activation service
  to start every shipper.
- A cold restart disposes and rebuilds a site's `TestCluster` with the same
  cluster ID, service ID, and table names. Only process-local state is lost.
- Per-test teardown heals partitions, releases one-shot gates, clears transient
  faults, and restarts a site if a failed scenario left it stopped.
- `OneTimeTearDown` stops both sites, clears transport state, and attempts
  best-effort deletion of the six run-specific Azurite tables.

## Scenario matrix

| Test | Execution path exercised | Concepts and assertions |
|---|---|---|
| `Sender_crash_before_and_after_acknowledgement_preserves_writes_and_tolerates_duplicate_apply` | Site A write -> durable WAL -> Site B apply -> rejected acknowledgement and directed partition -> Site A cold restart -> replay. It then sends acknowledged writes through a sequencing barrier and restarts Site A again. | Lost acknowledgement after durable receiver apply, at-least-once delivery, idempotent LWW merge, durable sender cursor advancement, and suppression of replay once a later acknowledged batch proves the cursor passed the entry. |
| `Receiver_crash_during_apply_retries_and_converges_after_restart` | Site A write -> batch decode against Site B -> one-shot gate at the apply boundary -> Site B cold restart -> stale attempt rejected -> production sender retry against the rebuilt site. | Receiver replacement during an in-flight delivery, stale service-provider detection, retry without data loss, and convergence on both writer and receiver. |
| `One_site_stopped_while_peer_continues_writing_catches_up_after_cold_start` | Initial A -> B replication -> stop Site B -> two writes on Site A while B is absent -> start Site B with the same identity and tables -> backlog drain. | Independent-site availability, durable sender backlog, peer outage, cold-start catch-up, and continued writes while the remote site is offline. |
| `Both_sites_cold_restarted_preserve_old_data_and_converge_new_bidirectional_writes` | Replicate a durable value -> cold restart Site A and Site B -> read the old value from both -> write independently on both sites -> replicate in both directions. | Durable data recovery across a full topology restart, followed by renewed bidirectional replication. |
| `Bidirectional_partition_with_concurrent_writes_and_restart_heals_and_converges` | Partition A -> B and B -> A -> distinct-key writes on both sites -> cold restart Site A while isolated -> prove remote writes remain invisible -> heal both links -> drain both backlogs. | Active-active availability during partition, durable local writes, restart while partitioned, isolation before heal, CRDT convergence after heal, and bidirectional backlog recovery. |
| `Wal_gc_across_restart_does_not_trim_unshipped_entries` | Establish an acknowledged positive cursor -> explicitly trim the shipped prefix -> partition A -> B -> append an unshipped suffix -> run GC -> cold restart Site A -> explicitly re-report the same known-safe cursor -> run GC again -> heal and replicate. | Azure Table WAL-provider trimming against Azurite, positive cursor-based GC rather than a vacuous no-op, lagging-peer retention, oldest-available HLC stability, restart safety, and eventual delivery of the protected suffix. |
| `Shipper_cursor_and_receiver_hwm_recover_across_restart_without_data_loss` | Eight Site A writes -> receiver applies first batch -> acknowledgement rejected and A -> B partitioned -> cold restart both sites -> heal -> replay unresolved delivery -> verify all keys and exact counts -> write from Site B. | Uncertain delivery across a double restart, duplicate replay tolerance, final state consistent with recovered replication metadata, no data loss, and post-recovery progress in the reverse direction. The test observes behavior rather than reading the internal HWM directly. |
| `Replication_resumes_after_restart_without_manual_shipper_wake` | Stop Site B -> create two-entry backlog on Site A -> cold restart Site A while B remains down -> start Site B -> wait without additional writes or internal wake calls. | Startup driver activation, shipper phase-timer recovery, durable backlog across sender and receiver outages, and convergence without operator or test-side re-priming. |

## Materialised-view topologies

`MaterialisedViewTopologyTests`, categorized `Integration` and
`AzureStorageEmulator`, writes one row into the source tree of each supported
view replication topology on Site A, activates and drains every view on both
sites, and asserts which site maintains which view:

| Topology | Expected behaviour |
|---|---|
| `LatticeViewReplicationMode.DeriveLocally` | The source tree replicates, and each site derives the view independently from its own copy; both sites hold a view cursor pin on the source. |
| `LatticeViewReplicationMode.ShipView`, producer inferred | The source is not replicated, so only Site A holds it: Site A derives the view and ships the view tree, and the source-less Site B receives the view without deriving it or pinning a cursor. |
| `LatticeViewReplicationMode.ShipView` with `LatticeViewOptions.ShipViewProducerClusterId` naming Site A | The source replicates to Site B, but only the named producer derives the view; Site B receives the shipped view and pins no cursor. |

`MaterialisedViewTopologyStartupIntegrationTests`, categorized `Integration`
only, starts a single-silo `TestCluster` against in-memory storage once per
rejected topology and asserts that silo start fails with the expected message:
a `DeriveLocally` view whose view tree is also replicated, a `ShipView` view
whose view tree is not replicated, a replicated `ShipView` source with no
`ShipViewProducerClusterId`, and a source-less `ShipView` that nevertheless
names a producer. It needs no Azurite, so the filter below does not select it.

## Running locally

Start Azurite with its default development-storage endpoints (ports
10000-10002; the container command under
[Starting Azurite](../../.github/instructions/testing.instructions.md#starting-azurite---and-why-a-green-run-without-it-is-a-false-green)
in the testing instructions does this), then run:

```powershell
dotnet test test\lattice.integration\Orleans.Lattice.Integration.Tests.csproj `
  --configuration Release `
  --filter "TestCategory=AzureStorageEmulator&TestCategory!=Chaos"
```

If Azurite is unreachable, the fixture reports the suite as inconclusive rather
than substituting in-memory storage. NUnit counts an inconclusive test as neither
passed, failed nor skipped, so read the `Total` count rather than the banner.
Pull-request CI selects this project like
any other package, through the test-only package allow-list in
`.github/workflows/select-test-packages.sh`, so a change to the suite or to a
project it references plans it onto a test leg that runs an Azurite service. The
nightly coverage workflow runs it as well, and the `release-gate` job in `ci.yml`
runs it once more on every `release/**` push as the pre-publication gate;
`publish.yml` verifies that gate passed on the tag's exact SHA rather than
re-running it for each package tag.
