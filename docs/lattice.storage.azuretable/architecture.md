---
agent_spec: "docs/agents/deployment.yaml"
---

# Architecture

`Orleans.Lattice.Storage.AzureTable` is a durable implementation of the core `IWalStorageProvider` seam. The core WAL grain decides what to append, when to trim, and how consumers read; the Azure Table provider decides how those append, read, trim, and reconcile calls are represented in Azure Table Storage.

For the core WAL contract and placement model, see [WAL Storage Providers](../lattice/wal-storage-providers.md). For replication consumption of the WAL, see [Replication WAL](../lattice.replication/wal.md).

## High-level pipeline

```mermaid
flowchart LR
    Writer[Core WAL writer] -->|IWalStorageProvider append| Provider[AzureTableWalStorageProvider]
    Provider -->|entry transaction| Batch[(Per-append batch partition)]
    Provider -->|ordered completion, with the entries of small batches| Manifest[(Per-partition commit metadata)]
    Manifest --> Tail[(Committed shard tail)]
    Reader[Core WAL reader] -->|IWalStorageProvider read| Provider
    Provider -->|committed batch order| Batch
    Recovery[Activation reconciliation] --> Provider
    Recovery -->|complete or remove interrupted batches| Manifest
```

The provider keeps each tree/WAL-partition stream ordered while allowing append payloads to land in per-batch storage partitions. Each commit writes the metadata of the batches pending at that moment in ascending start-offset order, and the stored partition tail is the high-water mark of the batches committed so far, so it never moves backward.

## Storage layout

The table is split by behaviour, not by public .NET type:

| Stored data | Behaviour |
|---|---|
| Entry rows | Store one retained WAL entry payload and its offset. Rows for one append batch are written together in one Azure Table transaction. A [packed batch](#packed-batches) has none. |
| Batch partition | Groups the entry rows for one append batch. Separate batches use separate partitions so concurrent shard work is not forced through one storage partition for the entry payloads. |
| Commit metadata | Records that a batch is committed and the inclusive offset range it covers. Reads enumerate committed metadata in offset order before fetching entry rows. The row of a [packed batch](#packed-batches) also holds its entries. |
| Tail metadata | Stores the highest committed offset for a shard. Highest-offset recovery is a point read rather than a scan over all entries. |
| Trim watermark | Records the highest offset a trim has covered for a shard, so a reader can tell a trimmed range from a hole. It is written durably before a trim deletes any entry and never lowered. |
| Recovery markers or discoverable batch state | Lets reconciliation find interrupted appends after a crash and complete those above the tail or remove leftovers the tail has passed. |

Tree ids are encoded for Azure Table key safety. The table is created on first use. Use a non-default `TableName` when multiple deployments share one storage account.

## Transactional batch contract

Every append preserves the public WAL invariants:

1. The supplied offsets must be dense within each batch; across batches the producer allocates them densely, in allocation order.
2. Entry payload rows for one batch are committed atomically by Azure Table Storage.
3. Each commit writes the pending batches' metadata in ascending start-offset order.
4. The stored tail never moves backward. Batches whose entry writes finish out of order can commit out of order, so the tail can pass a lower batch that is still in flight; if that batch then fails, its offsets stay an honest gap beneath the tail, as the core WAL contract permits.
5. A failed append does not expose a partial visible batch.
6. Trim can remove old retained rows, but it never moves the committed tail backward.

Azure Table transactions are limited to 100 entities and a 4 MiB total payload. The provider exposes `AzureTableWalStorageProvider.MaxEntriesPerBatch = 100`, and the core WAL batch defaults use the same figures: `LatticeOptions.WalMaxBatchEntries` defaults to 100 entries and `WalMaxBatchBytes` to 4 MiB of encoded payload, measured before compression. For throughput and pending-depth tuning, see [WAL tuning](../lattice/wal-tuning.md).

A single entry has a much smaller limit. Each entry is stored as one entity whose whole encoded record - after compression, when it applies - is a single binary property, and the Azure Table service data model limits a binary property to 64 KiB (and an entity to 1 MiB). The provider neither splits a payload across properties or rows nor checks its size, so an entry whose stored payload exceeds 64 KiB is rejected by the service. Because a batch commits in one transaction, the whole append fails with it, including every other entry in the same batch, and the rejection is not a transient fault, so it is not retried in place. Compression can bring a compressible payload under the limit; an incompressible payload, or any payload with `Compression` set to `LatticeCompression.None`, is stored verbatim.

## Commit pipeline

A small batch is stored and committed in [one transaction](#packed-batches). Any other append has three behavioural stages. The first two run concurrently, and the third starts only once both have landed:

1. **Prepare recovery state.** The provider records enough information to distinguish an interrupted append from a committed append during the next reconciliation pass. With `EliminateCandidateRowOnHotPath = true`, the normal path skips an extra recovery-marker write and relies on discoverable batch state plus the committed tail.
2. **Write entries.** Entry payload rows are written in a single Azure Table transaction for that batch.
3. **Complete in offset order.** Each commit writes the metadata of the completions pending at that moment in ascending offset order and raises the shard tail to the highest end offset committed so far; the tail never moves backward. Under load, multiple completions can be coalesced into one transaction, bounded by Azure Table transaction limits.

By default an append returns only after its own completion is stored, so a confirmed append is in the log. `PipelinePhaseTwoCommits = true` lets a caller return after durable entry write and observation of the previous pending completion for the shard, while its own completion is still open. That is faster for a single append and can lose acknowledged writes; see [Acknowledged writes lost under pipelining](#acknowledged-writes-lost-under-pipelining-issue-7016). `PipelinedPhaseTwoFaultHandler` exists so an idle shard in that mode can still report a completion fault for observability.

### Packed batches

A batch whose entries take up to 64 KiB together, after compression, has no entry rows. Its commit metadata row holds the entries, so the completion transaction stores and commits the batch at once, and the append waits for one storage call instead of two. The row key of such a batch is the usual one with an `i` at the end. The number of entries does not matter. Both forms lie side by side in one log for good, and nothing converts one into the other.

Everything else about the completion stays as described below: the order, the coalescing (up to 49 batches and 2 MiB of packed entries in one transaction), the [commit fence](#commit-fence), the overlap rejection and the deadline. What differs:

- **Nothing of the batch is stored before it is committed.** A completion that fails leaves nothing for reconciliation to complete or to remove, and its writer appends the entries again. A completion that lands late is refused by the fence like any other. On a WAL partition that has no tail row yet it can still land after a recovery, above everything a reader has passed.
- **A replay is proven by the entries themselves.** The stored entries are compared byte for byte, not only the end offset and the byte count.
- **A trim deletes the batch as a whole.** While the trim watermark is inside a packed batch, reads leave out the entries at or below it, and the row stays until the watermark reaches its end.
- **An append at the start of a batch that is already stored takes that batch's form,** so one start never has both.

The provider packs batches only while every silo of the cluster runs a release that reads them, which it takes from the cluster's own list of silos and grain types; it needs no setting. It never packs under `PipelinePhaseTwoCommits = true`, which confirms an append before its completion, and never in a provider that no silo uses, for example one that a tool has built.

#### Rolling upgrade from 10.6.0

Releases up to 10.6.0 cannot read a packed batch. During a rolling upgrade the new silos therefore store every batch as entry rows until the last old silo has gone, and pack from then on. A silo that is shutting down counts until it has stopped. If an old silo joins again later, the new silos stop packing while it is there.

No shard may hand slots to another one during the upgrade either, and 10.6.0 does that by itself: see [Adaptive Shard Splitting - Rolling upgrade from 10.6.0](../lattice/shard-splitting.md#rolling-upgrade-from-1060) for what to switch off first.

**Finish the upgrade, and do not add a silo of 10.6.0 or earlier afterwards.** It fails at the first packed batch it reads, trims or looks up, with `FormatException: The input string '...i' was not in a correct format`, so the calls that need such a log partition fail on that silo. It deletes no packed batch, and a silo of the newer release that opens the partition afterwards reads everything. Make sure, too, that each old silo has really stopped: one that keeps running after the cluster has given it up still confirms writes before they are in the log ([issue #7016](#acknowledged-writes-lost-under-pipelining-issue-7016)), and they are lost where another silo has written since.

### Acknowledged writes lost under pipelining (issue #7016)

With `PipelinePhaseTwoCommits = true` a batch is confirmed before its own completion lands. If the completion then does not land, the batch has entry rows but no commit metadata, so no reader returns it. Recovery rolls such a batch forward only while it starts above the stored tail. It is deleted, without an error to its caller, when:

- its completion fails and the next append on the shard moves the tail past it;
- another silo has taken the shard over and committed past it;
- on releases up to 10.6.0 also when a batch below it never stored its entry rows, because that write failed or because the silo stopped. Later releases [commit it across the gap](#two-writers-on-one-wal-partition-issue-7017).

Any record can be lost this way: a single write, one key of an atomic batch, a range delete, or a saga's commit record. A leaf still serves the write from memory, so the loss shows only after the leaf opens again without a snapshot that holds it.

#### Releases affected

The option exists since 6.0.0 and was on by default from 6.0.1 up to and including 10.6.0. The loss is reproduced on 10.6.0; earlier releases confirm an append at the same point and have not been tested one by one. The in-memory and file WAL providers confirm an append only after it is written and are not affected.

#### What to do

Set `PipelinePhaseTwoCommits = false`. The stored format is the same in both modes and silos in different modes can share the storage, so a rolling restart is enough, on 10.6.0 too. A silo keeps the risk until it runs with `false`. A host that sets the option to `true` itself keeps it after an upgrade; the provider then logs a warning at start. Writes already lost are not in the log and cannot be recovered from it.

### Read visibility lag under pipelining

The read path is derived from the commit metadata written in stage 3, so a batch becomes readable when its completion lands rather than when its append returns. Under `PipelinePhaseTwoCommits = true` the trailing batch on a shard is therefore durable but not yet readable for a short interval, and a read can omit it.

The reported highest offset does **not** share that lag. `GetHighestOffsetAsync` folds the contiguous run of already-durable batches the shard's live completion worker has accepted over the stored tail, so an offset returned by a completed append is never reported back as though it did not exist. The fold walks upward from the stored tail and stops at the first gap, so it can never claim a batch whose lower neighbour is still in flight. It degrades to the stored tail alone when this provider instance has no live worker for the shard - a fresh activation or another silo. With `PipelinePhaseTwoCommits = false` the worker is still live, but every append waits for its own completion, so the fold can add only batches whose appends have not yet returned. The stored tail keeps its former meaning everywhere else, including on the reconciliation path.

WAL consumers poll, and the core WAL grain tracks its next offset in memory rather than re-reading the tail, so the read lag is invisible on the canonical replication path.

A caller that genuinely needs read-after-write - a controlled hand-off, an operator consistency probe, or a test - awaits the provider's phase-two flush barrier, which drains the completions outstanding at the moment of the call and then rethrows any that failed. Prefer that barrier over sleeping or polling for an expected count.

`PhaseTwoCoalescingWindow` controls how long completion waits at most for appends that are still writing their entry rows, before it sends the coalesced transaction. An append that is alone does not wait. `PhaseTwoCommitTimeout` bounds a wedged completion transaction so later work is not blocked indefinitely. The deadline abandons only the worker's wait, not the transaction: an abandoned submit stays fenced on its partition until it actually completes - or until the provider cancels it, 60 seconds after abandoning it, so the fence cannot be held forever - and the post-failure reconcile and tail read wait for that fence, so a late-landing transaction can never be overwritten by a resync that read the partition before it landed.

A completion transaction can also land and still fail: the Azure SDK resends a transaction whose response was lost, and the resend collides with the metadata the first attempt wrote (`409 EntityAlreadyExists` on the metadata row, `404` on a deleted recovery marker, or `412 PreconditionFailed` on the fenced tail write). The worker then reads the transaction's effects back. When every one is in storage (each metadata row with the same end offset and byte count, each recovery marker deleted, and the tail at least as high), the completion is treated as committed and counted on `orleans.lattice.provider.idempotent_replays` with `phase=phase2` (issue #5520). The same read-back runs when a completion transaction fails with an outcome the worker cannot know: a `500 OperationTimedOut` or another transient status, a timeout, or a transport fault, any of which the service may have applied anyway (issue #6118). A transient fault on the read-back itself is retried up to three times. Otherwise, for example when a metadata row records a different batch or the transaction never landed, the original fault surfaces, and nothing is overwritten. A completion that could not be proven and lands later cannot commit past the shard's resync: its tail write is conditional on an ETag the resync's reconcile replaces.

### Overlap rejection

Every batch is stored in its own partition, keyed by its first offset, so storage on its own would accept a batch that starts inside one already written, and a read would then return the shared offsets twice. The provider rejects an overlap with a written batch with `InvalidOperationException` before writing anything, as the `IWalStorageProvider` contract requires, with two exceptions. A batch still in motion on this instance - an append the shard abandoned on its deadline or after an unknown outcome, whose call has not unwound yet, or a packed batch whose completion is still under way - is waited out, bounded only by the caller's own cancellation, and the check then runs again. A written batch without a manifest row is not committed: the append writes nothing and fails with a retryable `TimeoutException`, and the shard's resync settles the batch it ran into. An overlap with a committed batch throws `InvalidOperationException`.

The check costs nothing on the steady-state path. The provider keeps, per WAL partition, an upper bound on the offsets that may be written, and an append starting above it is admitted with no storage call; the core WAL grain always appends above it. Any other append, such as an out-of-order arrival or a retry, is checked against the batches in motion on this instance and then with one query over the few storage partitions that could hold an overlapping entry. The first append on a WAL partition reads the bound from the stored tail and any uncommitted batches above it. Reconciliation re-establishes it.

A re-append that starts at the same offset as a written batch is not rejected here: it collides on the batch's own rows (`409 EntityAlreadyExists`) and is resolved by the idempotent-replay check, which accepts an identical retry. Any other collision writes and deletes nothing, even when the rows belong to this instance's own failed batch, and surfaces as a retryable `TimeoutException` whose inner exception is the `409`; the shard's resync from storage decides the occupant's fate. The bound covers only what this instance has written or read, so it cannot see a batch another writer adds afterwards; the [commit fence](#commit-fence) is what stops such a batch from ever becoming visible over this instance's committed offsets, or this instance's over another's. The storage check looks for stored entry rows, so an offset whose rows a trim has already deleted is not detected either: an append that reuses only trimmed offsets is accepted, unless it starts at or below the tail this instance last took from storage.

The last rule holds for every free offset, trimmed or never written. An append that starts at or below the tail the instance has read, where no batch is committed, writes nothing and fails with a retryable `TimeoutException`: another writer has moved the tail past that offset, and readers with it, so the write would be acknowledged and never seen by them (issue #7107). The tail the instance's own completions have written since does not count, so its own appends may finish out of order.

### Commit fence

Overlap rejection sees one provider instance only, and two instances can write the same WAL partition at once: a predecessor activation on a silo the cluster has declared dead but which keeps running, or one still writing after its WAL partition moved. Each admits its own appends against its own bound, and the entry rows of two batches that start at different offsets never collide. Without a further check a stale writer's batch could commit over offsets another writer had already acknowledged, so a read would return those offsets twice, and its completion could lower the stored tail, after which a recovering writer would resume inside committed offsets and store them twice as well (issue #5810).

The completion transaction is therefore the shard's commit fence. Each provider instance holds the tail row's ETag as it last observed or wrote it, and every completion transaction writes the tail conditionally on that ETag and never below the value it was observed with. Completions on a shard are thereby totally ordered: one lands only if no other writer has moved the tail since this instance last saw it. A stale writer's completion fails with `412 PreconditionFailed` (`409` when it last saw no tail row), writes nothing, and fails its append as a retryable `TimeoutException`; the core WAL grain then resyncs from storage, which decides whether the batch is rolled forward or back. Any failed or abandoned completion also discards the held ETag and refuses, without sending them, the completions of every batch admitted before the failure, so nothing admitted against a bound the failure may have made stale can commit. Every fenced completion also writes a fresh commit nonce on the tail row (`CommitNonce`). A completion resolved as a replay of an attempt that had already landed has lost the response that carried the ETag of that landing, so the replay proof reads the tail back: when the row still carries this completion's value and its nonce, nothing has written it since, and its ETag holds the fence exactly as the lost response would have. Any other tail, a same-value rewrite by a successor's recovery included (that rewrite drops the nonce), discards the ETag instead, refusing the batches admitted behind it until the next resync (#5605 W7). A refused completion is never sent and fails as a retryable `TimeoutException`: its batch's entry rows are durable, and the resync rolls it forward or back. The next read of the tail fills the fence again, and raises the overlap bound to cover what it read.

A refused or failed completion leaves its batch's entry rows behind with no metadata row. They are never read, since reads follow the metadata rows, but they still occupy storage, and when another writer has committed past them they sit below the tail, where reconciliation's scan for interrupted batches does not look. The provider therefore records each batch whose completion failed, and the reconciliation that the failure triggers deletes the entry rows of every recorded batch that starts at or below the resulting tail and has no metadata row. Reconciliation never rolls such a batch forward, so it can never become visible; a recorded batch that reconciliation rolled forward has a metadata row and is kept. The record exists only after a failure, so the steady path pays nothing for it. It is held in memory, so a process that stops before its next reconciliation takes it with it; those rows are reclaimed instead by the next trim that covers them, whose sweep reaches every batch partition at or below the tail (see [Trim and the sweep](#trim-and-the-sweep)).

The fence adds no round trip to the steady path. The tail write rides in the completion transaction that already exists, whose 100-action budget always reserved an action for it, and the ETag is refreshed from that transaction's own response and from reads the provider already makes: the overlap bound read and `GetHighestOffsetAsync`. An append in allocation order still makes one entry transaction and one completion transaction, and reads nothing. Reconciliation writes the tail with its own conditional write and resets the fence afterwards.

#### Releases affected

Every released `Orleans.Lattice.Storage.AzureTable` up to and including 10.2.0 is exposed: releases with the overlap rejection above check within one provider instance only, and earlier releases do not check at all. Exposure needs two writers on one WAL partition at the same time, which the WAL grain's single activation normally prevents, so it arises only around a silo failure or a WAL placement move. Its effects are an offset read back twice with two different records, so replicas that apply different ones can diverge, and, after a lowered tail, a recovering writer storing committed offsets a second time. No configuration avoids it; upgrade to 10.3.0 or later, the first release that carries the fence.

#### Rolling upgrade

The fence adds one column to the tail row, the commit nonce, and changes no other stored shape. A 10.2.0 reader ignores the column and a 10.2.0 writer drops it, which a replay proof treats as a write it did not make, so 10.2.0 silos and newer ones read and write the same table in both directions during a rolling upgrade. A 10.2.0 silo still writes the tail unconditionally, however, so it is not fenced: a newer silo's completion is refused once a 10.2.0 silo has moved the tail, but nothing refuses a stale 10.2.0 writer's completion. The same holds for the recovery rewrite of the tail: a 10.2.0 writer writes the tail only when it advances, so its late lower completion is not refused. Finish the roll before relying on the fence.

## Recovery

On activation, and again after a failed flush, the core WAL grain calls the provider reconciliation hook. The provider compares the committed tail with interrupted append evidence and applies these rules:

- Reconciliation completes every interrupted batch above the committed tail whose entry rows are stored, lowest first, and advances the tail past them. It does so across a gap too: the missing offsets stay a hole that readers skip and no writer fills.
- An interrupted batch that starts at or below the tail, or overlaps a committed batch or one already completed, is removed, and only after the tail has moved past its start. A recovery marker whose entry rows are not stored is removed alone.
- A batch whose manifest row already exists is committed, even when the stored tail has not caught up with it. Reconciliation keeps it and re-anchors the tail on it; it never rolls a committed batch back.
- Reconciliation never lowers the stored tail. The tail write is conditional on the tail it read, so a concurrent commit makes the pass retry rather than overwrite. A rollforward larger than one transaction (more than 49 batches) writes the tail in every transaction, each conditional on the ETag the previous one left, so once another writer moves the tail no further transaction of the pass adds a metadata row.
- A pass that rolls nothing forward still rewrites the stored tail at the value it read, conditionally on the ETag it read it with (issue #5825). Completions are committed as they arrive, so a writer can commit a batch while a lower one is still being written and commit the lower one later. A predecessor activation still running after a silo failure or a WAL placement move could otherwise do that after this instance had recovered and its readers had passed the lower offset as a gap, leaving a record below their positions that a replay from the start would apply and they never will. Rewriting the tail moves its ETag, so the [commit fence](#commit-fence) refuses every completion the predecessor makes afterwards. It costs one write per recovery, and none when the tail row does not exist yet.
- Reconciliation is otherwise idempotent: a clean shard has no other work to do.

Recovery completes before any read is served. On activation the grain reconciles and reads the tail inside its activation, before it accepts any call. Reads can interleave with the post-failure resync, but they are bounded by the head the grain established before the failure, which it raises only after reconciliation and the tail read have completed.

The post-failure call is not quiescent: pipelined completions accepted before the failure may still be committing. Reconciliation is serialised per WAL partition and first waits, on this provider instance, for that partition's in-motion appends, its queued completions, and any completion transaction abandoned on its commit deadline to settle, so it never mistakes a live batch for an orphan. A writer on another process is covered only by the conditional writes above.

Reconciliation finds interrupted batches by their entry rows and by their recovery markers, whatever `EliminateCandidateRowOnHotPath` says, so that option can be changed in both directions. Releases up to 10.6.0 with the option off look for the marker only: in a rolling upgrade from such a deployment, keep the option off until the last of its silos is gone.

A failed append can therefore still be in the log after the recovery that follows it, as its error says: the outcome is unknown, and the caller retries.

### Two writers on one WAL partition (issue #7017)

The [commit fence](#commit-fence) keeps a writer that has lost its WAL partition from committing over its successor. Up to and including 10.6.0 it did not keep it from deleting: an instance that collided with entry rows at the offsets of its own failed batch took them for its leftovers and deleted them, although the successor may have stored them and be about to commit. The successor's append was then confirmed without its rows. Two more windows had the same effect: on a WAL partition with no tail row yet, a recovery deleted a batch above a gap that the predecessor could still commit; and a recovery deleted rows at offsets it left free for a later append, so a slow delete could take that append's rows.

A collision now deletes nothing, and a recovery deletes only rows whose start the stored tail has already passed. A writer that commits at such a start after that is refused by the fence, or its rows are at an offset nobody is given again.

This needs two provider instances writing one WAL partition at the same time, which arises only around a silo failure or a WAL placement move, so it is unlikely. No configuration avoids it. During a rolling upgrade a silo on an older release still deletes as before; finish the roll before relying on this.

## Read, trim, and capacity behaviour

Reads enumerate committed batch metadata in offset order, then stream entry rows lazily from each overlapping batch. `GetHighestOffsetAsync` reads the stored tail and folds over it the contiguous run of already-durable batches the shard's live completion worker has accepted, so it never lags behind a completed append. `GetLowestOffsetAsync` finds the first retained batch after trim.

The filtered replay read (`ReadFilteredAsync`, issue #3565) walks the same metadata, and bounds each batch query above by the window's last row key as well. It classifies each row from the routing prefix of its payload before decoding it: a compressed row is inflated into a pooled buffer rather than a new array, and a row the reader's filter excludes is neither decoded nor retained - except the window's last examined row, which, when excluded, is projected routing-only at the end of the scan so a resuming reader moves past it. The table service still returns every row in the window - the key lives inside the payload, so the service cannot select on it - which makes the saving the per-row decode and its allocations, not the transfer. The classification needs the routing reader `AddAzureTableWalStorage` supplies; a provider built through a public constructor decodes every row it examines, and returns the same rows.

Trim first raises the shard's durable trim watermark to the trimmed offset (capped at the highest offset the provider reports for the shard), then deletes old retained entry rows in bounded Azure Table transactions and removes matching commit metadata in order; see [Trim and the sweep](#trim-and-the-sweep). A crash during trim can leave a stale retained prefix below the watermark, but not a gap in the live tail; reads on an instance that knows the watermark never return an entry at or below it, and a later trim can resume cleanup. `GetTrimWatermarkAsync` reports the larger of the recorded watermark and the offset just below the lowest stored entry, so a shard trimmed before the watermark row existed still answers exactly. A shard with no stored entry was trimmed through its committed `TAIL`, never through the highest offset, which also counts accepted batches whose phase 2 has not landed; inferring from that cached those batches as trimmed and hid them from every later read on the instance (issue #6036). `RefreshTrimWatermarkAsync` replaces the cached value with the stored one.

### Hidden committed entries (issue #6036)

Every read clamps to the trim watermark the provider instance has cached, so a cached value above the stored trim point hides committed entries from that instance. Up to 10.2.0 the provider could cache one: it inferred the watermark of a shard with no stored entry from the highest offset, which counts batches accepted but not yet committed, so a probe while a shard's first batch - or its first after a full trim - was still committing cached that batch as trimmed. The provider now infers from the committed `TAIL`; the WAL subscriber and the replication shipper refresh the watermark and re-read once whenever a read jumps a range that was not trimmed, and meter what they recover or skip (`orleans.lattice.wal.subscriber.holes_skipped`, `orleans.lattice.replication.ship.holes_skipped`).

#### Releases affected

Every `Orleans.Lattice.Storage.AzureTable` release from 10.0.0 to 10.2.0 with pipelined phase-2 commits, the default at the time. On a silo that cached such a watermark, reads skipped the batch until the silo restarted or the WAL partition moved: a view stalled on the partition, and once a later entry landed, view subscribers and the replication shipper read past the range, so views missed those writes and peers never received them. A leaf that replayed the range on reactivation could lose acknowledged writes its snapshot did not hold. 10.3.0 is the first release with the fix, and the upgrade's restart clears any cached value.

#### Remediation after upgrading

For every tree whose WAL is on Azure Table:

- **Views.** Reconcile each view (`ILatticeView.ReconcileAsync`, or `lattice_treeadmin_view_reconcile_start`), and rebuild (`ILatticeView.RebuildAsync`, or `lattice_treeadmin_view_rebuild_start`) any that still lags or differs from its source.
- **Replication.** Re-seed every peer the tree replicates to - see the [replication re-seed procedure](../agents/procedures/replication-reseed.yaml) - or, where anti-entropy is enabled, let its [digest probe](../lattice.replication/anti-entropy-digest-probe.md) localise and repair divergence.
- **Leaves.** Compare each shard's projection digest (`ILatticeTreeAdmin.GetProjectionDigestAsync`, or `lattice_treeadmin_projection_digest`) with a replica's, or with a copy restored from a backup taken before the upgrade, and repair a shard that differs: restore it from the backup, or, in an active-active topology, let anti-entropy on a peer that holds the writes repair it. Skipped entries stay in the WAL until garbage collection trims them, but no public operation re-replays them into a leaf yet ([#6040](https://github.com/NSTA1/Orleans.Lattice/issues/6040) tracks a bounded repair), so do not plan on recovering them from the log.

### Trim and the sweep

Trim deletes entry rows with one key-range query over the WAL partition's batch partitions, streamed page by page, rather than one query per metadata row. The sweep therefore also reaches a batch partition that no metadata row names: the rows a refused or failed completion leaves when its writer stops before reconciling, which nothing else reaches below the tail. Each row's keys are checked against the WAL partition and the bounds before it is deleted; a row that fails the check is left in place and the trim reports it as a failure once it has finished everything else.

- **Bound.** The sweep covers rows at or below the trimmed offset, capped at the **stored** tail, in batch partitions starting at or below that cap. Two things keep a batch that is still being written out of reach. The cap protects everything above the stored tail: the batches this instance has accepted but not committed, which the reported highest offset counts and which is therefore not used as the cap, and an interrupted batch that reconciliation may still roll forward. Below the stored tail a batch can also still be live, because a completion is committed as soon as it arrives, so a batch whose entry write is slow can commit after a later batch has moved the tail past it; such a batch is protected by the trim contract itself, which trims only through an offset every consumer has acknowledged, below every append still in flight. A tree discard and a WAL-move trim run only once the WAL partition takes no more writes.
- **Range.** A steady trim sweeps from the batch that can hold the offset just above the previous watermark, which covers everything new since the previous trim. About once per `TrimFullSweepInterval` (default 6 hours) a trim sweeps from the first batch partition instead, which reaches anything left below an earlier watermark; a provider instance schedules the first such sweep of each WAL partition at a random point within one interval, so a restart does not line every partition's full sweep up behind it. A tree discard is not singled out: it trims through the highest offset, which a trim also does whenever every consumer has caught up, so it cannot be told apart, and it sweeps from the first partition only on those triggers.
- **Cost.** The deletes are those trim always made: one transaction per 100 rows of one partition. The sweep replaces a query per trimmed batch with one paged query. Azure Table Storage may end a page at a partition boundary, even an empty one, so in the worst case the sweep makes one page request per extant batch partition in its range, about what the per-batch queries cost; a sweep from the first partition can add pages over the range earlier trims emptied. That is why it runs only on the triggers above.

The WAL garbage collector trims in steps of about a second, 100 to 1000 entries when appends are batched and fewer when each entry is its own batch, and asks before each step whether a leaf created meanwhile needs the log. Each further step costs one more read of the stored tail, of the watermark and of the metadata rows, and one more watermark write. A trim of up to 100 entries is one step.

A leak that landed below the watermark is therefore reclaimed within about one full-sweep interval of the WAL partition being trimmed. Whether a full sweep adds pages over long-emptied ranges on real Azure Table Storage is to be measured (issue #5826). A tree discarded sooner than that keeps it, bounded and unread, along with the residual below.
- **Everything else is unchanged.** The watermark is durable before any delete; a batch straddling the trimmed offset loses only its rows at or below it and keeps its metadata row; a metadata row is deleted only after its batch's entries; a batch committed above a lowered tail (#3348) is deleted, as before, only once the trimmed offset covers it; and trim never moves the tail.

A batch partition with no metadata row **above** the stored tail - an interrupted batch, or a stale writer's batch that landed after the trim - is not swept, and survives a discard of the tree. Reconciliation removes it while the tree lives; after a discard nothing reads it. It is left because the tree's id can be reused, and the new tree's batches in flight would then sit in the same key range.

Capacity planning is shared with core WAL tuning:

- Increase the WAL partition count to spread work across storage partitions.
- Keep `WalMaxBatchEntries` at or below the provider batch limit.
- Keep each entry's encoded record under 64 KiB after compression; an entry is never split across properties or rows.
- Use `WalMaxPendingBatches` carefully; more pending batches increase pipeline depth and storage pressure.
- Watch retry-attempt and retry-exhausted telemetry to distinguish transient retry storms from saturated storage.
- Use the core [WAL saturation signal](../lattice/wal-saturation-signal.md) to coordinate admission and retry behaviour.

## Compression and retry policies

Stored payload compression is per row. A row records enough metadata to decode itself, so changing `Compression`, `CompressionMinPayloadBytes`, or the registered compressor affects new rows only. Older rows remain readable as long as a compressor for their recorded algorithm is still registered; a row whose algorithm has none fails its read with `NotSupportedException`. The Zstandard fallback that `AddAzureTableWalStorage` registers keeps Zstd rows readable.

When the provider constructs its own Azure SDK client, it attaches `RetryAttemptTrackingPolicy` for retry telemetry. The instance it attaches is bound to the provider's storage account, so every attempt that reaches storage, with its latency, and every retry is also recorded against that account for estate load shedding (epic #6907); the shared `RetryAttemptTrackingPolicy.Instance` records retries only. When `HonorSaturationSignal` is enabled and `IWalSaturationSignal` is available, it also attaches `SaturationAwareRetryPolicy` so retry attempts can short-circuit during saturated WAL pressure. A WAL read (an entry read, an offset or retained-size query, or the trim-watermark read) whose retry is short-circuited this way surfaces as a `LatticeSaturatedException`, so callers can back off and retry, rather than as the policy's synthetic `503`; a real `503` from the service is not translated. A pre-built `TableServiceClient` bypasses provider-owned pipeline construction; the host owns any equivalent policies in that mode.

## Telemetry

The provider declares no meter of its own: it publishes onto the core `orleans.lattice` meter (`LatticeMetrics`), so the instruments below are documented with the rest of that meter in [Metrics](../lattice/metrics.md).

| Instrument | Kind | Unit | Emitted when |
|---|---|---|---|
| `orleans.lattice.provider.commit.duration` | Histogram | `ms` | A phase-1 entry transaction or a phase-2 commit transaction finishes, tagged by phase and by `PipelinePhaseTwoCommits`. A [packed batch](#packed-batches) has no phase 1. |
| `orleans.lattice.provider.phase2.batch_size` | Histogram | `{commit}` | A phase-2 transaction is submitted, recording how many batches it coalesced. |
| `orleans.lattice.provider.phase2.commit.timeouts` | Counter | `{commit}` | A phase-2 transaction is abandoned on `PhaseTwoCommitTimeout`. |
| `orleans.lattice.provider.retry.attempts` | Counter | `{attempt}` | `RetryAttemptTrackingPolicy` observes an Azure SDK retry attempt. |
| `orleans.lattice.provider.retry.exhausted` | Counter | `{call}` | A commit call surfaces a fault after the Azure SDK retry budget is spent. Also emitted with `phase=phase1` when a phase-1 collision is refused as a retryable `TimeoutException`, and with `phase=phase2` when the commit fence refuses a commit claimed under a superseded generation; that refusal is also a retryable `TimeoutException`, and the commit is never submitted. |
| `orleans.lattice.provider.retry.short_circuited` | Counter | `{attempt}` | `SaturationAwareRetryPolicy` abandons a retry attempt. |
| `orleans.lattice.provider.idempotent_replays` | Counter | `{call}` | A conflict on a phase-1 or phase-2 transaction, or a phase-2 fault whose outcome is unknown, is proven to be a write that had already landed, and is resolved as a success. |
| `orleans.lattice.provider.phase1.transient_retries` | Counter | `{attempt}` | A phase-1 transaction is resubmitted in place after a transient fault (`PhaseOneTransientRetryMaxAttempts`). |
| `orleans.lattice.storage.wal.uncompressed_bytes` | Counter | `By` | A batch's entries land; adds the batch's encoded payload bytes before compression. |
| `orleans.lattice.storage.wal.stored_bytes` | Counter | `By` | A batch's entries land; adds the payload bytes actually stored, after compression. |
| `orleans.lattice.storage.wal.compression_skipped` | Counter | `{row}` | A row is stored verbatim, tagged by reason: compression disabled, payload below `CompressionMinPayloadBytes`, or compression would not shrink it. |

## Relationship to replication

Replication writes and reads the WAL through the same core provider seam as single-cluster WAL users. This package does not define replication semantics; it supplies durable storage for the retained log that replication shippers, bootstrap, and fall-off-log handling depend on. See [Replication package](../lattice.replication/README.md) and [Replication WAL](../lattice.replication/wal.md).
