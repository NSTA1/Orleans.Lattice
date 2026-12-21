---
agent_spec: "docs/agents/deployment.yaml"
---

# Architecture

How `FileWalStorageProvider` lays out, commits, recovers, and compacts the write-ahead log on disk. The provider implements the core `IWalStorageProvider` contract; see [WAL Storage Providers](../lattice/wal-storage-providers.md) for the seam and its invariants.

## On-disk layout

Every tree/WAL-partition stream is an independent segmented, append-only log under the configured root:

```text
{RootDirectory}/
  {encodedTreeId}/
    shard-0/
      wal.log
    shard-1/
      wal.log
```

A tree id is percent-encoded into a filesystem-safe path segment: every byte outside the unreserved set `[A-Za-z0-9-._]` is written as `%XX` (uppercase hex of its UTF-8 byte), and a trailing run of dots is escaped as well (each as `%2E`), so a segment can never be a relative-path token such as `..` or end in a dot that Windows would strip; distinct tree ids therefore always map to distinct directories. The shard directory is `shard-{index}`, and each shard's log lives in a single `wal.log` segment file.

## Append and commit framing

Each append batch is framed as a run of length-prefixed data records sealed by a single commit trailer, and made durable with one write plus - when `FlushToDisk` is enabled - an fsync before the returned task completes. This gives the all-or-nothing batch contract: the trailer is the commit point, so a crash that lands after the data records but before the trailer is durable leaves an uncommitted, torn tail that recovery discards. A batch is only ever visible once its trailer is durable.

A failed flush is never acknowledged, and recovery never resurrects it. Because a batch is written whole, trailer included, before it is flushed, the bytes can already be in the operating system's cache when the flush throws. If they later reached disk, recovery would roll the batch forward, even though its caller was told it failed. So on a failed write or flush the shard truncates the file back to the last acknowledged end, flushes that truncation, and only then rethrows. A trim marker gets the same treatment. If the truncation also fails, the tail's fate is unknown, and the shard fail-stops: every later operation throws an `IOException` naming the rollback failure, until the shard is reopened. The provider keeps each shard open for its own lifetime, so in practice that means a silo restart: until then the WAL grain's resync after the failed flush fails too, and so does each later activation's reconciliation. It never acknowledges new records on top of a tail it could not reconcile. Compaction flushes its temporary file before it replaces `wal.log`, so a replaced log is never less durable than the one it superseded.

The stored payload for each entry is the `WalRecord`-shaped Orleans-serialised bytes - the same encoding the Azure Table provider produces, but only *before* that provider applies its per-row payload compression. The Azure Table provider Zstd-compresses each row payload by default, so the file provider's on-disk bytes match that provider's pre-compression encoding, not the compressed bytes it ultimately stores; the file provider applies no compression of its own and keeps the encoded segments verbatim. The hot commit path uses the zero-copy `AppendEncodedBatchAsync` overload: the producer has already encoded each record once via the configured `IWalRecordEncoder`, so the provider stores those segments verbatim with no re-encode, and `ReadEncodedAsync` returns them verbatim with no re-materialisation. The legacy `AppendBatchAsync` seam serialises each mutation to the same on-disk shape as a fallback.

## Offsets

Caller-assigned offsets are stored verbatim. Within one append they must be dense - strictly ascending and gap-free - and a batch whose offsets would run past `long.MaxValue` is rejected rather than wrapping (issue #4221); either violation throws `InvalidOperationException` before the batch is written. The provider never assumes contiguity with the current tail: it rejects an append that overlaps any persisted offset - including a trimmed one at or below the durable trim watermark, which recovery would otherwise discard after the append was acknowledged (issue #4073) - and it accepts a gap, so out-of-order concurrent appends (`LatticeOptions.WalMaxPendingBatches` greater than 1) are supported and a failed flush surfaces as an honest gap rather than a silently renumbered tail. `GetHighestOffsetAsync` returns the shard's high-water mark: the highest committed offset, or the durable trim watermark when that is higher (issue #3366). It therefore never regresses when a trim empties the shard - otherwise the WAL grain would restart offset allocation beneath a watermark that the next recovery honours, and that recovery would discard acknowledged writes as already trimmed. `GetLowestOffsetAsync` returns the lowest still-retained offset, or `-1` when no entry is retained, so a caller can bound the live range without scanning the log.

## One silo per data root

A data root belongs to one silo process. The provider holds each shard's log open exclusively for its own lifetime and enforces the offset rules above against the copy of the log it holds in memory, so they hold only while it is that log's single writer. Within one silo they do: the WAL grain's single activation writes each shard, and the exclusive open refuses a second handle on the same log. Across silos nothing provides it. Do not point two silos at the same `RootDirectory`, and do not place it on a shared network volume (NFS, SMB, Azure Files) that another host can mount: an exclusive open is not dependably enforced across hosts on a network filesystem, and two writers on one log can store an offset twice. Use local disk, or a volume attached to one host at a time. A deployment whose silos must share WAL storage should use the Azure Table provider, whose commit fence orders writers across processes.

## Filtered replay reads

A leaf replaying a WAL partition owns only some of its records, and passes that ownership down to the provider as a `WalKeyFilter` (issue #3565). `ReadFilteredAsync` reads the first kilobyte of each record in the window into a stack buffer and classifies the record from it. The routing fields - the tree id, the mutation kind, and the key - are the first fields of an encoded record, so the prefix holds them unless the tree id and key are unusually long. A record the filter excludes is then skipped without its payload being read in full or decoded, so it costs one short read from the page cache and no allocation. The one exception is the last record of the page, as the core contract requires: when it is excluded it is still returned routing-only (its offset, mutation kind, and key), so a reader that resumes from the last offset it received moves past everything that was dropped. An owned record is read and decoded as `ReadAsync` would read it. A record the prefix cannot classify - a key that runs past it, say - is decoded in full and judged from the result, which gives the same answer. The page is bounded exactly as an unfiltered one is: by entry count, by examined payload bytes narrowed under memory pressure, and by the quarter-and-retry on an allocation failure.

The classification needs the routing reader that `AddFileWalStorage` builds from the silo's serializer session pool. A provider constructed through its public constructor has none, and decodes every record it examines: it returns the same records, at the cost the filtered read exists to avoid.

## Trimming and compaction

`TrimAsync` marks every entry at or below the supplied offset as dead and advances the retained head; it is idempotent, and trimming through an offset that does not yet exist still advances the durable trim watermark to it, so the reported highest offset rises to that point and a later append at or below it is rejected (see [Offsets](#offsets)). Dead payload bytes are not reclaimed in place. Instead, once a shard's dead bytes cross both `CompactionThreshold` (a fraction of the on-disk payload) and `CompactionMinimumDeadBytes` (an absolute floor that prevents churn on small trims), the segment file is rewritten to a fresh copy holding only the live entries, and the old file is replaced atomically. Setting `CompactionThreshold` above `1.0` disables threshold-triggered compaction (at exactly `1.0` the ratio still fires, but only on a shard whose payload is entirely dead); space is then reclaimed only by the absolute ceiling below, when `CompactionMaximumDeadBytes` is enabled, or by the next reconciliation (at activation, or in the WAL grain's resync after a failed flush).

That evaluation is reached from two places, and the distinction matters. `TrimAsync` through any non-negative offset ends in it unconditionally - a trim that removes no entry still evaluates - and `EvaluateCompactionAsync` performs the same evaluation without trimming, moving no watermark and changing no offset the shard reports. The WAL GC calls the second on a shard whose scan released nothing, because otherwise the gate on every compaction threshold is not "did we trim" but "was `TrimAsync` called at all", and a shard the GC stops scanning is a shard for which it is not. Issue #3207 measured that: a shard stopping on the tree-wide offset floor at its **first** entry reached no threshold comparison of any kind, so its dead bytes were stranded *above* the ratio rather than accumulating below it, and no compaction setting could have reached them.

A ratio is not on its own a bound. It constrains dead bytes only *relative* to live data, so a shard that grows while trimming proportionally can hold an ever-larger absolute quantity of dead space without ever crossing the threshold - and because reconciliation - at activation, or after a failed flush - is the only other trigger, a grain for an actively written tree whose flushes succeed never deactivates and so never reaches it. Issue #3107 measured exactly that shape in production: a WAL trimming roughly a thousand entries a minute grew over the same window, holding 949 MB of dead bytes at a dead fraction of 0.08. `CompactionMaximumDeadBytes` closes it with an absolute ceiling, checked before the ratio and reported through `orleans.lattice.wal.compactions` with a `trigger` of `ceiling`. It is disabled by default because compaction rewrites every live byte to reclaim the dead ones, so a ceiling well below a shard's live size buys space back at a standing cost in write amplification.

A compaction does not stop its shard. Its cost is the live bytes it copies, so it holds the shard's lock only to snapshot the index and, at the end, to swap the rewritten file in; the copy and its flush run outside the lock and off the calling thread, and the shard serves appends and reads throughout (issue #6905). Entries appended during the copy are copied by up to four catch-up rounds outside the lock, until less than 256 KiB remains for the swap itself, and a trim made during the copy is carried into the rewritten file. On Windows the replaced log is first given a second name, `wal.log.retired` (a hard link), and deleted once the lock is released, because freeing a large file inside the swap takes time in proportion to its size. `TrimAsync`, `EvaluateCompactionAsync` and `ReconcileAsync` still complete only once the rewritten log is in place and the old one's space is freed, so the physical size and the compaction counters read exactly as before when they return. One compaction runs per shard at a time: a second trigger waits for it, then evaluates again against what it left.

The two byte figures a shard reports are therefore not interchangeable. `GetRetainedByteSizeAsync` returns the live payload only - it excludes framing and, decisively, excludes dead bytes - while `GetPhysicalByteSizeAsync` returns the file's actual footprint. Disk is bounded by the second; a policy reading the first can be satisfied while the file is up to twice the size it believes.

## Crash recovery

`ReconcileAsync` runs at grain activation, before the WAL grain reads the highest offset, and again when the WAL grain resyncs after a failed flush - by then the log is already loaded, so that second call only reclaims trimmed space. On first load it scans the segment file, rolls every committed batch forward, discards any torn or uncommitted trailing batch, and reclaims previously-trimmed space. After reconciliation the retained shard entries are sorted by offset and durable, preserving any honest gaps from failed or out-of-order appends, so normal reads and writes rely on a consistent view. This is the local-disk analogue of the Azure Table provider's phase-1/phase-2 orphan repair.

A crash during a compaction leaves a complete `wal.log`: the rewritten file replaces it with one atomic move, so recovery reads either the old log or the new one. A leftover `wal.log.compacting` or `wal.log.retired` is never read, and the shard's next compaction removes it.

## Durable WAL garbage collection

`AddFileWalStorage` also registers the same durable-WAL GC wiring the Azure Table provider installs - the WAL cursor registry, the leaf reporter, and the WAL GC. The cursor registry itself stays the process-local `InMemoryWalCursorRegistry` that `AddLattice` installs unless the host registers its own; what the wiring adds is a leaf reporter that also mirrors each leaf's applied frontier into cluster-wide pins persisted through the configured grain storage, which the GC consults, so a restart that wipes the registry cannot let it trim entries a not-yet-reactivated leaf still needs. All three are registered idempotently, so a host that already supplied its own keeps it.

## Telemetry

The provider declares no meter of its own: it publishes onto the core `orleans.lattice` meter (`LatticeMetrics`), so the instruments below are documented with the rest of that meter in [Metrics](../lattice/metrics.md). Each is tagged by tree and by WAL partition, and the counters are zero-primed per partition when its log is first loaded.

| Instrument | Kind | Unit | Emitted when |
|---|---|---|---|
| `orleans.lattice.wal.compactions` | Counter | `{compaction}` | A partition's segment file is rewritten, tagged by `trigger`: `ratio` (`CompactionThreshold`), `ceiling` (`CompactionMaximumDeadBytes`), or `reconcile`. |
| `orleans.lattice.wal.compaction.reclaimed_bytes` | Counter | `By` | A compaction returns dead bytes to the filesystem, tagged by the same `trigger`. |
| `orleans.lattice.wal.compaction.eval.retained_bytes` | Histogram | `By` | A compaction evaluation samples the partition's live payload bytes, before any trigger is tested. |
| `orleans.lattice.wal.compaction.eval.dead_bytes` | Histogram | `By` | The same evaluation samples the partition's dead payload bytes. |
| `orleans.lattice.wal.compaction.eval.retained_entries` | Histogram | `{entry}` | The same evaluation samples the partition's live entry count. |
| `orleans.lattice.wal.compaction.eval.dead_entries` | Histogram | `{entry}` | The same evaluation samples the partition's dead entry count. |
| `orleans.lattice.wal.recovery.torn_tail_bytes` | Counter | `By` | Recovery truncates bytes that no commit trailer sealed. |
| `orleans.lattice.wal.recovery.torn_tail_records` | Counter | `{record}` | Recovery discards complete data records that no commit trailer sealed. |

## Related

- [Public API](api.md) - the public types and what `AddFileWalStorage` registers.
- [Configuration](configuration.md) - every `FileWalStorageOptions` knob, default, and validation rule.
