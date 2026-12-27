---
agent_spec: "docs/agents/api/lattice.json"
---

# Bulk Loading

Orleans.Lattice offers a dedicated bulk-load path for populating a tree from a
large dataset without paying the per-key cost of individual `SetAsync` calls.
This page explains when to reach for `ILattice.BulkLoadAsync` instead of the
general batched-write API `ILattice.SetManyAsync`, and quantifies the
efficiency difference in terms of the number of grain calls and write
round-trips each one performs.

## Two ways to write many entries at once

| API | Works against | Atomic | Best for |
|---|---|---|---|
| `SetManyAsync` | any tree (empty or already populated) | No | ongoing batched writes into a live tree |
| `BulkLoadAsync` (one-shot) | an **empty** tree only | The whole load is one-shot per shard | the initial import that seeds a brand-new tree |
| `BulkLoadAsync` (streaming extension) | an **empty** tree, fed incrementally | each chunk is committed independently | importing a dataset too large to hold in memory |

Both `SetManyAsync` and `BulkLoadAsync` fan out across shards in parallel and
batch their underlying write-ahead-log appends per leaf, so both are far
cheaper than a loop of single-key `SetAsync` calls. The difference between
them is structural: `SetManyAsync` inserts each entry into a living tree and
maintains that tree as it grows, whereas `BulkLoadAsync` computes the final
tree shape up front and writes it once. The [efficiency
comparison](#efficiency-compared-with-setmanyasync) below makes that concrete.

Neither bulk path applies the per-tree write limits `SetManyAsync` enforces:
`BulkLoadAsync` (both forms) and `BulkAppendChunkAsync` check no entry against
the optional write-size bounds (`LatticeOptions.MaxKeyLength`,
`LatticeOptions.MaxValueSizeBytes`), and the per-tree admission caps
(`LatticeOptions.MaxLiveKeys`, `LatticeOptions.MaxEstimatedBytes`) never refuse
them. Validate sizes in the loader when those bounds matter. The one-shot
`BulkLoadAsync` and `BulkAppendChunkAsync` do still pass a registered
`ITenantAdmissionController` (the tenancy package's per-tenant write admission),
as every user-origin write does; the streaming extension, which bypasses the
`ILattice` facade (see below), does not.

## `SetManyAsync` - batched writes into a live tree

`SetManyAsync` inserts or updates a batch of key-value pairs against a tree
that may already contain data. It routes each entry to its owning shard,
fans the per-shard slices out in parallel, and inside each shard batches the
commit so the whole slice for a given leaf is written in a single append
rather than one append per key.

```csharp verify
var tree = grainFactory.GetGrain<ILattice>("my-tree");
await tree.SetManyAsync(new List<KeyValuePair<string, byte[]>>
{
    KeyValuePair.Create("user:1", Encoding.UTF8.GetBytes("Alice")),
    KeyValuePair.Create("user:2", Encoding.UTF8.GetBytes("Bob")),
});
```

`SetManyAsync` is **not atomic**: a partial failure leaves the batch
half-applied with no rollback. When all-or-nothing semantics are required,
use `SetManyAtomicAsync` instead. Because it tolerates a non-empty tree and
performs the normal tree maintenance (routing, node growth) on every call, it
is the right choice for continuous or incremental batch ingestion.

## `BulkLoadAsync` - one-shot import into an empty tree

`BulkLoadAsync` seeds a brand-new tree from a complete list of entries. It
sorts the input internally (the entries do **not** need to be pre-sorted),
packs each leaf to its configured capacity, and builds the upper levels of
the tree in a single bottom-up pass with no node splits.

```csharp verify
var tree = grainFactory.GetGrain<ILattice>("my-tree");
var data = new[]
{
    new { Key = "user:1", Value = "Alice" },
    new { Key = "user:2", Value = "Bob" },
};
var entries = data
    .Select(d => KeyValuePair.Create(d.Key, Encoding.UTF8.GetBytes(d.Value)))
    .ToList();

await tree.BulkLoadAsync(entries);
```

It is a **one-shot initial-import primitive**: every shard must be empty when
it is called. The call force-refreshes the tree's current physical routing first,
and [follows keys that move](#keys-that-move-while-a-load-runs) after that. It then fans out to every physical shard,
including shards this load has no entries for, and a shard that holds data rejects
it with `InvalidOperationException` while the empty shards still load their share. A
shard is empty while it holds no entry at all, live or deleted: a tree that has
only ever been read from - including the emptiness probe an empty-tree reshard
or resize runs, a count or a warm-up - still accepts a bulk load, and the empty
root leaf that first read seeded is retired once the load has published its own
root. A shard keeps refusing once it has held any key, even after every key has
been deleted, because its tombstones are data a bulk load must not be stamped
under. It is
**not** re-drivable: each call mints a
fresh operation id, so re-issuing a load after it (or part of it) has
completed fails on the shards that already hold data. Only the per-shard retry
inside a single call is idempotent, and on a shard that no read or write had
reached before the load, only while nothing else reaches the shard: if such a
shard's load fails part-way and a read or write reaches it before the retry,
the shard's root replays whatever the failed attempt had already written, and
the retry is refused as non-empty. Nothing is lost - those rows are readable -
but the load does not complete
([#5812](https://github.com/NSTA1/Orleans.Lattice/issues/5812)). (A shard that a
read had already given its empty root before the load can instead accept that
retry while the failed attempt's bulk switch is still open, relocating those
rows into the loaded tree last-writer-wins; a silo whose WAL append-fence gate
is closed opens no switch, so there the retry is refused as above.) So after a crash mid-import restart
against a fresh tree, or drive the import through the resumable chunk protocol
below. For append-style ingestion that re-flushes batches over time, use
`SetAsync`, `SetManyAsync`, or the streaming extension below; `BulkLoadAsync`
is not intended to be called repeatedly against a continuously-fed tree.

**A load that breaks off cleans up after itself.** It has made leaves and parent nodes that are not part
of the tree yet, and the leaves can hold the tree's log back. The shard clears them about ten minutes
later and tries again if that fails; deleting and purging the tree clears them at once
([#7139](https://github.com/NSTA1/Orleans.Lattice/issues/7139)). This happens while the shard is in use:
one that nobody calls any more keeps them until the next call to it, or the purge, and no report lists
them. A silo on v10.6.0 never clears them.

## Streaming bulk load (extension method)

For datasets too large to materialise in memory, the `LatticeExtensions.BulkLoadAsync`
extension accepts an `IAsyncEnumerable` and flushes it in fixed-size chunks:

```csharp verify
async IAsyncEnumerable<KeyValuePair<string, byte[]>> ReadFromSource()
{
    // Yield entries in ascending key order (from your data source).
    for (int i = 0; i < 1_000_000; i++)
        yield return KeyValuePair.Create($"k:{i:D8}", Encoding.UTF8.GetBytes($"v{i}"));
    await Task.CompletedTask;
}

await tree.BulkLoadAsync(
    ReadFromSource(),
    grainFactory,
    chunkSize: 10_000);
```

The extension buffers entries per shard and flushes each shard's buffer
independently once it reaches `chunkSize` (default `10_000`). Flushes to
different shards run in parallel; flushes to the same shard are sequential so
key order is preserved. Each chunk is committed independently, but the
extension does not resume: a failure surfaces from the call with the chunks
already flushed left in place, and re-running the extension mints fresh chunk
ids, so restart against a fresh tree - or drive the chunks yourself through
`BulkAppendChunkAsync` (below) when an import has to resume. The streaming
extension appends each chunk to the right edge of the tree, so entries must
arrive in ascending key order (as the example's comment notes); it validates
neither that order nor that the tree is empty.

The extension also addresses the tree's shard roots directly instead of going
through the `ILattice` facade, so none of the facade's checks run on it: not
the whole-tree `LatticeOperation.BulkLoad` gate, not write interception, and
not the reserved-namespace guards. On a cluster running `AddLatticeAuth`,
whose trust boundary refuses direct external calls to internal grains, a call
from outside the silo is rejected with `LatticeAuthorizationDeniedException`.
Where those checks matter, drive the load through `BulkAppendChunkAsync`
(below) or the tree-administration bulk-load session instead.

## Resumable chunked bulk load (`BulkAppendChunkAsync`)

`BulkLoadAsync` drives the whole stream in one call, so a dropped connection
loses the in-flight position. When an import must survive that - a multi-hour
load, or one driven from an external orchestrator that owns its own
checkpointing - drive the chunks yourself through `ILattice.BulkAppendChunkAsync`,
which runs the same per-shard right-edge append the streaming extension uses,
but under an operation id you supply and can safely re-drive. Each chunk call also
force-refreshes the tree's current physical routing before it buckets entries, and
[follows keys that move](#keys-that-move-while-a-load-runs) after that.

| Method | Signature | Description |
|--------|-----------|-------------|
| `BulkAppendChunkAsync` | `Task<int> BulkAppendChunkAsync(string operationId, IReadOnlyList<KeyValuePair<string, byte[]>> sortedEntries, CancellationToken cancellationToken = default)` | Appends one chunk of a bulk load, returning the number of entries appended after any write interception. Enforces the whole-tree `LatticeOperation.BulkLoad` gate. |

Two caller obligations make it safe to re-drive:

- **`operationId` must be stable per chunk.** The implementation derives a
  per-shard operation id of the form `"{operationId}-{shardIndex}-{hash of the keys}"`,
  and each shard records the last completed id, so re-driving the *same* chunk after a
  dropped connection reapplies nothing, even if its values are different this time. The
  hash of the keys is there because keys can move to another shard between two attempts:
  a shard that gets other keys than before stores them (issue #7153). A shard that keys have moved to does not know
  the chunk: it skips entries it holds with the same value, and stores those whose values are different this time. Re-driving an *older* chunk - one a
  later chunk has already superseded on a shard, which is what a resumed
  stream does when it re-sends its whole unacknowledged window - is a no-op
  as well: when a shard already holds every entry at or below its highest
  live key with the identical value (live, no expiry, the same bytes), it
  treats the chunk as a re-delivery and skips those entries, so no entry is
  grafted twice (issue #5460). A chunk that changes any of those values is
  not a re-delivery: it is applied, so a refresh that overwrites keys
  reaches replicas and views as it did before.
  A chunk that failed part-way - after some of the leaves it appends were
  created and seeded, but before they were linked into the tree - keeps its
  first attempt's layout when it is re-driven. Those leaves keep the ranges
  they were born with, while the shard's old rightmost leaf, which still owns
  the appended range, takes up their seeded rows, so a retry laid out afresh
  from that leaf's new right edge would reuse the same leaves under other
  ranges and leave keys unreadable. The retry instead appends from the first
  leaf's original low bound, and the old leaf's rows at or above it move into
  the appended leaves when it is narrowed (issue #6166).
- **Keys should ascend**, both within a chunk and across the whole stream.
  Hash-partitioning a globally sorted stream preserves relative order within
  each partition, which is what keeps the per-shard appends on the right edge
  of the tree, where they are cheapest. A chunk that does not is still
  applied, never refused: see
  [Rows the append meets](#rows-the-append-meets).

Throws `ArgumentException` when `operationId` is null or empty, and
`ArgumentNullException` when `sortedEntries` is null. An empty chunk is a
no-op that returns `0`.

For a loader that runs out of process, the tree-administration facade wraps
this primitive in a `BeginBulkLoadAsync` / `AppendBulkLoadAsync` /
`CommitBulkLoadAsync` session that adds an emptiness probe counting tombstones
as well as live keys (sampled fresh from the shards, never answered from the
diagnostics cache, and refusing to begin while any shard could not be sampled),
within-chunk order validation, and a server-acknowledged chunk index; see
[Migrating from an External Store](external-store-migration.md#choosing-an-ingest-path).

### Keys that move while a load runs

A shard split or merge, a reshard, an online resize, or a restore that replaces the tree's copy can end while a
load or append runs. This applies to all three: `BulkLoadAsync` with a list, the streaming extension, and `BulkAppendChunkAsync`.

- The old shard, or the old copy of the tree, refuses keys that it no longer owns, before it stores anything of
  that part.
- The call then reads the current shard map and sends these keys to where they are now. It tries for up to
  60 seconds, like every other write, and then fails with the refusal.
- The streaming extension sends everything that follows straight to the new shards.
- While an online resize or an online snapshot copies the tree, the old copy passes on what it takes to the new one.
- When a restore replaces the copy, a call that is still running also sends again what the old copy had taken from it.
  That replaces older rows, but no row and no delete that is newer than the start of the call. A counter, set or map
  that was changed in the restored copy meanwhile is joined with what was loaded.
- `BulkLoadAsync` with a list fails if a shard whose part the old copy had refused holds data in the restored one. Some
  of the entries may be in the restored copy by then, so the same load fails again. The error says that the tree was
  replaced. Append the entries with `BulkAppendChunkAsync`, or load them into a new tree.
- What earlier chunks had stored before a restore is gone, as every write before a restore is. This also holds for the
  chunks a streaming load had finished, so begin such a load again.

**Up to 10.6.0 such keys were stored on the old shard, confirmed, and could not be read**
([#7153](https://github.com/NSTA1/Orleans.Lattice/issues/7153)). A streaming load lost every key of the moved
part from the end of the move on. This needs every silo upgraded: a shard on a v10.6.0 silo refuses nothing, and passes no
`BulkLoadAsync` of a list on to a copy that is being made.
A caller on v10.6.0 does not follow the keys. It gets the refusal as an error, and nothing of that part is
stored. A streaming load takes the start of the call from the silo that names the shard map; from a v10.6.0 silo it
gets no time and uses the clock of the client. If that is ahead, what is sent again after a restore can replace a newer
write.

### Rows the append meets

A bulk append grafts new leaves at a shard's right edge, but the shard may
already hold rows where the chunk lands: a point or batch write accepted
between two chunks above the previous chunk's highest key, a chunk that sorts
below rows the shard holds (an import resumed into a tree that has since taken
writes), or a batch write accepted while a `BulkLoadAsync` was running on that
shard. Those rows stay readable, and every key resolves last-writer-wins on its
stamp (issues #5610 and #5642):

- **Entries at or below the right edge** - the shard's highest live key; a
  deleted key above it does not count - that are not a re-delivery (at least
  one of them is missing, deleted, or held with a different value or an
  expiry) are merged into the leaves that already own their keys, exactly as
  `SetManyAsync` would route them, and forwarded to a split's destination
  when their slot is moving.
  Nothing is refused for being out of order, and none of them is skipped:
  skipping a held key here would keep a value that every replica replaces.
- **Rows the shard's rightmost leaf holds in the appended range**, deleted
  ones included, are moved with their stamps into the new leaf that owns each
  key.
  A saga's read gate on such a row - a key prepared on the old leaf, or a
  migrated row a shadow marker guards - moves with it to the new leaf before the
  row is merged there, as it does in a leaf split, so the new leaf never serves
  a pre-saga value ungated (issue #5755).
  The move copies each row before it drops it from the old leaf, so for the
  moment between the two - or, after a crash, until the append is resumed -
  such a row is held by both leaves, and a count or scan taken then can
  include it twice, as a key being moved by a leaf split can. Point reads
  return it once throughout.

  The leaf first waits ten seconds for the writes it is still storing. If they
  take longer, its rows move all the same, and each of those writes is stored on
  the new leaf before it is answered. The new leaves then read their rows from the
  start of the log when they open, which takes longer.
  If the log refuses writes at that moment, the rows cannot move and the append
  fails. It is stored, so the next call to the shard completes it.
- **Rows a batch write stored during a `BulkLoadAsync`** on the root the load
  replaces are merged into the loaded tree before that root is retired. If the load
  fails right before that, or its silo stops, the next call that reads the shard
  moves them.
  An atomic batch that is still open on that root is passed on as well, before the
  rows. So a delete in the loaded tree leaves alone what the batch adds when it is
  confirmed later.

**An old root that does not answer does not close the shard.** Reads and plain writes go on without
the rows that are still there. `DeleteAsync`, `DeleteRangeAsync`, `GetOrSetAsync` and conditional writes
would decide without them, so they fail with `LatticeSaturatedException` and can be tried again, for up to
ten minutes. After that they go on as well: a delete can then miss such a row, and a create-only write can
replace it. Another bulk load and a split of the shard are refused until the rows have moved. If the stored
row of the old root itself is lost, it never answers: the shard then logs an error that names the leaf, and
goes on without it at once.

If the old root divides while it waits, the leaves it makes are emptied and cleared with it. They never become
part of the loaded tree, where a scan would not find them.

Up to 10.6.0 the new leaves could miss such rows without knowing it, in both cases: until they had read the
log, reads did not find a confirmed key, a delete left it in place, and a create-only write replaced it
([#7149](https://github.com/NSTA1/Orleans.Lattice/issues/7149)). While a rolling upgrade from 10.6.0 is under
way, this can still happen on a shard whose root or last leaf is on a silo that is not upgraded yet.

**A last leaf that has divided is linked first.** When a batch write fails right after it
divided a shard's last leaf, the shard may not route to the new half yet. The append then
makes that link before it adds its leaves. If it cannot, it fails with
`InvalidOperationException` and appends nothing, so the same call can be retried. Up to
10.6.0 such an append left keys unreadable for good (issue #7076).

**The last leaf can also divide during the append**, because large values take it over
[`MaxLeafBytes`](configuration.md) or because of a write beside the append. The append's leaves
then go behind the new half. If the new half begins inside the append's own key range, the
append adds no leaves and merges its entries as `SetManyAsync` would. For a division that has
not ended the append waits instead. Up to 10.6.0 both cases
left keys unreadable (issue #7090). While a rolling upgrade from 10.6.0 is under way, a last
leaf on a silo that is not upgraded yet can still divide unseen in the moment before the leaves
are added.

**A stored append is completed first by every later call to its shard**, reads included. If the
last leaf's division does not end, such calls fail with `InvalidOperationException` and the silo
logs a warning at most once a minute that names the shard, the leaf and the operation id. They
have to fail: the old leaf may still hold acknowledged rows of the append's range, and a read
would call them absent. What to do:

1. Restart the silo that hosts the named leaf. The leaf resumes its division when it opens, and
   the next call completes the append.
2. If the leaf cannot open because its log was trimmed too far, run
   [`RebuildLeafProjectionAsync`](projection-rebuild.md) on the shard. It is the one call that
   goes through meanwhile.

The same holds if one of the append's new leaves cannot open, for example because its snapshot is
damaged (issue #7122). The rebuild opens it. Then repeat the append with the same operation id or
chunk index: it writes its entries again, in case the leaf's log was no longer complete.

**Repeat a failed `BulkAppendChunkAsync` with the same operation id.** An append that breaks off
has made new leaves that are not part of the tree yet, and they can hold its log back. So can one
that another call to the shard gives up. If the append is not repeated, the shard clears them after
about ten minutes, and a purge of the tree clears them at once (issue #7121). If that fails, it tries
again after five seconds and then ever less often, at most ten minutes apart, and logs a warning each
time. A repeat after that is still safe. The clean-up happens while the shard is in use: one that
nobody calls any more keeps the leaves until the next write to it, or the purge; no report lists them. A silo on v10.6.0 never clears them.

A bulk entry is stamped with the wall-clock time of the append, like any write.
So for a key both the chunk and an earlier write hold, **the later-stamped
write wins**: a chunk appended after a point write replaces its value, and a
write stamped after the chunk keeps its own. That is the value every replica
and materialised view resolves from the same WAL records. A key only the
pre-existing rows hold keeps its value.

Before this change, such rows were stranded on a leaf that reads no longer
reached. **Keys that only the pre-existing rows held were unreadable** by point
reads, counts and scans on the origin, though replicas returned them, until a
replay of a bulk leaf brought them back; and counts could include a key twice.
They are now readable, and counts and scans report each key once.

The number of rows placed this way is reported by
`orleans.lattice.shard_root.bulk.relocated_rows` (see
[Metrics](metrics.md)), tagged by tree, tenant and `source` - `below_edge`,
`rightmost_leaf` or `replaced_root`, one per bullet above; it stays at zero for
an import into a quiet tree in ascending key order.

## Efficiency compared with `SetManyAsync`

The dataset is the same in both cases, but the work done to land it differs.
Inserting `N` entries through `SetManyAsync` writes them into a tree that
grows underneath the writes: as leaves fill they split, and each split
propagates a new separator up through the internal levels, adding structural
write work and leaving leaves only partially filled. `BulkLoadAsync` skips all
of that - it sorts once, packs every leaf to capacity, and writes each level
of the finished tree exactly once, committing each shard a single time.

| | `SetManyAsync` (building a tree from empty) | `BulkLoadAsync` |
|---|---|---|
| Per-key routing/traversal | once per entry | replaced by a single sort pass |
| Node splits + separator propagation | incurred as leaves fill | none - the shape is computed up front |
| Leaf occupancy | partially filled after splits | packed to the configured capacity |
| Commits per shard | one per batch call | one for the whole load |
| Re-applies to an existing tree | yes | no - empty shards only |
| Atomic | no | one-shot per shard; only the per-shard retry inside one call is idempotent |

Because `BulkLoadAsync` produces fully-packed leaves, the resulting tree also
has fewer, denser leaves than the same data inserted incrementally, which
keeps later reads and range scans cheaper.

### Write round-trip budget for a large import

Both bulk paths collapse a leaf's worth of entries into a single batched
write-ahead-log append for that leaf, instead of one append per key. The
batch size is bounded by the tree's configured maximum keys per leaf
(default `128`) and by the WAL batching limits `LatticeOptions.WalMaxBatchEntries`
(default `100`) and `LatticeOptions.WalMaxBatchBytes` (default 4 MiB).

So a 1,000,000-entry initial import lands as roughly `1,000,000 / 128`, about
**7,800 packed leaves**, and therefore pays on the order of one batched WAL
append per leaf - a few thousand write round-trips in total, not one million.
Running the same import as individual `SetAsync` calls would pay close to one
million WAL round-trips; running it through `SetManyAsync` batches the appends
per leaf as well, but still performs the per-entry routing and the leaf splits
that `BulkLoadAsync` avoids. See
[the batched leaf write path](wal.md#batched-leaf-write-path) for the contract
that backs the per-leaf batching.
