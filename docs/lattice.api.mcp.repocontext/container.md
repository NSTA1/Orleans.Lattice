---
agent_spec: "docs/agents/api/mcp.json"
---

# Container quickstart

The module ships as a single, restart-durable container image - "codebase memory in a box". The container's only application listener is the MCP endpoint (plus HTTP health probes, a Prometheus `/metrics` scrape endpoint, and under the `azure` profile the scaling-signal endpoint); no gRPC facade and no Explorer UI are exposed. All durable state lives on a host mount, so context survives a restart, a recreate, and an image upgrade.

The runnable sample is [`samples/RepoContextContainer`](../../samples/RepoContextContainer/README.md); this page summarises how it is wired.

## Topology

```mermaid
flowchart LR
    agent["AI coding agent<br/>(MCP client)"]

    subgraph container["repocontext container"]
        mcp["MCP listener :8080<br/>+ /health/live, /health/ready, /health/backup, /health/silo<br/>+ /metrics"]
        silo["Orleans single silo<br/>Lattice CRDT B+ trees<br/>(structural, symbol, content, memory, vector)"]
        mcp --> silo
    end

    embed["embedding companion<br/>(separate container)"]
    workspace[("/workspace<br/>read-only mount")]
    data[("LATTICE_DATA_ROOT (/data)<br/>file WAL + SQLite")]

    agent -->|"tools/list, tools/call"| mcp
    silo -->|"embed over HTTP"| embed
    silo -->|"walk + digest (read-only)"| workspace
    silo -->|"WAL + grain state"| data
```

The container exposes a single application listener (the MCP endpoint, plus HTTP health probes) and reads the code it indexes from a read-only workspace mount, so it can never mutate that code. The `local` profile keeps both the WAL and the relational store under `LATTICE_DATA_ROOT`; the `postgres` and `azure` profiles move the relational store (and, for `azure`, the WAL) to an external service, leaving the same listener and workspace wiring unchanged. The embedding companion is optional for search but not for readiness: the embedding provider is always bound, so with no reachable companion (an unset `LATTICE_EMBEDDING_ENDPOINT` points it at `http://localhost:9000` inside the container) search degrades to the keyword path, and once a repository is registered `/health/ready` holds 503 - see [Health probing](#health-probing). Besides the `repocontext_*` tools, the same MCP endpoint serves the tree-administration tool group (`lattice_treeadmin_*`) with its mutating tree-lifecycle verbs enabled and its mutating schema-control verbs disabled, so whole-tree operator verbs such as the orphaned-leaf audit and repair are reachable in-process (issue #3287); see [MCP tools](../lattice.api.mcp/tools.md).

## The durability loop

The end-to-end guarantee the sample demonstrates:

**start -> add a repo under the mounted workspace -> recall -> restart -> context is still present.**

State is replayed from the WAL and the relational store on the mounted volume after a restart, so an agent's onboarded structural model and its remembered notes are all still there.

## Durability profiles

The host selects a durability profile from the `LATTICE_DURABILITY` environment variable:

| Profile | Grain storage + reminders | WAL | Use |
|---|---|---|---|
| `local` (default) | Single SQLite file under the data root | File-backed WAL under the data root | Zero external services - a laptop or a single box. |
| `postgres` | PostgreSQL | File-backed WAL | A durable relational store you already run. |
| `azure` | Azure Table Storage | Azure Table WAL | A cloud deployment; also enables the scaling signal endpoint. |

Every profile applies finite per-tree tombstone compaction to the churn trees (structural, symbol, content, cross-reference, session, memory, the vector membership and metadata projection trees, the approximate-index tree, and the vector-coverage digest), so re-write, re-embed, and forget tombstones are reaped rather than accumulating. The write-once, content-addressed vector-payload tree is excluded because it never deletes in place.

SQLite grain storage and reminders derive their busy-retry window from the resolved Orleans `SiloMessagingOptions.ResponseTimeout`: half the budget, rounded down to whole seconds (15 seconds for the default 30-second request budget). This leaves headroom for a held write lock to surface as `SQLITE_BUSY` before the enclosing request times out; it is not an end-to-end deadline guarantee when a request also queues or performs several storage operations. Budgets below two seconds are rejected because a zero command timeout means unlimited retries. Very large budgets are capped at SQLite's signed 32-bit millisecond limit. Startup schema initialization uses the same derivation with the Orleans default budget and applies the matching `busy_timeout` PRAGMA; runtime providers use the resolved budget through their connection-string command timeout. Every lock failure on the grain store is attributed to the grain and write convoy that suffered it; see [SQLite grain-storage lock attribution](#sqlite-grain-storage-lock-attribution).

## Data root and fail-fast

All durable local state - the file WAL directory and, in the `local` profile, the SQLite database - lives under `LATTICE_DATA_ROOT` (default `/data`), which must be a bind mount or named volume. The host fails fast at startup if the file WAL directory (when the file WAL is selected) or the directory holding the SQLite database (when a SQLite store is selected) cannot be created or is not writable by its non-root UID. Both sit under that root unless `LATTICE_WAL_DIR` or `LATTICE_SQLITE_PATH` moves them, so a misconfigured mount - read-only, or owned by another UID - surfaces immediately instead of silently losing durability; a profile that selects neither, such as the `azure` defaults, leaves the guard nothing to probe. A missing directory is created rather than refused, so the guard cannot tell a real mount from a directory inside the container.

That includes the **agent memory tree**, which sits under the same root as the rebuildable index and cannot be moved off it - so a gesture that destroys the data volume, `docker compose down -v` above all, destroys authored memory alongside a code index that would have rebuilt itself in minutes. `repocontext_reset_index` exists for the index case and loses nothing. See [Memory durability](memory-durability.md) for why the two cannot be split across volumes, and for the opt-in memory archive that makes the destructive gesture survivable.

### Reclaiming SQLite space

By default SQLite never gives deleted space back: freed pages stay on its internal freelist and the file keeps its high-water size, so an index reset or a large prune leaves a multi-gigabyte `repocontext.db` that is mostly empty. The host therefore runs the database with `auto_vacuum=INCREMENTAL` (`LATTICE_SQLITE_AUTO_VACUUM`, default `incremental`) and a paced background reclaimer that returns at most 4096 freed pages (16 MiB at the default page size) per minute, each step one short write transaction. Incremental is the default rather than `full` because `full` relocates and truncates pages inside every commit, which every grain-state write would pay for; incremental adds nothing to a commit and spreads a large give-back over time instead of competing with foreground writes. `none` restores SQLite's default of never shrinking.

**Running locally: the first start after upgrading converts the existing file once.** SQLite can only switch an existing database's `auto_vacuum` mode by rewriting it, so a start that finds a different recorded mode runs a single `VACUUM` before the host accepts work. Expect, once:

- startup to take longer before `/health/live` answers - the rewrite is proportional to **live** data, not file size, because freelist pages are not copied;
- temporary disk use of about the live-data size, in the container's temp directory and the database's WAL beside it;
- a log line `SQLite database converted from auto_vacuum=None to auto_vacuum=Incremental ...` naming the before and after file sizes.

Later starts find the mode already recorded and do nothing. To defer the conversion, set `LATTICE_SQLITE_AUTO_VACUUM=none`; the file then never shrinks, exactly as before. A new data volume adopts the mode for free.

### Sweeping stranded snapshot storage

`auto_vacuum` returns the pages of rows that have been deleted. It cannot help with rows that are still present but that nothing will ever read. Builds before issues [#4383](https://github.com/NSTA1/Orleans.Lattice/issues/4383) and [#4419](https://github.com/NSTA1/Orleans.Lattice/issues/4419) left exactly that behind whenever a leaf was removed: its `leaf-snapshot` manifest and `leaf-snapshot-segment` rows, and sometimes a `leaf` row written back with no tree id after the leaf was cleared. Those rows belong to leaves that no longer exist, so nothing in the library knows their keys and nothing deletes them. On one long-running host they were about 2.7 GB of a 3.6 GB database.

`LATTICE_SQLITE_SNAPSHOT_SWEEP` runs a one-off sweep for them, before the silo starts and so while nothing else has the database open:

- `off` (the default) does nothing.
- `report` classifies the rows and logs what it would delete, and deletes nothing.
- `delete` deletes them in batches, then returns the freed pages to the filesystem at once (under the default `incremental` mode) rather than leaving them to the paced reclaimer.

A leaf's rows are kept when any live row refers to the leaf - a shard root, an internal node, a materialiser pin, a cursor or any other grain's row, or the row of a live sibling leaf - by its key in any encoding. Everything else is deleted. A snapshot whose `leaf` row is missing but which a shard still routes to is kept, because it may hold the only copy of that leaf's data. Rows that are not leaf or snapshot rows are never deleted.

Run `report` first and read the `SQLite snapshot sweep` line in the startup log, then `delete`, then set it back to `off`. A second `delete` finds nothing, but still scans every row, which adds to startup. The sweep only applies when grain state is stored in SQLite. It does not remove a superseded segment generation that a live leaf's manifest no longer references, which needs the manifest decoded; those are rare and small.

## Configuration

The host is configured entirely by environment variables. The in-process options, and the subset of these variables the repository-context package itself reads, are summarised in [Configuration](configuration.md). The common ones:

| Variable | Default | Purpose |
|---|---|---|
| `LATTICE_DURABILITY` | `local` | The durability profile (`local`, `postgres`, `azure`; `postgresql` is accepted as an alias of `postgres`). |
| `LATTICE_DATA_ROOT` | `/data` | Root for all durable local state; must be a writable host mount. |
| `LATTICE_MCP_PORT` | `8080` | The MCP listener port. The health probes and the `/metrics` scrape endpoint are served on it too; it is the container's only application listener. A value that is not an integer in 1-65535 fails startup. |
| `LATTICE_WORKSPACE_ROOT` | `/workspace` | The read-only root that runtime-registered repositories must resolve under; a path escaping it is refused. |
| `LATTICE_EMBEDDING_ENDPOINT` | `http://localhost:9000` | The separate embedding companion's base address. The embedding provider is always bound, so this repoints it at the companion rather than switching semantic search on; semantic search degrades to keyword ranking whenever that address cannot be reached. Must be an absolute URI or startup fails. |
| `LATTICE_WAL_DIR` / `LATTICE_SQLITE_PATH` | under the data root | Override the WAL directory or SQLite file path individually. |
| `LATTICE_SQLITE_AUTO_VACUUM` | `incremental` | The SQLite `auto_vacuum` mode: `incremental`, `full`, or `none` (`off`). Any other value fails startup. See [Reclaiming SQLite space](#reclaiming-sqlite-space). |
| `LATTICE_SQLITE_SNAPSHOT_SWEEP` | `off` | One-off startup sweep of leaf snapshot storage that no live row reaches: `off` (`none`), `report`, or `delete`. Any other value fails startup. See [Sweeping stranded snapshot storage](#sweeping-stranded-snapshot-storage). |
| `LATTICE_WAL_COMPACTION_MAX_DEAD_BYTES` | `0` (disabled) when unset; the sample compose sets `134217728` (128 MiB) | An absolute ceiling, in bytes, on the dead (trimmed but not yet reclaimed) bytes a single file-WAL **shard** may hold before a compaction is forced. Compaction is otherwise triggered only by a **ratio** - dead bytes reaching half the file - which bounds waste relative to live data rather than absolutely, so a growing log roughly doubles in size before any space returns to the filesystem. The library ships this at `0` (disabled), leaving that ratio as the only trigger, and so does this host when the variable is unset; the sample compose file names a value because issue #3223 measured what the ratio alone does here, with the ratio declining at 200/1268 = 0.158 on every sweep, `orleans_lattice_wal_compactions_total` at zero on all three trigger tags, and physical WAL reaching 10174 MiB against the 8192 MiB ceiling the row below then carried. The gate is per shard, not per tree, so the tree-wide bound is this value times the shard count: 128 MiB over the 8 shards of `repo-context-vector-index` bounds dead at 1024 MiB - one eighth of the 8 GiB ceiling it was sized against, and one twentieth of the 20 GiB the sample declares today - where the ratio permits one half. Size it to FIRE against measured dead per shard - a ceiling above it changes nothing at all - and against the cost, which is write amplification of live/ceiling per byte reclaimed (here 1068/128 = 8.3x, against 1.0x for the ratio) paid as a synchronous whole-shard rewrite whose duration is set by live bytes and so does not shrink as the ceiling shrinks. Only `0` disables it; a non-zero value below the 64 KiB `CompactionMinimumDeadBytes` floor is **not** inert but maximally aggressive, and is refused by the file WAL options validation (issue #3210), which runs when the WAL provider is first constructed rather than as a separate host startup check. It bounds only dead bytes, so it cannot by itself bring a tree under `LATTICE_WAL_MAX_RETAINED_BYTES` when retained alone already exceeds it. `orleans_lattice_wal_compactions_total{trigger="ceiling"}` reports when this trigger fires. |
| `LATTICE_WAL_PIN_BUCKETS` | `8` | How many persisted slots the WAL materialiser retention-floor pin state is split across, so an advancing floor rewrites a fraction of the pin blob rather than all of it. Accepts 1-256; `1` is the library's legacy single-slot write path. Widening self-migrates on activation and leaves the legacy slot intact, so reverting to `1` is a safe rollback that over-retains WAL rather than over-trimming it. |
| `LATTICE_WAL_PIN_SHED_CEILING_SECONDS` | `120` | Ceiling on how long one durable pin shard may shed steady-state pin reports *continuously* before one report is forced through regardless (issue #3310). The shed path is the only write path carrying an advancing `CheckpointOffset`, so an unbounded shed freezes the WAL GC durable offset floor and retained WAL grows without bound. Accepts 0-3600; `0` disarms the ceiling and is the exact rollback to the pre-fix behaviour, which over-retains WAL rather than over-trimming it. Forcing cannot overstate durability - the leaf clamps the reported offset to `min(checkpoint, covered)` before the report is built - so this bounds *when* a true value is published, never *what*. Setting it too low is the real hazard: it forces writes faster than the pin store can absorb and re-saturates the queue the shedding protects. |
| `LATTICE_SETMANY_FANOUT_BUDGET_SECONDS` | `30` | Budget for a single batch-write fan-out across shards, in seconds (issue #3384). A batch write whose keys span more than one shard scatters to every shard owning a key in the batch and awaits them all; without a budget one unresponsive shard holds the whole fan-out, and its caller, for as long as it stays unresponsive. With the budget, a fan-out still unsettled when it expires is refused with `LatticeSaturatedException` (source `SetManyFanOut`) and rolls nothing back: shards that already committed stay committed and branches still in flight keep running. A batch whose keys all land on one shard is a single call this budget does not bound. Accepts 0-3600. **Read the zero the opposite way round to `LATTICE_WAL_PIN_SHED_CEILING_SECONDS` above**: there a zero disarms a bound, whereas here `0` resolves to an *infinite* budget - the pre-fix behaviour, under which a fan-out waits indefinitely - and is the exact rollback. It deliberately does not mean `TimeSpan.Zero`, which the library refuses because a zero budget would refuse every fan-out and turn a rollback into an outage. Setting it too low is the real hazard: a budget below the time a healthy fan-out legitimately takes converts ordinary slowness into failed writes, so size it against measured fan-out duration and not against a latency target. |
| `LATTICE_WAL_MAX_RETAINED_BYTES` | `1073741824` (1 GiB) when unset; the sample compose sets `21474836480` (20 GiB) | An advisory per-tree ceiling on the WAL bytes held on disk. On reaching it, each garbage-collection pass lowers its trim frontier toward 80% of the ceiling - but only within the frontier that was already safe to trim, so it never blocks a write, never trims past a live consumer cursor, and never loses a record (what it trims has already been materialised into leaves). The library ships this disabled because a correct value is a fraction of the volume the WAL lives on, which a library cannot know; this container declares its own volume, so it names one. Left disabled, every tree reports `orleans_lattice_wal_gc_backlog_bytes_unavailable_total{reason="policy_disabled"}` and reclaims nothing, so on-disk occupancy only ever grows. Costs one physical-size probe per WAL partition per pass. Accepts an integer of at least `67108864` (64 MiB), or `0` to restore the library default; anything else refuses startup. Size it at no less than twice the largest tree's logical working set: the ceiling is compared against physical bytes summed over a tree's partitions, and WAL compaction only reclaims once a shard is 50% dead, so steady-state physical settles at about 2x logical and a tighter ceiling can never be satisfied or disarmed (issue #3234). Raise it on a deployment indexing a substantially larger corpus. This container was resized from 4 GiB to 8 GiB by issue #3242 as headroom, not in response to a measured overrun: its `vector-index` tree grew from the 1077 MB logical working set the 4 GiB was calibrated against to about 1672 MB, moving the 2x floor from 2154 MB to about 3344 MB and consuming most of the margin that calibration had left. An earlier revision of this row stated the 4096 MB ceiling had already been overrun; that figure came from reading a Prometheus `summary` series as an instantaneous value when `sum/count` on a summary is a lifetime mean, and it is withdrawn. Measure a tree's logical working set with the `orleans_lattice_storage_wal_bytes` gauge, which is sampled at scrape time; never derive it by differencing a summary. A ceiling calibrated against a measured working set acquires an expiry date the moment that workload can grow, so re-check it against the tree rather than treating a past calibration as durable. Raised from 8 GiB to 20 GiB by issue #3094 after `wal_gc_ceiling_unsatisfiable` fired continuously on this container. The 8 GiB ceiling firing at all implies a logical working set above 4 GiB; physical was measured at 5.864 GiB and logical is bounded by physical, so the 2x floor lay somewhere in 8.0 to 11.7 GiB - at or above the ceiling, which is why the policy could never be satisfied or disarmed. 20 GiB clears the top of that range with about 1.7x headroom. After the raise the counter stayed at 0 and on-disk occupancy stopped climbing monotonically, oscillating within about 25 MB instead. |
| `LATTICE_POSTGRES_CONNECTION_STRING` / `LATTICE_AZURE_STORAGE_CONNECTION_STRING` | (unset) | Required by the `postgres` / `azure` profiles. |
| `LATTICE_REPOCONTEXT_MEMORY_ARCHIVE_DIR` | (unset, feature off) | Directory the agent-memory archive is exported to and restored from. Point it at a path **outside** the data volume - a bind mount rather than a named volume - or it dies with the state it exists to outlive. See [Memory durability](memory-durability.md). |
| `LATTICE_REPOCONTEXT_MEMORY_ARCHIVE_INTERVAL_SECONDS` | `300` | Export cadence; the size of the window an ungraceful stop loses. Positive values below 30 are raised to 30, and values above the longest delay a timer can wait (about 49.7 days) are lowered to it; a zero, negative or unparseable value, or one too large to represent as a duration (for example `1e20`), falls back to `300`. |
| `LATTICE_REPOCONTEXT_MEMORY_ARCHIVE_RESTORE` | `auto` | `auto` restores into a store holding no memory, or into one whose restore-state marker records that an earlier restore was left partial (so a half-imported tree is healed rather than mistaken for a populated one); `always` restores every start; `off` never restores. `none` and `false` are accepted for `off` and `on-empty` for `auto`; any other value falls back to `auto`. |
| `LATTICE_REPOCONTEXT_MEMORY_ARCHIVE_STOP_TIMEOUT_SECONDS` | `20` | Budget for the final export during a graceful stop. A positive value is clamped to 1-60; a zero, negative or unparseable value falls back to `20`. It shares the stop grace period with the drain, so it is deliberately a fraction of it. |
| `LATTICE_REPOCONTEXT_HEAP_ADMISSION_OVERRIDE` | (unset) | Suppresses the startup refusal described under [Measured requirement and startup admission](#measured-requirement-and-startup-admission). Its value must be the **exact** recorded byte count being disbelieved, which the refusal message prints and `lattice_repocontext_heap_insufficient_limit_bytes` publishes; any other value, including `true` or `1`, is ignored and the refusal stands. It is deliberately not a boolean, so it cannot be set once and left to suppress correct refusals for ever, and it stops matching by itself once a larger exhaustion is recorded. |
| `LATTICE_REPOCONTEXT_HEAP_EVIDENCE_RETIRE` | (unset) | One-shot, operator-driven retirement of the recorded exhaustion evidence that the refusal rests on, for a deployment whose workload has changed since it was recorded. Its value must be the **exact** recorded byte count, like the override; on a match the evidence is removed from `heap-history.txt`, the retirement is recorded there and logged at warning, and admission behaves as on a fresh host. Any other value is declined and the refusal stands. Remove it after one start; a spent value is inert. See [Measured requirement and startup admission](#measured-requirement-and-startup-admission). |

A profile is a preset, not a straitjacket: each store it selects can be overridden on its own, and the remaining variables name the cluster and the embedding space. An unrecognised value for any of the four provider variables fails startup rather than falling back silently:

| Variable | Default | Purpose |
|---|---|---|
| `LATTICE_WAL_PROVIDER` | `azure` under the `azure` profile, otherwise `file` | Selects the WAL provider on its own. Accepts `file` or `azure` (`azuretable`). |
| `LATTICE_GRAIN_STORAGE` | the profile's store (`sqlite` / `postgres` / `azure`) | Selects the grain-storage provider on its own. Accepts `sqlite`, `postgres` (`postgresql`), or `azure` (`azuretable`). |
| `LATTICE_REMINDERS` | the profile's store | Selects the reminders provider on its own; same accepted values as the grain store. |
| `LATTICE_CLUSTERING` | `azure` under the `azure` profile, otherwise `localhost` | Selects the clustering provider. Accepts `localhost` (`local`) or `azure`. |
| `LATTICE_AZURE_WAL_TABLE` | `RepoContextWal` | The Azure Table the WAL writes to when the Azure WAL provider is selected. |
| `LATTICE_EMBEDDING_MODEL` | `nomic-ai/nomic-embed-text-v1` | The embedding model id requested from the companion. |
| `LATTICE_EMBEDDING_DIMENSION` | `768` | The embedding vector dimension; must match the model the companion serves. A non-positive value fails startup. |
| `LATTICE_CLUSTER_ID` | `repo-context` | The Orleans cluster id. |
| `LATTICE_SERVICE_ID` | `repo-context` | The Orleans service id. |

Selecting any Azure-backed store without `LATTICE_AZURE_STORAGE_CONNECTION_STRING` refuses to start rather than silently degrading durability. Changing `LATTICE_EMBEDDING_MODEL` or `LATTICE_EMBEDDING_DIMENSION` is a **new embedding space**, so it builds a wholly separate approximate index under its own prefix - which is what `LATTICE_REPOCONTEXT_ANN_INDEX_RECLAMATION` below then retires the superseded one for.

The background reconcile cadence (see [Background reconcile and change detection](#background-reconcile-and-change-detection)) is tuned by six further variables. The two periodic reconcile deadlines - the full walk and the embedding gap scan - are declared in wall clock but **counted in reconcile passes**: each is divided by the widest scheduled reconcile spacing (`LATTICE_RECONCILE_INTERVAL_SECONDS` plus `LATTICE_RECONCILE_JITTER_SECONDS`), rounded up, and clamped to at least one pass. That is what makes them hold on a large repository, where a pass routinely takes longer than its own scheduled spacing and a wall-clock deadline would be past on arrival every single time. The coverage-digest audit is not pass-counted; see its row:

| Variable | Default | Purpose |
|---|---|---|
| `LATTICE_SELFINDEX_TICK_SECONDS` | `15` | How often each repository's self-index grain ticks; the reconcile cannot fire more often than this. A value longer than a grain timer can wait (about 49.7 days) ticks at that ceiling. |
| `LATTICE_RECONCILE_INTERVAL_SECONDS` | `900` | Base interval between periodic content reconciles. A small value (with zero jitter) makes the reconcile effectively continuous, bounded by the tick. |
| `LATTICE_RECONCILE_JITTER_SECONDS` | `300` | Maximum extra random interval added on top of the reconcile interval to desync repositories. |
| `LATTICE_FULL_WALK_INTERVAL_SECONDS` | `3600` | How often a reconcile is forced to ignore the directory-modification-time prune cache and stat every file, bounding how stale an in-place content edit can be. Counted in passes: at the shipped defaults it is 3 reconciles, so 2 in every 3 prune. Set it at or below one reconcile spacing and it degenerates to 1 pass, meaning every reconcile walks in full and pruning never engages. Also bounds how long the memory arm reuses its embedded-memory-key marker set while memory is unchanged (see [Memory-only mode](#memory-only-mode)). |
| `LATTICE_EMBEDDING_GAP_SCAN_INTERVAL_SECONDS` | `1200` | How often a reconcile re-checks every content-unchanged file for an embedding gap - a file whose structural record is committed but whose vector never landed. Detection reads the per-page **vector-coverage digest**: a fixed 257 rows on a tree of its own, whatever the corpus size. Counted in passes, and at the shipped defaults this is deliberately 1 - the shortest window the scheduler can express, so a gap is found on the next reconcile rather than up to four hours later. Because it is 1, the periodic cadence has no effect at the defaults: the scan runs on every pass whatever the coverage verdict says, and the host logs a startup warning saying so. Set it above one reconcile spacing (for example `2400` at the defaults) for the cadence to engage. The former `14400` default was a ration against a probe that cost two membership reads per indexed source; that cost is gone, and so is the reason for the ration. |
| `LATTICE_COVERAGE_DIGEST_AUDIT_INTERVAL_SECONDS` | `86400` | How often the self-index grain's gap sweep re-derives the vector-coverage digest exhaustively from the membership tree, rather than trusting the incremental maintenance the write path performs. Unlike the two rows above it is applied in wall clock, not reconcile passes: the audit falls due this long, plus up to a minute of jitter, after the previous one, and runs when the sweep next checks. The effective-configuration report currently prints it rounded up to whole reconcile spacings, which is not the cadence the sweep applies. This is the O(sources) read the gap scan used to be, and it is what bounds digest drift - from an interrupted write, or from a self-heal that reset the membership tree under a surviving digest. Raising it widens the window in which a drifted digest can mask a gap; lowering it re-imports the cost this design removed. |

> **These interval variables are a matched set.** `LATTICE_FULL_WALK_INTERVAL_SECONDS` and `LATTICE_EMBEDDING_GAP_SCAN_INTERVAL_SECONDS` are wall-clock values that are converted once into **pass counts** by dividing by the reconcile spacing (`LATTICE_RECONCILE_INTERVAL_SECONDS` plus `LATTICE_RECONCILE_JITTER_SECONDS`). Changing the reconcile interval therefore silently re-denominates both. Raising it far enough that the full-walk interval floors to a single pass switches directory-modification-time pruning off entirely - no error, and the prune cache is written on every run but never read. If you raise the reconcile interval, restate both. The host logs the derived pass counts next to the configured seconds at startup (`full walk 120 s = 24 pass(es) ...; pruning can engage: True`), and warns when the arithmetic has disabled pruning or has collapsed the embedding gap scan to every pass, so the conversion never has to be worked out by hand.

The next variables tune the indexing role, per-file token counting, semantic retrieval path, and vector cache:

| Variable | Default | Purpose |
|---|---|---|
| `LATTICE_REPOCONTEXT_INDEXING_ROLE` | `hub` | The cluster's indexing role: `hub` (the authoritative indexer that walks, reconciles, prunes, and re-embeds) or `spoke` (a read-only replica whose index pass is inert). An absent or unrecognised value falls back to `hub`. |
| `LATTICE_REPOCONTEXT_SOURCE_INDEXING` | `on` | Whether the index pass derives anything from repository source. `off` runs the host **memory-only**: no file is walked, read, reconciled, or embedded and no symbol is extracted or embedded, while agent memory is still stored, embedded, and semantically searchable. Accepts `on`/`off`, `true`/`false`, `1`/`0`, `yes`/`no`, or `enabled`/`disabled`; an absent or unrecognised value falls back to `on`, so a typo never silently stops indexing. See [Memory-only mode](#memory-only-mode). |
| `LATTICE_REPOCONTEXT_TOKENIZER` | `o200k` | The BPE tokenizer profile the per-file token counter uses: `o200k` (OpenAI o200k_base) or `cl100k` (OpenAI cl100k_base). An absent or unrecognised value falls back to `o200k`. |
| `LATTICE_REPOCONTEXT_SEMANTIC_RETRIEVAL` | `approximate` | Which semantic retrieval path is bound: `approximate` routes semantic search through the persisted approximate nearest-neighbour index (bounded recall, sub-linear query cost, survives a restart), and `exact` routes it through the complete-recall brute-force scan instead, whose cost is proportional to the corpus. An absent or unrecognised value falls back to `approximate`. A host set to `exact` maintains no approximate index at all, so the build coordinator below is inert for it. Documented in full under [Semantic search](semantic-search.md#the-two-paths). |
| `LATTICE_VECTOR_CACHE_TTL_SECONDS` | `30` | How long (in seconds) a warm decoded-vector candidate set is trusted before it is re-gathered from the store; `0` disables the cache. |

The **adaptive indexing pacer** variables (issue #3447) govern the silo-wide controller that smooths the embedding drain so a large pass no longer lands as one sustained spike. It sits in front of every embedding batch and never changes what a pass embeds, only when each batch runs: a failed or slow batch (over 250 ms and over 2.5x the learned per-passage latency baseline), a throttled vector tree, or GC memory load at its high-load threshold doubles an inter-batch delay from 250 ms up to the ceiling, and each clean batch walks it back down. Only a batch at least half the size of the largest seen is judged slow or moves the baseline, so a small remainder batch is neither misread as congestion nor drags the baseline down, and the baseline is never lowered by a batch that ran under a backoff delay. A vector tree that stays throttled for 60 seconds while the delay is held at its ceiling is not moved by indexing (a materialiser drain-lag minimum is the usual cause), so it stops counting as congestion until it clears or worsens; the WAL still paces throttled appends itself (issue #3456). A saturated vector tree holds the next batch for up to 30 seconds, an in-flight `repocontext_search` or `repocontext_context` call holds it for up to 2 seconds, and after each work slice the drain rests. While a foreground request is open or the drain is backing off, the approximate-index build defers its slices (at most 15 phase ticks in a row) and the self-index grain postpones a due coverage-digest audit (at most 12 sweeps in a row), so both are slowed and never starved. What the pacer is doing is reported as `pacing` on `repocontext_index_status`; see [Adaptive pacing](tools.md#adaptive-pacing).

| Variable | Default | Purpose |
|---|---|---|
| `LATTICE_REPOCONTEXT_PACING` | `true` | Whether the pacer is on. `false` restores back-to-back batches with no delay, yield, rest, or deferral. An absent or unrecognised value falls back to `true`. |
| `LATTICE_REPOCONTEXT_PACING_SLICE_SECONDS` | `60` | How long the drain works before it rests. `0` switches the duty cycle off (batches are still delayed under congestion). |
| `LATTICE_REPOCONTEXT_PACING_REST_SECONDS` | `5` | How long the drain rests after each work slice. `0` switches the duty cycle off. |
| `LATTICE_REPOCONTEXT_PACING_MAX_DELAY_SECONDS` | `5` | The ceiling on the congestion-driven inter-batch delay. |

The next variables are the kill switches for the approximate index's own housekeeping, which default on, and the cadence of its build sweep. They are documented in full under [Scheduling the approximate index build](semantic-search.md#scheduling-the-approximate-index-build):

| Variable | Default | Purpose |
|---|---|---|
| `LATTICE_REPOCONTEXT_ANN_INDEX_SCHEDULING` | `true` | Whether the approximate index build is scheduled by its durable, reminder-anchored coordinator - which is what lets a restored volume converge to a serving index with no client traffic at all, and what resumes a build interrupted by a process death. Set `false` and no index is built at all: every semantic query is answered by the exact scan with complete recall, within the bounds described under [When the exact fallback is declined](semantic-search.md#when-the-exact-fallback-is-declined). An absent or unrecognised value falls back to `true`. |
| `LATTICE_REPOCONTEXT_ANN_INDEX_RECLAMATION` | `true` | Whether an index that has just reached `Ready` retires the sibling prefixes of its own repository whose embedding-space fingerprint is no longer live. A model or dimension change otherwise leaves the previous index resident forever. Set `false` to keep a superseded space for a deliberate roll-back. An absent or unrecognised value falls back to `true`. |
| `LATTICE_REPOCONTEXT_ANN_SWEEP_INTERVAL_SECONDS` | `900` | How often the build sweep re-arms every registered repository's coordinator. Floored at 60 seconds: a shorter value is raised to the floor, and the startup line says so rather than leaving the setting to look ignored. |

> **The sweep cadence is deliberately not part of the matched set above.** It used to be: the sweep took its interval from `LATTICE_RECONCILE_INTERVAL_SECONDS`, so raising that variable to quiesce walk load - a reasonable action, with nothing in its name to suggest otherwise - throttled index arming by the same factor. That is worse than a slow sweep. Two things arm a coordinator, this sweep and the self-index grain finishing a vectorising pass; a converged repository whose index was never built has no vectorising pass to finish, so the sweep is its **only** arming path, and the vectorising pass was paced by the reconcile interval too. Raising it did not slow one path of two, it slowed the only two there are. The index then serves nothing while the retrieval counter records `state="bootstrapping"`, which at the metric is indistinguishable from a genuine index defect. `LATTICE_REPOCONTEXT_ANN_SWEEP_INTERVAL_SECONDS` defaults to 900 seconds, which is the reconcile interval's own default, so a host that configures neither variable sweeps at exactly the cadence it always did.

The next variables bound how long the approximate index may hold its build coordinator's turn while it opens and ingests. An absent or malformed value falls back to the default:

| Variable | Default | Purpose |
|---|---|---|
| `LATTICE_REPOCONTEXT_ANN_OPEN_SLICE_BUDGET_SECONDS` | `5` | Wall-clock ceiling on one attempt to open (restore) the durable index. A stopped attempt banks what it walked and the next continues past it, so this slices one long open into short ones. `0` removes the bound. A value above about 49.7 days (the longest wait a timer accepts) is held at that ceiling. |
| `LATTICE_REPOCONTEXT_ANN_OPEN_SLICE_MAX_EXTENSIONS` | `6` | How many further open-slice budget periods an open slice that has banked nothing may take before the budget fires anyway. `0` reproduces the elapsed-only bound. |
| `LATTICE_REPOCONTEXT_ANN_INGEST_SLICE_BUDGET_SECONDS` | `5` | Wall-clock ceiling on one ingest slice of the build, so the coordinator's keep-alive reminder and arming calls are answered while a build runs. `0` removes the bound, leaving the 4,096-vector slice batch as the only one. A value above about 49.7 days (the longest wait a timer accepts) is held at that ceiling. |
| `LATTICE_REPOCONTEXT_ANN_OPEN_MAX_CONSECUTIVE_REFUSALS` | `12` | Consecutive admission refusals after which the open declares itself terminally saturated. Declaring does not stop retrying. `0` removes the count bound. |
| `LATTICE_REPOCONTEXT_ANN_OPEN_REFUSAL_TERMINAL_SECONDS` | `600` | How long an unbroken run of admission refusals may last before the same terminal state is declared, whichever bound is reached first. `0` removes the elapsed bound. |

Further variables bound resources whose defaults come from a runtime fact or a fixed assumption rather than from the deployment's real limit, so a constrained container can state the limit it actually has:

| Variable | Default | Purpose |
|---|---|---|
| `LATTICE_WAL_MAX_CONCURRENT_REPLAYS` | `0` (the CPU-derived ceiling) | The per-silo ceiling on concurrent activation-time leaf WAL replays. Each permit admits one whole-readable-window replay holding multi-MiB buffers, so although the default ceiling is derived from CPU figures the gate behaves as a memory admission gate: the resource a reactivation storm exhausts first is managed memory, not CPU (issue #2784). `0` selects the library's CPU-derived ceiling, the **lesser** of `Environment.ProcessorCount` and the container's enforced cgroup CPU grant. This host pins it rather than following the library default, which since issue #5877 is `-1` (auto: 32 replays on a remote WAL store), because this host's grain store serialises writes, where more permits only lengthen every hold (issue #3921). Accepts `auto` or an integer 0-256; anything else fails startup rather than being silently ignored. `auto` defers to exactly the same derivation as `0`, and exists so that a deployment can state that it *meant* to derive - `0` reads as a pinned zero to anyone scanning the file, which is not what it does. |
| `LATTICE_MAX_LOCK_LEASE_SECONDS` | `1800` | The ceiling this host clamps every named-lock lease to, including the claim leases agents take through `repocontext_claim`. It bounds how long a crashed holder can pin an item while still covering a full build-and-test cycle. Accepts 30-7200; anything else fails startup. |
| `LATTICE_REPOCONTEXT_STOP_GRACE_PERIOD` | `120s` when unset; this sample declares `240s` | The container grace period this deployment grants between `SIGTERM` and `SIGKILL`, declared to the process that has to fit inside it. The host derives its shutdown budget from it (75% of the grant, or all but a two-second unwind reserve, whichever is smaller), so the sample's declared `240s` yields a 180s budget and the `120s` default yields 90s. Accepts a positive number of seconds up to `3600`, with an optional `s` suffix; compound forms such as `1m30s` are refused rather than misread, and so is a grant of two seconds or less, which leaves no budget once the reserve is taken. It must equal the `stop_grace_period` on the same service - see [Where the budget comes from](#where-the-budget-comes-from-and-why-it-is-not-a-free-parameter). |

> **You no longer need to set the replay ceiling beside your CPU limit.** `Environment.ProcessorCount` honours a container CPU quota only while `DOTNET_PROCESSOR_COUNT` does not override it, and that variable takes precedence over the quota-derived value. A container granted 6 CPUs whose environment also carries `DOTNET_PROCESSOR_COUNT=16` therefore used to size this gate at 16, not 6, with nothing inside the process able to tell the difference - the condition this sample's own compose file predicts, measured live at a 2.67x oversubscription. The library now reads the enforced cgroup quota itself and takes the **lesser** of the two figures, so the default follows the grant without an operator declaring anything, and it does so adaptively rather than being pinned to whatever the grant was on the day it was written (issue #2816). Pinning this variable is still honoured and still supersedes both figures, but it is now an override rather than a requirement, and a pinned value has the usual hazard of silently diverging from a `cpus` limit that later changes. The host logs the resolved ceiling once at startup alongside the configured option, the `Environment.ProcessorCount` the runtime reported, and the CPU grant it read, so the effective figure and any disagreement between the two inputs can be read off the log instead of inferred from the host's vCPU count.

An opt-in family of `LATTICE_REPOCONTEXT_GIT_*` variables switches a repository from the mounted workspace to a git remote; see [Index source strategies](#index-source-strategies).

### Garbage collection on a multi-GiB heap

This host's steady-state working set is measured in GiB, and Workstation GC is the wrong collector at that size. Workstation GC collects a single heap and its blocking gen2 phases are effectively single-threaded, so one collection walks the whole heap on one thread with every other thread in the process suspended. A deployment of this host at about 11 GiB resident, held on Workstation GC by an explicit `DOTNET_gcServer: "0"` in its compose overlay, had the runtime attribute a **252 second** pause to the collector, against a 30 second Orleans request timeout.

| Variable | Default | Purpose |
|---|---|---|
| `DOTNET_gcServer` | unset, which runs **Server** GC: the host is built with the ASP.NET Core Web SDK, which writes `System.GC.Server: true` into its `runtimeconfig.json` | `1` selects Server GC, which collects several heaps in parallel; `0` forces Workstation GC. |
| `DOTNET_GCHeapCount` | one heap per processor | Bounds how many heaps Server GC creates. **Read as hexadecimal** - see below. Inert under Workstation GC (`DOTNET_gcServer=0`); because this host defaults to Server GC, it applies whenever `DOTNET_gcServer` is unset or `1`. |

Neither is set in the base compose file, because the right heap count is a property of your CPU grant rather than of any file in this repository. Left unset, the base sample therefore runs Server GC with a heap count the collector chooses for itself; the effective-configuration report below states which (`GC.Mode`, `GC.HeapCount`). The sample's tuning overlay (`docker-compose.tuning.yml`) does set both on the `repocontext` service - `DOTNET_gcServer: "1"`, and a `DOTNET_GCHeapCount` it refuses to start without - taking the heap count from the CPU grant that `scripts/New-TuningEnv.ps1` derives for that service on this host.

> **`DOTNET_PROCESSOR_COUNT` cannot double as the heap count.** Server GC sizes its heap count from the processor count, which is exactly what `DOTNET_PROCESSOR_COUNT` overrides - the same variable the replay ceiling above discusses. That variable may legitimately be pinned **above** the container's CPU grant for the thread pool's sake, and reusing it as a heap count would then create one heap per phantom processor on a heap already near its ceiling. One variable, two jobs, opposite requirements. `DOTNET_GCHeapCount` separates them: derive it from the container's actual CPU grant, independently of `DOTNET_PROCESSOR_COUNT`, and leave the processor count to the pools that genuinely want it.

> **Write the heap count in hexadecimal.** The collector reads its numeric **environment variables** as hex, while the same settings in `runtimeconfig.json` are decimal. `DOTNET_GCHeapCount=10` therefore asks for **16** heaps and `=16` asks for **22**, silently and with no error. Values below `10` read identically either way, which is what makes this easy to miss on a small box and then get wrong on a large one. Prefer an explicit `0x` prefix.

Verify rather than assume. The effective-configuration report states `GC.Mode`, `GC.HeapCount` (the figure the collector **resolved**, not the one declared), the process's memory ceiling, and the accumulated `GC.GetTotalPauseDuration`, and it raises a `GC HAZARD` **warning** when the process runs Workstation GC against a large ceiling, when a heap count is declared under Workstation GC and is therefore inert, or when the resolved heap count disagrees with the number that was written. Grep the log for `GC HAZARD`.

**The claim is narrow on purpose.** Server GC with a bounded heap count removes the class of pause that is multi-minute, process-wide, and attributed to the collector by the runtime itself. It is not a general remedy for stalls: measurement of the same container found collector pauses accounted for under a third of long-silence time and did not explain its largest timeout burst at all. A stall the runtime does not attribute to the collector needs its own diagnosis, and `GC.GetTotalPauseDuration` is the quantity to reach for rather than gaps between log timestamps.

### Thread pools on a CPU-limited container

The collector is not the only pool sized from a number that a CPU limit does not constrain. The `embedder` service in the same sample sizes its ONNX Runtime intra-op pool - the threads that parallelise a single inference - and its own default reads the **host core count** while ignoring the cgroup quota entirely.

| Variable | Default | Purpose |
|---|---|---|
| `EMBED_INTRA_THREADS` | derived from the enforced cgroup CPU quota | Sizes the ONNX Runtime intra-op thread pool. Accepts `auto` or a non-negative integer; `0` hands the decision back to ONNX Runtime, and `auto` derives from the grant deliberately. Leaving it **unset** also derives. A value that is present but unusable - a negative number, a non-number, a typo of the token - fails startup rather than deriving, because absence and a typo are different facts about a deployment and deriving from both makes them indistinguishable (issue #2887). |

It is not set in the base compose file, for the same reason the heap count is not: the right value is a property of your CPU grant rather than of any file in this repository. Left unset, the embedder reads the quota itself, which is the recommended configuration. The tuning overlay does declare it, and refuses to start without it, using the embedder CPU grant that `scripts/New-TuningEnv.ps1` derives for this host.

**The cost of getting it wrong is worse than proportional.** Measured on a 4.0-CPU grant (`cpu.max = "400000 100000"`) on a 16-core host: an intra-op pool of **16**, a 4x oversubscription, with the kernel throttling **296 of 298** consecutive scheduling periods and the pool accumulating **346.3 CPU-seconds stalled against 118.8 CPU-seconds run**. The arithmetic behind that ratio is elementary once written down: sixteen threads drain a 400ms quota in 400/16 = **25ms** of wall time and are then frozen for the remaining **75ms** of the period, predicting 75:25 = **3.0** stalled per unit run against **2.91** measured, within 3%. Throughput does not merely fall by the oversubscription ratio, because ONNX Runtime synchronises its intra-op threads at **every operator boundary** and a transformer inference crosses hundreds of them; a freeze landing mid-barrier stalls the whole operator rather than one thread. The observed embedding rate was 1.8 files per minute, projecting roughly 77 hours for a single 8,315-file checkout.

> **`DOTNET_PROCESSOR_COUNT` cannot double as the thread count either.** This is the same variable, doing a third job with a third set of requirements. Whenever it is set on the `repocontext` service - the tuning overlay declares it there by name only, so it is absent unless your environment or `.env` supplies a value - it **overrides** `Environment.ProcessorCount` and wins over the quota, and copying that service's environment block onto the embedder - an entirely ordinary thing to do - would silently restore the oversubscription. The embedder reads `/sys/fs/cgroup/cpu.max` directly and is immune to it, and the WAL replay gate now does the same (issue #2816); this variable remains the hazard for every pool that does **not**. When the two disagree the embedder logs a `CPU GRANT MISMATCH` warning naming both figures and the resulting factor, because a process that believes it has sixteen processors under a four-CPU grant will oversubscribe **every** pool sized from that belief.

**Deriving it, if you choose to declare it.** Use the container's actual CPU grant, rounded **up**: `cpus: "4.5"` becomes `5`. That matches what .NET itself reports for the same limit, so the declared pool never disagrees with the runtime in the unsafe direction. Do not use the host core count, and do not use `DOTNET_PROCESSOR_COUNT`.

> **A declared value does not follow the grant.** If you later change `cpus` and leave `EMBED_INTRA_THREADS` pinned, the pair silently diverges and nothing in the container will object - the number is no longer wrong in a way any single file reveals. That is the entire hazard of pinning one, and it is why the derived default is recommended. The same reasoning is why `LATTICE_WAL_MAX_CONCURRENT_REPLAYS` is no longer something the base sample asks you to declare; the tuning overlay still pins it, to the CPU grant `scripts/New-TuningEnv.ps1` derives, and refuses to start without one. If you do pin either, keep it beside the `cpus` limit so the two are checkable against each other, and prefer `auto` over the derived default's numeric equivalent when what you mean is "derive": `auto` reaches the same number while recording that the derivation was chosen rather than inherited.

Verify rather than assume. The embedder states its resolved intra-op count once at startup, marked `DECLARED` when an operator supplied it and `DERIVED` when it did not, so the effective figure can be read off the log rather than inferred from this file. Reading a compose file tells you what was written; only the log tells you what the process resolved.

### Reading the effective configuration off the log

The container's real settings arrive partly from files this repository does not track - the per-host `.env` that supplies the tuning overlay's derived values, and any machine-local override - so reading this repository does not tell you what a running process resolved. The host therefore states its own resolved configuration once at startup, on the `Repository-context effective configuration:` prefix, and that report supersedes any file when the two disagree:

- a summary line counting the settings, how many differ from the host default, how many were not declared at all, and how many supplied `LATTICE_` variables nothing reads;
- one line per setting, carrying the value this process resolved, marked `[OVERRIDDEN...]` when it differs from the host default;
- a `SCOPE:` line, described below;
- one line per supplied variable recognised only by a family prefix (a `LATTICE_REPOCONTEXT_GIT_*` member), with its value withheld;
- a **warning** per supplied `LATTICE_` variable that nothing in this host binds;
- a **warning** per hazardous garbage-collector configuration, prefixed `GC HAZARD`.

The same reporter then states, at warning level and on its own `Repository-context memory durability:` prefix, where agent memory lives and what does and does not protect it; see [Memory durability](memory-durability.md).

Grep the log for `SUPPLIED BUT NOT READ` to find a variable an operator set that never reaches anything - the silent failure that motivated the report. Values are printed through an allowlist, so a key that is not classified as safe to print renders as `<redacted: unclassified>` rather than leaking; a variable matched only by a prefix renders as `<withheld: matched by prefix only>`, because the host recognises the family without having verified that member individually.

**The report covers one input channel, and says so.** The `SCOPE:` line states that it covers settings resolved from the process environment - the `LATTICE_` variables plus the `DOTNET_` garbage-collector variables - together with the runtime facts stated as such (`Environment.ProcessorCount` and the collector's resolved mode, heap count, memory ceiling and pause total), and that it does **not** cover `LatticeOptions` configured in code through `ConfigureLattice` - `WalRetention` among them - nor any value supplied through some other channel. So a setting absent from the report is a setting outside its scope, not a setting proven unset. Read a silence that way and nothing else in the report has to be qualified by hand.

**Every value states where it came from, and a runtime fact is not a setting.** A value an operator supplied is marked `(DECLARED)`; a value nothing supplied is marked `(DEFAULTED, not declared)` and must not be read as configured; an observation such as `GC.Mode` or `GC.HeapCount` is marked `(RUNTIME FACT, not a declared setting)`, so nobody goes looking for a variable of that name. The distinction is load-bearing for the collector lines in particular: a resolved heap count of `6` says nothing about whether `DOTNET_GCHeapCount` was set, and the two lines together are what let you tell a declaration that was applied from one that was misread or ignored.

The set of keys the report treats as read is derived, not restated: the package publishes them as `RepoContextEnvironmentVariables`, whose `All` and `Prefixes` are built from the option classes' own constants, and the host folds that set into its own. A key added to an option class and published there is covered by the report without a second edit, which is what stops the two drifting apart.

## Registering repositories at runtime

The container mounts a broad parent directory read-only at `LATTICE_WORKSPACE_ROOT` (default `/workspace`) and lets the MCP client decide which repositories under it to index - no repository path is baked into the container's configuration. The client drives this with these tools:

- `repocontext_add_repo` - registers a repository under the workspace and starts ingesting it (walk, digest, reconcile). This is the workspace-mode onboarding tool; it supersedes `repocontext_bootstrap`, which is not exposed in the container. Supply `path` (for example `/workspace/my-repo`); omit `repoId` to derive it from the final path segment. By default it honours the repository's `.gitignore` files (pass `respectGitignore=false` to index untracked files too) and drops files that look binary (pass `excludeBinary=false` to ingest blobs too); `includeGlobs` and `excludeGlobs` narrow the walk further. Ingestion runs asynchronously off the request thread and returns a `Running` snapshot at once, so poll `repocontext_index_status` for the same `repoId` to follow it to completion; a dropped client stream never aborts the run, and an interrupted one resumes after a restart. Re-adding the same repository is idempotent - only changed files are updated and deleted ones pruned.
- `repocontext_index_status` - reports a repository's indexing progress (lifecycle status, current phase, file, chunk, symbol, and content-projection counters, the reset's tree and entry counters, the cumulative index-run count `attempt` (run starts - every reconcile and back-fill adds one - not retries), timing, any failure reason, and a live `pacing` reading while the run is `Running`), so an agent can watch an `add_repo` pass complete or diagnose a failure. A repository that was never onboarded reports `status=None`.
- `repocontext_list_repos` - lists every registered repository with its last-ingested marker, recorded file count, and `embeddedVectorCount` (the count of sources whose embedding has landed, derived from a walk of the durable vector-membership tree, so a restart re-derives it rather than losing it; sources include files, captured symbols, and embedded memory entries, so the count can exceed the file count once symbols or memory are embedded), so an agent can discover what is queryable and how far semantic coverage has progressed before recalling, scanning, or searching. Counting exactly means walking the whole membership tree, so the listing never does it inline: it serves the last completed walk, omits the field until one completes (which is not the same answer as `0`), and sets `embeddedVectorCountPending` while a refresh is outstanding - which it will be for most of an active ingest, since every membership write supersedes the previous figure. `embeddedVectorCountAsOf` carries the UTC start of the completed scan behind that count, remains unchanged while refreshing, and is absent until a scan completes. Its age exposes lag without scanning inline or replacing the source tally with an ANN passage count. `filesEmbedded` on `repocontext_index_status` instead counts stored-file work accumulated across resumed drives, remains monotonic for the same `attempt` and `startedAt`, and resets for a fresh job. Each row also reports `indexedRoot`, the absolute path the repository was indexed from, because a repository id does not imply a root - it defaults to the final segment of that path but may be supplied explicitly, and in a worktree the base repository is what is indexed. Without it, a correct index and a wrongly-rooted one are indistinguishable from outside (#2617).
- `repocontext_remove_repo` - forgets every record for a repository (structural nodes, symbols, content projection, memory, and vectors). The working tree on disk is never touched.
- `repocontext_reset_index` - drops a repository's code index and every derived plane but keeps its durable memory and its place in the listing, so a wedged or stale index is repaired without losing notes; a following `repocontext_add_repo` rebuilds it. The sweep is bound to the host rather than to the call, so a call that times out or drops does not cancel it: it reports itself through `repocontext_index_status` as `Running` in phase `Resetting` (with the tree and entry counters above advancing), then `Completed` or `Failed`. See [Tools](tools.md#workspace-mode-tools).

Every path passed to `repocontext_add_repo` is resolved to its real on-disk location - defeating both `..` traversal and symlink escape - and must sit inside `LATTICE_WORKSPACE_ROOT`; a path outside it is refused. Mounting the workspace read-only means the container can never mutate the code it indexes.

A repository configured to be sourced from a git remote is not registered this way at all: it is declared in configuration, onboards itself, and is refused by `repocontext_add_repo` so a mounted path can never shadow the configured remote. See [Index source strategies](#index-source-strategies).

## Index source strategies

Where a repository's content comes from is a per-repository choice between two strategies.

The **mounted workspace** is the default and is what every section above describes: a client registers a path under `LATTICE_WORKSPACE_ROOT` and the background reconcile walks that tree. The **git source** is opt-in and hub-only: the host is told a remote url and a ref, fetches it into a staging work tree, and indexes the commit that ref resolved to. The two are mutually exclusive per repository - a git-sourced repository is refused by `repocontext_add_repo` with a clear error, so a mount can never silently shadow the configured remote.

| | Mounted workspace (default) | Git source (opt-in) |
|---|---|---|
| Where the truth lives | Outside the host: whoever mounts the volume decides what is indexed, and two hosts can mount divergent content. | In the host's own configuration - a remote url plus a ref - so the declared truth is verifiable and identical everywhere it is deployed. |
| What a generation is anchored to | Nothing. "Which revision am I serving?" has no answer. | The resolved commit SHA, reported by `repocontext_list_repos` as `indexedCommit`. |
| How the change set is computed | A directory walk with modification-time pruning plus a periodic full sweep. | A diff of the new commit's tree against the stored per-file digests. No walk. |
| How a delete is detected | Inferred from absence on disk, so an unmounted or half-synced volume looks like a mass deletion. | Read exactly from the commit's change set. |
| What it needs | A read-only bind mount. | Reach to a git remote, plus credentials unless the remote is anonymous. |
| What a pass costs | A stat of every file in every directory the prune cache cannot skip, on every reconcile. No network, and no second copy of the tree. | A shallow fetch and a SHA comparison. A refresh that finds the ref unmoved does no walk, no read, and no write at all - but the staging work tree means the repository is on disk twice. |
| How fresh it is | Whatever is on the volume right now, uncommitted work included, within the reconcile bound. | The tracked ref as last fetched. Work that is uncommitted, or committed but not pushed to that remote, does not exist to it. |
| What it serves | Any content: a local dev loop, non-git trees, air-gapped hosts, and work in progress. | Any reachable git remote at a committed ref - a hosted forge, or a bare repository on local disk. |
| Cluster role | Any. | Hub only; on a spoke the strategy is inert, as the whole index pass is. |

Neither strategy changes what the retrieval tools see. A git-sourced repository is recalled, scanned, searched, and bundled exactly like a mounted one; only how its records get there differs.

### Choosing a strategy

Pick by which of two properties matters more for that repository.

- **Mount the workspace when freshness is the point.** A dev loop in which an agent must see the file you just saved - before it is committed, let alone pushed - only works on a mount. That is the common case for a single-node, local-first deployment, and it is why the mount is the default.
- **Source from git when a verifiable revision is the point.** A shared or multi-replica host gains three things a mount cannot give it: every replica can name the commit it is serving, deletes are read from the commit rather than inferred from absence on disk, and the declared truth lives in the host's own configuration rather than in whoever mounted the volume.

The two cost profiles differ, but cost is rarely the deciding factor and should not be read as the headline. A git source does replace a per-reconcile directory walk with a fetch and a SHA comparison, so a repository that is idle most of the time settles into a cheaper steady state: an unchanged ref costs one shallow fetch and nothing else. It is not free, though - it needs reach to the remote on every refresh, and the staging work tree means the repository occupies disk twice. Treat the reduced walk as a secondary benefit of choosing a git source for the reasons above, never as a reason to give up a dev loop that has to see uncommitted work.

The choice is per repository, so nothing forces one strategy for the whole host: a host can mount the tree it is actively editing and source a stable dependency from its remote.

### Configuring a git source

The feature is inert until `LATTICE_REPOCONTEXT_GIT_REPOS` names at least one repository. Listing a repository there is the whole opt-in: it registers the git strategy, refuses the mount path for that repository, and starts the refresh loop.

| Variable | Default | Purpose |
|---|---|---|
| `LATTICE_REPOCONTEXT_GIT_REPOS` | (unset) | Semicolon- or comma-separated repository ids to source from git. Absent or blank leaves every repository on the mounted-workspace default and the whole subsystem inert. |
| `LATTICE_REPOCONTEXT_GIT_STAGING_ROOT` | a `lattice-repocontext-git` directory under the system temp path | The directory staging work trees are created under. Point it at a writable volume with room for a shallow checkout of every configured repository. |

Every remaining setting is per repository. The repository id is folded to an upper-case identifier - non-alphanumeric characters become `_` - so a repository named `my-repo` reads `LATTICE_REPOCONTEXT_GIT_MY_REPO_URL`:

| Variable (suffix) | Default | Purpose |
|---|---|---|
| `_URL` | (unset) | The remote url to fetch from. A repository declared without one never indexes: it fails closed rather than falling back to a mount. |
| `_REF` | `refs/heads/main` | The ref to track. A bare `main` or `v1.2.0` is qualified to a branch ref; pass `refs/tags/v1.2.0` to track a tag. |
| `_DEPTH` | `1` | Shallow-fetch depth, clamped to 0-100000. `0` means a full-history fetch. |
| `_REFRESH_SECONDS` | `300` | How often the refresh loop re-fetches the ref, clamped to 30-86400. Each pass is spaced by this plus up to `LATTICE_RECONCILE_JITTER_SECONDS` of random jitter, and starts on the first self-index tick after that. |
| `_FETCH_TIMEOUT_SECONDS` | `300` | How long a single fetch may run before it is abandoned, clamped to 10-3600. The last-good index keeps serving across an abandoned fetch. |
| `_AUTH` | `token` | The credential mode: `token` (read a per-repository token) or `anonymous` (an explicit opt-in for a public or local remote). Anonymous is never a fallback. |
| `_TOKEN` | (unset) | The read-only token or password for `token` mode. Required in that mode; without it the repository does not index. |
| `_USERNAME` | `x-access-token` | The username paired with the token. The default suits a GitHub App installation token or a fine-grained PAT. |
| `_INCLUDE` | (unset) | Semicolon- or comma-separated include globs; when set, only matching files are indexed. |
| `_EXCLUDE` | (unset) | Semicolon- or comma-separated exclude globs; a match drops a file even when it also matched an include. |
| `_EXCLUDE_BINARY` | `true` | Whether files that look binary are dropped. Set `false` to ingest blobs too. |

A minimal opt-in for a repository id of `my-repo`:

```text
LATTICE_REPOCONTEXT_GIT_REPOS=my-repo
LATTICE_REPOCONTEXT_GIT_MY_REPO_URL=https://github.com/acme/my-repo.git
LATTICE_REPOCONTEXT_GIT_MY_REPO_REF=refs/heads/main
LATTICE_REPOCONTEXT_GIT_MY_REPO_TOKEN=<read-only token>
```

A git source does not require a hosted forge. Any url git can fetch from works, including a bare repository on a local volume, and `anonymous` is the explicit opt-in for a remote that needs no credential. That keeps the commit-anchored generation and the exact delete detection on a host with no outbound network at all:

```text
LATTICE_REPOCONTEXT_GIT_REPOS=my-repo
LATTICE_REPOCONTEXT_GIT_MY_REPO_URL=/srv/git/my-repo.git
LATTICE_REPOCONTEXT_GIT_MY_REPO_REF=refs/heads/main
LATTICE_REPOCONTEXT_GIT_MY_REPO_AUTH=anonymous
```

The path is resolved inside the container, so mount the bare repository in as you would any other volume, and give the staging root somewhere writable to check out into. The trade is unchanged by the remote being local: the index still tracks a committed ref, so work that is uncommitted - or committed but not yet pushed to that remote - stays invisible until it lands there. A repository you are actively editing belongs on a mount.

### What a refresh does

Shortly after startup the host arms every configured repository's self-index grain, retrying with backoff until the cluster is accepting calls, and the grain then drives the loop from its own tick, which its keep-alive reminder keeps running: a pass starts once `_REFRESH_SECONDS`, plus up to `LATTICE_RECONCILE_JITTER_SECONDS` of random jitter, has passed since the previous one. Each pass:

1. Fetches the configured ref into the repository's staging work tree. The index is never read from a tree mid-fetch, and because the self-index grain is a singleton, a fetch already in flight is never stacked on top of.
2. Resolves the ref to a commit. If it equals the SHA the last completed generation was stamped with, the pass is a no-op - no diff, no embedding, no write.
3. Otherwise diffs the new commit against the stored per-file digests and applies exactly that add / modify / delete set. Deletes come from the commit, not from absence on disk.
4. Stamps the repository record with the resolved commit SHA. `repocontext_list_repos` reports it as `indexedCommit`, and in a hub-and-spoke topology it replicates to spokes with the rest of the index, so every replica can state the revision it is serving.

A fetch that fails, times out, or authenticates badly leaves the previous generation in place and serving; nothing is pruned on the way in. The pass is safe to repeat, so a late or duplicated trigger costs at most one no-op fetch.

### Security posture

The git source is the only part of the host that makes an outbound, credentialed call, so it is deliberately narrow:

- **Fail closed.** A repository configured for `token` auth with no token resolves no credential and does not index. It never degrades to an anonymous fetch, and never falls back to a mounted walk. Anonymous access must be asked for by name.
- **Per-repository isolation.** Credentials are resolved per repository id; there is deliberately no ambient, un-suffixed token variable that several repositories could share, so one repository's credential cannot fetch another's remote.
- **No host-file links.** Commit-tree scans exclude symbolic links, and checkout writes link targets as ordinary text rather than filesystem links. A repository contributor cannot use a tracked link to index files outside the staging checkout.
- **Never logged.** Tokens are redacted from every log line and from every error message, including the userinfo component of a remote url, so a failed fetch cannot leak a secret into a diagnostic.
- **Read-only.** The staging work tree is a fetch-and-checkout cache. Nothing is ever pushed, and the staging root is the only path the git source writes to; it does not confine the rest of the host, which still writes its data root and, when configured, the memory archive.
- **Hub only.** On a spoke, the whole index pass is inert, so a spoke performs no fetch and needs no credential.

Mounted-file scans sniff the leading binary window and hash content incrementally with fixed-size scratch space; unchanged legacy SHA-256 digests are preserved. File embedding reads at most 64 Ki characters with BOM-aware decoding, rather than loading a whole file before truncating it. These bounds prevent a large source file from choosing the scanner's managed allocation or the embedding reader's memory footprint; they are not limits on total repository size or on the git transport's native allocations.

The credential lookup sits behind a small provider seam. The shipped provider reads the per-repository environment variables above; a host that would rather mint short-lived GitHub App installation tokens can replace it without touching the fetch, diff, or indexing paths.

## Background reconcile and change detection

Once a repository is onboarded, its self-index grain keeps it converged without any client call. On the first tick after `LATTICE_RECONCILE_INTERVAL_SECONDS`, plus up to `LATTICE_RECONCILE_JITTER_SECONDS` of random jitter, has passed since the previous reconcile, it re-drives an idempotent reconcile that walks the tree, diffs it against the stored structural records, and applies exactly the delta - so files added, edited, and deleted on disk are picked up automatically. The reconcile is single-flight and each tick is a fresh grain turn, so re-driving on completion polls for the previous run rather than recursing; a short `LATTICE_RECONCILE_INTERVAL_SECONDS` therefore makes it near-continuous, bounded only by the tick.

To keep that cheap on a large tree, the background reconcile uses **directory-modification-time pruning**: a directory whose modification time is unchanged since the previous walk carries its known files forward without re-stating them, while every subdirectory is still descended so a nested structural change is never missed. Adding, renaming, or deleting a file bumps its directory's modification time, so those changes defeat pruning and are caught on the next reconcile. An in-place content edit that leaves the directory's modification time untouched is invisible to pruning, so it is caught by the periodic full sweep instead: every `LATTICE_FULL_WALK_INTERVAL_SECONDS` a reconcile ignores the prune cache and stats every file. That deadline is enforced by **counting reconcile passes**, not by reading a clock. The distinction matters because the reconcile is single-flight: the real gap between two walks is the larger of the configured spacing and the previous pass's own duration, so on a repository whose pass runs longer than its spacing a wall-clock deadline is already past on arrival every single time, forcing a full walk on every pass and leaving the prune cache written but never read. Counting passes holds the bound however long a pass takes. The interval is converted once, by dividing it by the widest scheduled spacing - `LATTICE_RECONCILE_INTERVAL_SECONDS` plus `LATTICE_RECONCILE_JITTER_SECONDS` - rounding up, and clamping to at least one pass; the shipped defaults give 3 passes, so 2 reconciles in every 3 prune. Setting the interval at or below one reconcile spacing clamps it to a single pass, which reproduces the old "full walk every time" behaviour deliberately rather than by accident. Worst-case detection latency for a pure in-place content edit is therefore that many reconciles, which is the configured interval or longer in wall clock. The first walk after a process start is always a full one, so a restart re-establishes an exact baseline.

The same pass counting spaces out the **embedding gap scan**. Beyond structural convergence, a pass also re-probes files it decided were unchanged, looking for one whose structural record is committed but whose vector never landed. That probe used to cost two membership reads per indexed source, which once a repository was converged made it by far the most expensive thing a pass did while reliably finding nothing. It now reads the per-page vector-coverage digest instead - a fixed 257 rows whatever the corpus size - and the membership probe survives only as the fallback for a digest that has not been built yet. It runs every `LATTICE_EMBEDDING_GAP_SCAN_INTERVAL_SECONDS`, likewise counted in passes. Two safeguards mean the spacing costs no healing latency: a repository that has never yet been observed gap-free is probed on every pass until it is - unless its last scan could not measure coverage at all (a failed or gate-pruned membership probe, or embed work deferred under saturation), in which case it falls back to the periodic cadence rather than escalating on an unknown (issue #3340) - and the self-index grain's continuous out-of-band paged gap sweep - which is already incremental and bounded - forces an immediate in-pass scan on the very next reconcile the moment it finds one, rather than waiting for the cadence.

Pruning is applied only to this background reconcile. An explicit `repocontext_add_repo` onboarding (or re-onboarding) always runs a full, exact walk, so an agent that re-adds a repository observes the current on-disk state immediately rather than within the full-walk bound.

Everything in this section describes the mounted-workspace strategy. A git-sourced repository never walks a directory and never prunes by modification time: its loop is the fetch-and-diff cycle in [Index source strategies](#index-source-strategies), where the change set - deletes included - comes from the commit itself.

## Memory-only mode

Setting `LATTICE_REPOCONTEXT_SOURCE_INDEXING=off` turns file and symbol indexing off completely while leaving durable agent memory fully available: `repocontext_remember`, `recall`, `update`, `forget`, `scan`, `list_topics`, and `neighbors` behave exactly as before, and memory entries are still embedded, so `repocontext_search` ranks them semantically. `repocontext_context` reports the same retrieval path, but it packs only file-backed hits, so on a memory-only repository it returns an empty bundle.

What changes is the index pass. Every pass - the one `repocontext_add_repo` starts and every periodic reconcile after it - skips the walk, the structural, symbol, content and cross-reference reconcile, and the file and symbol embedding arms, and runs only the memory embedding arm. Specifically:

- `repocontext_add_repo` still validates its `path` and registers the repository, stamping its marker with a file count of `0`, so the repository is listed and its memory is embedded. It never reads a file under that path.
- The periodic reconcile keeps running at `LATTICE_RECONCILE_INTERVAL_SECONDS`, because it is what embeds memory written since the previous pass.
- A pass whose memory is unchanged since the last one does not re-read the embedded-memory-key markers: it fingerprints the live memory entries it walks and, when the fingerprint matches the one the last complete marker scan was read against, reuses that marker set and skips the orphan sweep. Any write, `forget`, time-to-live expiry, or replicated change alters the fingerprint and forces a full rescan and sweep on that pass. An unchanged repository is still rescanned once every `LATTICE_FULL_WALK_INTERVAL_SECONDS`, which bounds drift no fingerprint can see, such as a marker written by another silo, and a reset discards the reused set. This applies to the memory arm whatever the source-indexing setting, and is most visible here because the memory arm is the whole pass.
- The self-index grain stops probing file-embedding coverage: the coverage-digest audit and the paged gap sweep do not run, because there is no file corpus to keep embedded.
- A git-sourced repository is never fetched; its pass is the same memory-only pass.

The switch **stops new source indexing; it does not delete an existing code index**. Records left by an earlier run stay on disk and stay costly - tombstone compaction walks still activate their leaves, and semantic and keyword search still page them in. To drop them, run `repocontext_reset_index` on each repository after switching: it removes the code index and every derived plane and preserves memory, and because a memory-only pass never re-walks, the code index stays gone. Re-run `repocontext_add_repo` afterwards so the repository's marker is re-stamped. Turning the switch back on and re-adding a repository rebuilds its code index from the working files.

In the sample container, set `REPOCONTEXT_SOURCE_INDEXING=off` in `samples/RepoContextContainer/.env`; the compose file passes it through.

## Agent-memory backup and recovery

Agent memory is the one tree in this container that **cannot be rebuilt from anything**. The structural, symbol, content, and vector trees are all derived from the workspace: delete them and a re-onboard reproduces them exactly. The `repo-context-memory` tree holds what agents decided, learned, and agreed - captured through `repocontext_remember` across many sessions - and there is no source to re-derive it from. Its loss is permanent.

It has been lost. A routine `docker compose down -v`, intended only to clear the code index before a benchmark run, removed the `repocontext-data` volume and with it several hundred durable memory entries written across many sessions. Nothing was recoverable, because nothing had been copied anywhere. That is what this section exists to prevent, and it is why the arrangement below is shaped the way it is rather than the obvious way.

### What is captured, and where it goes

The host captures **only** the `repo-context-memory` tree, scoped by name. The schedule is per-scope and deliberately never global: a global schedule would also capture the code-index trees, which are orders of magnitude larger and are rebuildable from the workspace, so the sink would fill with the one thing that does not need protecting while retention aged out the one thing that does.

Backups go to a **dedicated Azurite blob service on its own storage**, separate from the primary cluster volume. The sample compose file declares it as `azurite-backup-sink`. Backup is **off unless an external sink is configured**: with no `LATTICE_BACKUP_BLOB_CONNECTION_STRING` the module registers nothing at all. This is not a convenience default. The library's in-cluster sink stores backup payload inside the very store being captured, so enabling backup against it would produce captures that succeed, report success, and are destroyed by the same gesture that destroys the source. The host also checks the property rather than inferring it from configuration: if the sink it actually resolved reports itself non-durable, it says so at `Error` level and in the health line, because a container that is backing itself up into itself is not protected and should not read as though it is.

| Variable | Default | Purpose |
|---|---|---|
| `LATTICE_BACKUP_BLOB_CONNECTION_STRING` | unset | The external blob sink. **Unset means no backup at all.** Never printed in the effective-configuration dump, because it carries an account key. |
| `LATTICE_BACKUP_ENABLED` | unset | Set to `false` to disable backup while leaving the connection string in place. |
| `LATTICE_BACKUP_CONTAINER` | `orleans-lattice-backup` | The blob container backups are written to. |
| `LATTICE_BACKUP_FULL_HOURS` | `24` | Validated (it must resolve to at least one minute) and recorded on the memory tree's backup schedule, but it does not currently drive a capture: the scheduled full capture is disabled, and the host takes one full baseline per process start and only incrementals after it. |
| `LATTICE_BACKUP_INCREMENTAL_MINUTES` | `60` | Minutes between incremental captures. |
| `LATTICE_BACKUP_RETENTION_KEEP_LAST` | `60` | Keep at least this many backups. |
| `LATTICE_BACKUP_RETENTION_MAX_AGE_DAYS` | `14` | Keep backups no older than this. |
| `LATTICE_BACKUP_RESTORE_BACKUP_ID` | unset | Restore this backup id into the memory tree at startup, before the capture cadence begins - on every start while it stays set. Setting it while backup is not enabled refuses startup. See [Restoring](#restoring-agent-memory). |

An unparseable interval is refused at startup rather than silently defaulted: a container backing up on a cadence nobody asked for, while its configuration says otherwise, is the failure this whole section is about.

The cadence is an **initial full capture, then hourly incrementals**. That order is a correctness requirement rather than a preference: manifest validation rejects an incremental whose base backup id is empty, so a full capture must exist before any incremental can be taken. The host retries the initial full with backoff until it succeeds and only then starts the incremental loop.

### What survives, and what does not

`docker compose down -v` removes **every named volume declared in the project's top-level `volumes:` block**. A backup sink stored in such a volume is therefore destroyed by the exact gesture it exists to survive - which is strictly worse than having no backup, because an absent backup is visible and a false one is not.

So the sink's storage is a **host bind mount**, which is not a project-managed volume and is not enumerated by `down -v`. In the sample it is `./backup-sink` beside the compose file unless `REPOCONTEXT_BACKUP_PATH` names another path; set that to an absolute path to place the sink outside the repository or on another disk. An `external: true` volume would also survive, and was rejected for a different reason: compose refuses to start until an operator runs `docker volume create` by hand, and a backup with a manual pre-step is precisely the backup that will not exist on the machine that needs it.

State the coverage exactly, because a broader claim than the implementation supports is how false protection gets established:

**Survives:** `docker compose down -v`; `down`; `stop`; `restart`; `rm`; an image rebuild or upgrade; `docker volume prune`; `docker system prune`; and deleting the `repocontext-data` volume by hand.

**Does not survive:** deleting the bind-mount directory on the host; `git clean -xdf` if the directory sits inside the repository; loss of the host's disk; loss of the host. **This is a same-host copy, not an off-site backup.** It defends against the destruction of the cluster, which is what actually happened, and not against the destruction of the machine. If the memory matters beyond that, copy the sink directory somewhere else on a schedule you own.

`RepoContextBackupSinkVolumeTests` asserts the survival property structurally against the compose file - that the sink's `/data` source is a host path, and that it appears in no entry of the top-level `volumes:` block - so it is checked rather than described.

That fixture is a statement about the file. To make the same statement about docker, run [`samples/RepoContextContainer/scripts/Test-BackupSinkDurability.ps1`](../../samples/RepoContextContainer/scripts/Test-BackupSinkDurability.ps1). It starts the sink alone under an isolated compose project and an isolated host directory, waits until Azurite has written its own on-disk state (so the thing being destroyed is real service state and not a file the script planted), runs `docker compose down -v`, and then checks two things: that every project-managed volume was in fact removed, and that no sink content was. Asserting the first is what stops the run passing vacuously on a `-v` that quietly did nothing. It starts one Azurite container and neither the MCP server nor the embedder, and refuses to run at all while containers from another project are up, since CPU contention from a probe can corrupt a measurement in progress.

### Is it actually backed up?

The health signal is a **positive statement about what was captured**, not a success boolean, and it names the tree:

```text
RepoContext memory backup captured tree 'repo-context-memory': last full 'b-...' at 2026-09-10T19:02:25Z
describing 412 entries; last incremental 'b-...' at ... describing 7 entries; 25 capture(s) total.
```

A success flag cannot distinguish a job that captured the memory tree from one that succeeded over an empty or wrongly-scoped selection, and this container's history is of criteria that passed through absence. So every way the statement can be true and worthless is called out explicitly in the same line:

- `WARNING: the captured scope '...' is NOT the configured scope '...'` - the capture ran against the wrong tree. A large entry count makes this the most convincing-looking form of the failure.
- `WARNING: the last full capture described ZERO entries, so it protects nothing` - the capture succeeded over an empty selection.
- `N incremental capture(s) were silently promoted to full captures` - the capture service degrades an incremental into a full when the base chain is unusable (a different capturing cluster, or WAL retention trimmed past the base). A deployment where every incremental has quietly fallen back is running, but is not doing what its configuration says.
- `WARNING: the resolved sink '...' is NOT durable` - backups are being written inside the store they protect.
- Before the first capture, the line says `captured NOTHING yet` rather than reporting enabled-and-healthy, and reports what the **sink** already holds. Those are different numbers: an unread sink and a readably-empty sink are distinguished, because after a loss the sink inventory is the only thing that can say whether anything is recoverable at all.

The backup instruments publish on the `orleans.lattice.backup` meter, which `/metrics` already exposes by prefix, so capture counts, durations, and the incremental-fallback reason are scrapeable with no extra wiring.

### Restoring agent memory

Restore from a backup is **operator-driven and explicit**. The backup path has no "restore the latest" and no automatic restore-on-empty: it restores the backup id you name, and nothing else. (The separate [memory archive](memory-durability.md#the-memory-archive) is the only mechanism that restores automatically at startup, and only when `LATTICE_REPOCONTEXT_MEMORY_ARCHIVE_DIR` is set.)

1. **Find the backup id.** The container logs the sink inventory at startup - how many backups of the memory tree the sink holds and the newest one's id - so the ordinary case needs nothing but the log. Otherwise point Azure Storage Explorer or `azcopy` at the published sink port (`11000` by default, overridable with `REPOCONTEXT_BACKUP_SINK_PORT`) and list the container.
2. **Set `LATTICE_BACKUP_RESTORE_BACKUP_ID`** to that id and restart the container.
3. **Unset it** and restart again once the restore has been confirmed in the log. Leaving it set does not clobber entries written since the capture - the restore merges by HLC, so newer writes win - but it re-applies the restore on every start, which resurrects entries deliberately deleted since that capture was taken. The host's restore log line says so.

A failed restore does **not** take the container down. It is logged at `Error` level and startup continues, because a container that refuses to start is a container an operator cannot use to investigate why the restore failed.

The restore goes through the **cold** path (`ILatticeBackupColdRestoreService`), and that is load-bearing rather than incidental. The backup catalog dogfoods the reserved `sys-backup-catalog` Lattice tree, which means it lives **inside the store being protected**. The ordinary restore service resolves a manifest from that catalog, so after a real loss it cannot find the backup - failing in precisely the disaster backups exist for. The cold path resolves the manifest and walks its base chain **from the sink alone**, bootstraps the reserved trees if they are absent, verifies the artifacts, and re-projects the catalog afterwards. It is idempotent and strictly more capable, since it also works when the catalog survived. `RepoContextMemoryBackupRecoveryTests` asserts both halves: that memory written through the MCP tools comes back intact after the entire cluster is destroyed, and that the catalog is gone in the replacement cluster while the sink still holds the manifest.

### Backup is not volume separation

Separating the memory tree's storage from the rebuildable index storage is a **different** protection, tracked separately, and neither substitutes for the other. Separation stops the routine gesture from reaching memory in the first place; backup is what you have when prevention fails, or when the loss arrives by a route prevention does not cover. Run both.

## Health probing

The runtime image is distroless and shell-less, so probing is HTTP-only - there is no shell-exec healthcheck:

- `GET /health/live` - process and silo host alive (liveness).
- `GET /health/ready` - readiness (routing), and it is the **conjunction of two independent components** on the local durability profile, **three on Azure**: the **lifecycle** phase (silo joined, activation-time WAL replay done, durable stores reachable, MCP serving), the **vector plane** having demonstrated that semantic retrieval works, and - under `DurabilityProfile.Azure` only - the **scaling-signal** health check, which the local profile never wires. A deployment with no embedder bound, and a host with no repository registered yet, both count as ready on the vector-plane component - there is no vector plane to wait for in the first case and nothing to serve in the second. This image always binds its embedding provider, though, so an unreachable companion is not the first case: it reports `keyword.vector_plane_unavailable` and holds the component down once a repository is registered. A plane whose open an admission gate keeps refusing past the declared refusal bounds (`LATTICE_REPOCONTEXT_ANN_OPEN_MAX_CONSECUTIVE_REFUSALS`, `LATTICE_REPOCONTEXT_ANN_OPEN_REFUSAL_TERMINAL_SECONDS`) is equally not ready but needs capacity rather than time; `repocontext_health` reports it as `retrievalPhase` `saturated_unavailable` rather than `building`, while the `/health/ready` component body currently prints the same not-ready line for both.

- `GET /health/backup` - whether the durable agent-memory tree is actually being captured. It is served on its own path, and its component carries neither the liveness nor the readiness tag, **deliberately**: a failing backup must not restart the container or stop MCP traffic reaching it, because that would turn a durability fault into an availability outage and would stop the very traffic that makes the memory worth protecting. It is three-valued rather than two-valued, which is the whole point - `Healthy` means a capture demonstrably happened (or that backup is switched off, which is stated in the body rather than implied by silence), `Degraded` means nothing is known to be protected yet, and `Unhealthy` means an attempt failed. **A container that has captured nothing reports `Degraded`, never `Healthy`**: before issue #2640 no health component read the backup status at all, so a deployment on which every capture threw answered `/health/live` and `/health/ready` green and the only evidence was a log line. The response body carries the full positive statement - which tree, how many entries, when, and the last failure text - so a probe does not have to be followed by a log search. Before issue #2980 it carried none of that: the description was computed on every probe and then discarded at the HTTP boundary, exactly as `/health/ready` did before #2962, so the body was a single status word. Two layers below that, `Describe()` itself dropped both the last failure text and the sink inventory once any capture had succeeded, so `Unhealthy` stated that a capture had failed without ever stating why, and a container whose local counters claimed successful captures while the sink held nothing suppressed that warning in exactly the case that warrants it. **`Disabled` and `Protected` are both `Healthy` at 200, and `Degraded` answers 200 as well**: the endpoint keeps the framework's default status mapping, under which only `Unhealthy` is a 503. A probe reading only the status code therefore cannot tell a container with a verified backup from one that has captured nothing yet, or from one capturing nothing anywhere. The three-valued verdict separates *nothing captured yet* (`Degraded`) and *an attempt failed* (`Unhealthy`) from success, but it deliberately does **not** separate *switched off* from *protected* - only the body does that, and before #2980 the body could not. Alert on the body, not on the code.

- `GET /health/silo` - grain liveness: silo membership is active and the grain layer answered a trivial call, re-checked on every probe. Its component carries neither the liveness nor the readiness tag. It is the endpoint the image's exec-form `HEALTHCHECK` (`--healthcheck`) probes, so `docker ps` health reports it rather than readiness, and a still-starting (`Degraded`) silo answers 503 just as an `Unhealthy` one does.

Readiness is therefore not-ready during startup replay and during drain, but those are **not** the only causes: a box whose vector plane cannot serve reports 503 indefinitely while remaining alive and answering MCP calls. The response body names each component on its own line - `<component>: <verdict>: <description>` beneath the aggregate status word - so the component holding readiness down is readable straight from the probe (issue #2962). Before that it returned a bare `Unhealthy`, and every component description was computed on each probe and then discarded at the HTTP boundary, so the breakdown had to be reconstructed from four other surfaces. Naming the component is still not the same as naming the cause, so a sustained 503 must not be used by itself as a rollback signal. Narrow it with `/health/live` (200 means the process is fine), then an MCP call (an answer means the lifecycle component is satisfied), then a `repocontext_search` whose `retrievalPath` of `keyword.vector_plane_unavailable` corroborates the component the body already named, then `docker compose ps` to establish which side of the vector plane is at fault: an `embedder` that is missing, exited, or `(unhealthy)` is itself the cause and is directly actionable, whereas an `embedder` reporting `(healthy)` alongside a 503 rules the embedder out and places the fault host-side. Finally, `/metrics` separates a plane that has **never** been ready from one that was ready and lost it: `repocontext_retrieval_ready_seconds_count` is stamped once per process on the first transition into a ready phase (tagged with the `phase` it first reached), so its absence means the plane has never been ready in this container's lifetime, while `repocontext_retrieval_unavailable_total` counts fault episodes under a closed `cause` label: the three capability-loss `retrievalPath` values (`keyword.vector_plane_unavailable`, `keyword.index_degraded`, `keyword.exact_fallback_suppressed`) plus `probe` (a readiness probe rather than a real query saw the plane unable to serve), `saturated` (an admission gate refused the plane's open past its bound) and `unknown`. See [Interpreting a persistent 503](../../samples/RepoContextContainer/README.md#interpreting-a-persistent-503) for the same procedure written as a walkthrough.

Two properties of that state are worth stating because both are deliberate and both are easy to misread. **Issuing a query by hand does not clear a persistent 503, and the host is already trying**: a warmup service issues the same semantic query from application start and retries with backoff (waits of 2, 4, 8, 16 and 32 seconds, then every 30 seconds) until the plane answers or shutdown begins, so a persistent 503 is the warmup failing repeatedly rather than an absence of traffic. Once the plane is ready the service keeps supervising it for the life of the host, re-checking the readiness phase every 30 seconds and re-driving the warmup if readiness is revoked. A box with a repository **registered** but no vectors for it stays not-ready by design, because the search reports `keyword.vector_plane_unavailable`; a box with **no** repository registered reports ready, because there is nothing it could be asked to serve. And **readiness lags a fault on purpose**: once the plane has served, a fault must persist for a 30-second hold-down before readiness is revoked, and any successful retrieval inside that window clears the episode outright.

### A 200 from `/metrics` is not evidence of a serving container

Issue #2868 recorded 43 minutes during which this container answered `/metrics` with HTTP 200 and a complete scrape while every MCP call needing authorization returned 500. The reserved `sys-auth-policy` tree had wedged, so tool discovery could not resolve a caller's effective permissions and failed with the MCP server's transient discovery-unavailable error, which it raises instead of advertising a falsely narrow tool set. The health signal and the service signal disagreed, and **the reassuring one was the only one anything could read**.

Three facts about that outage are worth separating, because two of them are properties worth keeping and only the third was the defect.

- **Detection already worked.** `/health/silo` reported `Health=unhealthy` for the entire window. The grain-liveness probe point-reads the reserved policy tree through `ILatticeAuthorizationPolicyStore`, so it exercises the exact seam that was wedged. Nothing needed to be added to make the check notice.
- **`/metrics` is genuinely independent of the grain layer, not merely not exercising it.** It is an in-process render of the collector's aggregated meter state and makes no grain call at all, which is why it stayed up. That independence is a feature: a scrape that failed during the wedge would delete the telemetry at the exact moment it is needed to explain the wedge. **The endpoint therefore still answers 200 when the container is wedged, deliberately.**
- **The verdict reached no consumer.** It existed only in the container's health log. Prometheus, dashboards, alert rules, and any orchestrator probe pointed at the single exposed port all read the scrape, and the scrape carried no health series whatsoever. The correct answer was computed every fifteen seconds and nothing could read it.

The fix is therefore not a second endpoint, which is something somebody has to wire up and the deployment that most needs it is the one that will not. The verdict is put **on the endpoint that is already scraped**:

| Instrument | Meaning |
|------------|---------|
| `lattice_repocontext_health_status` | The current verdict, one series per `component` and `status`, carrying 1 on the component's current verdict and 0 on the other two. |
| `lattice_repocontext_health_evaluations_total` | Verdicts published per `component` since process start. |
| `lattice_repocontext_silo_probe_faults_total` | Grain-liveness probe failures attributed to a bounded `cause`. |

Alert on `lattice_repocontext_health_status{component="silo",status="unhealthy"} == 1`.

**Read the status gauge against the evaluation counter, always.** The gauge cannot express "unknown": a component that has never been evaluated carries zero on all three arms, which is byte-identical to a container that is healthy on two arms and zero on the third only because it is healthy. The counter disambiguates them. A zero there means no verdict has been published yet, so the status block is uninformative rather than green; a positive count beside an all-zero status block could only be an export defect. Without that denominator the change would reproduce, one level up, the exact false green it exists to remove.

A rising evaluation count is also positive proof that **the authorization seam is being exercised**, because the grain-liveness component reads the reserved policy tree on every evaluation. That matters because health components are evaluated on demand: before this, the seam was touched only when something probed `/health/silo` over HTTP, so a deployment whose liveness probe was pointed at `/metrics` never exercised it at all. A background publisher now runs the checks on a fixed cadence (first run at 15s, then every 30s), so the seam is exercised whether or not anything asks and the answer is on the scrape either way.

The fault counter attributes a failure to one of five causes, and the taxonomy is drawn where the **remedies** differ rather than where the exceptions do:

| `cause` | Meaning | Remedy |
|---------|---------|--------|
| `probe-deadline` | The grain call neither returned nor threw within the probe's own deadline. This is the wedge shape of issue #2868. | Only a restart has been observed to clear it. |
| `grain-timeout` | A `TimeoutException` surfaced from the call itself, so a downstream deadline expired first. | Investigate the shard named in the exception; often transient. |
| `access-denied` | The tree answered and refused the grant. | A grant defect on a healthy tree. **A restart does nothing for it.** |
| `drain-hung` | A graceful shutdown outran its stop-grace window. | The container is already trying to stop; see [Graceful shutdown](#graceful-shutdown). |
| `unexpected` | A failure this taxonomy does not name. | Read the health body; a sustained non-zero here means the taxonomy needs an arm. |

All five arms, and the full component-by-status product, are published from process start, so **a zero on any of these is a measurement rather than a series nobody has created yet**. The `cause` dimension is bounded and every arm is primed, and the five arms are asserted to sum to an independently maintained total, so the per-cause breakdown accounts for every fault rather than for the subset something remembered to export.

Two readings are deliberately allowed to disagree, and knowing why saves a wasted investigation. The fault counter counts probe **failures**; the status gauge carries the **verdict**. During startup a failing probe is graded `degraded` rather than `unhealthy`, so a container joining slowly and one wedged from its first second are distinguishable - the first raises no faults, the second raises one per evaluation while both read `degraded`. Grading alone cannot tell those apart, which is why the cause is attached to the degraded arm too.

#### Recovery: assessed, and deliberately not automated

Self-recovery of a wedged authorization tree is **not** safely automatable from inside this process, and nothing here attempts it.

The only remedy observed to clear a `probe-deadline` wedge is a process restart, and a process cannot reliably restart itself while the fault it is reacting to is a hung grain call: the shutdown path drains the silo, the drain issues grain calls, and those are exactly the calls that are not answering. That is how a wedge becomes a `drain-hung`, which is strictly worse than the wedge because the container then stops serving the traffic it could still have served on paths that do not need authorization. Worse still, `access-denied` presents on the same health surface and a restart does nothing for it, so a blanket self-restart would loop a container whose configuration, not whose state, is wrong.

Acting on the verdict is therefore a decision for the deployment, and the mechanism is this: **Docker does not restart a container on `Health=unhealthy`.** The sample compose file sets `restart: unless-stopped`, which acts on process **exit** and never reads health, so an unhealthy container is left running indefinitely. Health-triggered restart is a Swarm feature (an unhealthy task is rescheduled) and a Kubernetes one (a failing `livenessProbe` restarts the container); in neither case is it `restart:`.

### The recovery posture is an accepted one, not an unclosed gap

Issue #2906 settled this deliberately: **no autoheal sidecar is added, and no healthcheck timing is changed.** The reasoning is worth recording, because "add something that restarts it" is the intuitive answer and it is wrong here on the evidence this page already contains.

An automatic restart would have to fire on the health verdict, and the verdict does not distinguish the causes. `access-denied` presents on exactly the same surface as `probe-deadline`, and a restart does nothing for it, because what is wrong is the configuration and not the state. So a blanket auto-restart would fire on a fault it cannot fix, and the outcome is worse than doing nothing: **a visible stuck container becomes an invisible restart loop.** A stuck container at least holds its evidence - its logs, its metrics, and its `docker inspect` health log; a looping one discards that evidence every cycle and reads as ordinary churn.

What makes the acceptance defensible is that the verdict now leaves the container. Before issue #2905 it was computed correctly and reached nobody: `/health/silo` graded the container unhealthy for the full 43 minutes of the issue #2868 outage while `/metrics` answered `200` and every dashboard read green. Since #2905 the verdict is published onto the `/metrics` scrape, so the wedge is visible to the same scraper that already watches everything else, and an alert brings a human. That is the intended recovery path: **detection is automatic, remediation is human.**

The remedy itself is still a process restart, and the caveat above applies when performing it: a graceful drain issues grain calls, and under a wedge those are precisely the calls that are not answering, so prefer `docker restart` over an in-process shutdown.

## Metrics scraping

`GET /metrics` serves a Prometheus text exposition (`text/plain; version=0.0.4`) on the same listener as MCP and the health probes, so a scraper needs no second port and no sidecar. Like the probes it is unauthenticated and always on: the listener is expected to sit on a private network, exactly as the sample compose file wires it.

The endpoint exposes every instrument published on a meter whose name starts with one of three prefixes, matched case-insensitively: `orleans.lattice`, which covers the core meter and every per-package meter, `Orleans.Lattice.Api.Mcp.RepoContext` included; `Microsoft.Orleans`, the Orleans runtime's own meters; and `System.Runtime`, the base class library's runtime meter, which carries garbage-collection, working-set, allocation, JIT, thread-pool and exception series. Instruments are selected by meter *name*, never by meter instance, so an instrument is exposed regardless of which type created it, and no package reference is needed for any of the three. This host's own instruments - the `lattice_repocontext_*` series on this page - are published on a single meter, `orleans.lattice.repocontext.host`, which the `orleans.lattice` prefix already covers: subscribe to it with `AddMeter("orleans.lattice.repocontext.host")` to export them elsewhere, or filter a scrape on the `lattice_repocontext_` name prefix, because series are named from the instrument rather than the meter. This in-house exposition sanitizes the instrument name and appends `_total` for counters that do not already carry it; it does **not** append unit-word suffixes such as `_seconds` or `_bytes`, so those words appear only when the instrument name already contains them. Unlike the library's instruments they carry no `tenant` tag, because each describes the host process rather than any tenant's traffic. The four `lattice_metrics_*` self-report series below are on no meter at all - the endpoint renders them itself - so they exist only on this scrape.

**The last two were added by issue #2543, and they are why a container-level memory question is now answerable from inside.** The listener previously matched `orleans.lattice` alone, so every measurement the .NET and Orleans runtimes published was enumerated and then discarded at the subscription predicate. The effect was not a *degraded* runtime view but the complete absence of one: no heap size, no working set, no per-generation collection counts, no allocation rate, and nothing whatever from Orleans. The families now on the endpoint are named `dotnet_*` - `dotnet_gc_last_collection_heap_size`, `dotnet_process_memory_working_set`, and `dotnet_gc_collections_total` tagged by generation, among others - and `microsoft_orleans_*`.

**Which prefixes a build subscribes to is itself a series**, because that question could otherwise be answered only by reading the image's source:

| Gauge | Meaning |
|-------|---------|
| `lattice_metrics_subscribed_meters` | Distinct meters that have published at least one instrument under each subscribed prefix, labelled `prefix`. |

Read it three ways, and the third is the one it exists for. **Absent** means this build does not subscribe to that prefix at all, so an older image or a revert. **Zero** means the build subscribes and no meter has published under it, which is the honest reading on a host with no Orleans silo in it. **A positive count** says how many meters matched. Every prefix is minted at zero when the collector is constructed, before the listener starts, so the zero is always present and can never be read as the absence. Without that mint the two render identically, and an empty runtime section on a dashboard would be unattributable between "nothing published" and "this deployment does not collect it".

Three properties are worth knowing when reading a scrape:

- An instrument that has never recorded a measurement still announces itself with `# HELP` and `# TYPE` lines and no samples, so "the instrument is absent" and "the instrument has not fired yet" are distinguishable from the payload alone.
- A `Histogram<T>` renders as a Prometheus `summary` carrying `_sum` and `_count`, and **no `_bucket` series**. The listener reports raw measurements and does not surface bucket boundaries - not even the explicit boundaries `orleans.lattice.wal.replay.permit_queue_wait` has declared as `InstrumentAdvice` since issue #3044, which only an exporter that reads advice (such as the OpenTelemetry Prometheus exporter) can honour - so emitting a `histogram` family would mean inventing buckets and reporting invented quantiles as measurements.

  This has a consequence worth stating plainly, because it fabricates a plausible number rather than an obvious gap. A PromQL `histogram_quantile` over a `_bucket` series returns nothing here, and the common dashboard idiom of appending `or vector(0)` then substitutes a literal **zero**. The shipped `OrleansLatticeCommitPath` dashboard does exactly that for `orleans_lattice_leaf_deactivation_checkpoint_delta`, so scraped from this endpoint its p95 panel reads a flat zero - which is indistinguishable from the sustained-zero cold-arm fault shape that same dashboard tells you to look for. Read `_sum` and `_count` from this endpoint and treat any quantile panel as unavailable, not as measured. A pipeline that needs true quantiles needs a real histogram exporter, not this endpoint.
- The endpoint self-reports its own limits, so a truncated scrape says so rather than reading as a quiet zero:

  | Instrument | Meaning |
  |------------|---------|
  | `lattice_metrics_series` | Live series currently held by the collector. |
  | `lattice_metrics_dropped_measurements_total` | Measurements dropped since start because a ceiling was reached. |
  | `lattice_metrics_dropped_measurements_by_family_total` | The same drops attributed to the metric family that caused them, labelled `family`, and to the ceiling that refused them, labelled `ceiling` (`family` or `global`). |

  The counters say *that* a ceiling was reached, but not *when*. That instant is what decides which historical absences can be read: before it, an absent series is a real absence, and after it, the series may simply have been refused. So the collector also logs the transition itself (issue #2519). The first time each ceiling refuses a series, it writes exactly one `Warning` with event id `1` / `MetricsCeilingReached` under the `Orleans.Lattice.Api.Mcp.RepoContext.Host.RepoContextMetricsCollector` category. The record carries these fields:

  - `Ceiling`: `family` or `global`.
  - `Limit`: the ceiling's value.
  - `SaturatedAtUtc`: the instant of the first refusal.
  - `Family`: the refused family.
  - `FamilySeries` and `TotalSeries`: the series counts at that moment.

  The per-family ceiling announces once per family, and the global backstop announces once per process. A crossing that happens during startup, before logging is wired up, is written as soon as the logger is attached, still stamped with its original instant. To find the boundary, search the log for `MetricsCeilingReached`: absences in that family (or in every family, for `global`) are unambiguous only before its `SaturatedAtUtc`.

## Graceful shutdown

On `SIGTERM` (a `docker stop` or `restart`) the host flips readiness to not-ready first, then drains: the silo deactivates and the WAL commit-log flushes buffered records before exit, so an in-flight write is durable after restart.

**That `SIGTERM` only arrives usefully because PID 1 is an init process.** The compose service sets `init: true`, so Docker bind-mounts its own static `docker-init` binary and runs it as PID 1 with the host as its child. Two things follow, and both are properties of PID 1 specifically rather than of the application. The kernel applies **no default action** to a signal delivered to PID 1 for which PID 1 has installed no handler, so a process that is perfectly well behaved as a child can be unkillable by `SIGTERM` purely by being PID 1; and PID 1 inherits every orphaned descendant and must `wait()` on it, which the .NET host does not do. During the epic #2368 gate runs a container reached a state in which neither `docker kill` nor `docker rm -f` would reap PID 1 and it had to be `SIGKILL`ed, which cost that run its drain and left the next run unbanked state to replay. That was issue #2576.

This is **independent of the grace period below, and neither substitutes for the other**: `init` decides whether the `SIGTERM` that starts the drain is honoured at all, and `stop_grace_period` decides how long the drain that follows is allowed to take. The file was for a time in exactly the half-fixed state that makes the point - a carefully derived 120s grace period sitting above a PID 1 that was not an init process. `RepoContextComposeInitProcessTests` asserts both settings on every compose file in the repository that runs this image, and `RepoContextComposeShutdownBehaviourTests` demonstrates the resulting behaviour end to end: it brings a stack up under its own project name, issues a plain `docker compose stop` with no `-t` and no `-f`, and asserts the container exits `0` rather than `137`.

**The budget for that drain belongs to the host, not to Docker, and this sample sets it to 180 seconds.** The host sets `HostOptions.ShutdownTimeout` from the grace period the deployment declares, and Docker's own `stop_grace_period` defaults to **10 seconds**. A budget the container will not grant is dead configuration: the two are enforced independently, the smaller one wins, and the process is `SIGKILL`ed at 10s with the drain still in flight. That was issue #2389, and this compose file's `stop_grace_period: 240s` is what makes the 180s reachable. It has to exceed the host budget rather than merely exceed some measured drain time, because a larger index moves the drain but not the bound; `RepoContextComposeShutdownBudgetTests` asserts that relationship so the two values cannot drift apart unnoticed. Since issue #2402 the budget is not written down independently at all: it is derived from the grace period the deployment declares through `LATTICE_REPOCONTEXT_STOP_GRACE_PERIOD`, so a budget larger than the grant cannot be configured. See [Where the budget comes from](#where-the-budget-comes-from-and-why-it-is-not-a-free-parameter).

**The pair was 120s/90s until issue #3304 and that was not enough.** Two consecutive real drains of the deployed container took **89.7s** and **91.9s**, which is 99.7% and 102% of the 90s budget a 120s grant derives - the second was abandoned and exited `70`. The sample now declares 240s, deriving 180s, which the same drains consume half of. Note what the near-miss shows: at 99.7% the deployment was already failing and the only thing separating the two runs was 2.2 seconds of growth. A budget a drain *just* fits is not a budget that fits.

**`RepoContextHostBuilder.ShutdownBudget` stayed at 90s, deliberately.** It is the default applied to a deployment that declares no grant at all, and such a deployment may be running under Docker's 10s. Raising it would raise that deployment's budget without raising its grant by one second, which is strictly worse than leaving it alone for the reason [below](#where-the-budget-comes-from-and-why-it-is-not-a-free-parameter). The way a deployment raises its budget is by declaring its grant, which is what this sample does.

If you run this image under your own orchestration, you must grant the same budget there. Kubernetes has the identical trap under a different name: `terminationGracePeriodSeconds` defaults to 30s, which is a sixth of the 180s this sample derives - and less than the 90s an undeclared deployment assumes.

The drain is observable rather than inferred, so the budget can be derived instead of bisected. The host logs one line when a drain starts and one when it completes:

```text
RepoContext drain started with ... resident activations: ... The host shutdown budget is 180s; ...
RepoContext drain complete in 33.9s, consuming 18.8% of the 180s host shutdown budget. ...
```

The log distinguishes the drain outcomes, which it did not before issue #2397.

| What you see | What happened | What to do |
| --- | --- | --- |
| Start line, no completion line | The container was killed mid-drain. The grace period is smaller than the drain. | Raise `stop_grace_period` above the host budget. This was issue #2389. |
| `drain complete ... consuming NN%` at `Information` | The drain finished with headroom. `NN%` is what your corpus needs. | Nothing. |
| `drain complete ... consuming NN%` at `Warning` | The drain finished, but consumed 70% or more of the budget. | Treat as a lead indicator: the next growth in the index may push it over. |
| `drain ABANDONED after NNs` at `Error`, and the container exits **70** | The **host** stopped waiting. Deactivation was abandoned part-way. | Raise `stop_grace_period` and the `LATTICE_REPOCONTEXT_STOP_GRACE_PERIOD` that declares it, together and to the same value. This is what issue #3304 recorded against the shipped 120s/90s pair. |

The last row is the one that needed issue #2397. A widespread belief - stated in an earlier revision of this very document - is that `ApplicationStopped` fires only after every hosted service has stopped, which would make the completion line self-evidently trustworthy. **It is not true.** `HostShutdownTimeoutBehaviourTests` demonstrates the actual behaviour against a real generic host: when `HostOptions.ShutdownTimeout` expires, the host stops waiting for the services and raises `ApplicationStopped` anyway. Before #2397 the signal was bound to that event and to nothing else, so an abandoned drain emitted `drain complete in 90.0s` - a confident false positive, which is worse than the silence it was assumed to be. The overrun is now reported at `Error`, from an alarm armed when the drain starts, so it is emitted at the instant the budget expires rather than depending on a completion callback that may never arrive.

### The abandoned drain also reports itself in the exit code

An `Error` line only helps somebody who is already reading the log. The layer that acts on a stopped container automatically - your orchestrator - does not read logs, it reads the exit code, and before issue #2401 an abandoned drain did not reliably produce a distinctive one.

Measured against a real generic host rather than assumed, the pre-#2401 outcome was not merely zero, it was **undetermined**, and which of two outcomes you got depended on an internal choice of the silo's hosted service:

- if the service absorbed the cancellation and returned (a force-stop), `RunAsync` returned normally and nothing assigned an exit code, so the process exited **0** - an abandoned drain recorded as a clean stop;
- if the service rethrew it, the exception escaped `RunAsync` unhandled and the process **aborted**, which is indistinguishable from a genuine crash.

So the host now assigns the code itself, at the moment the overrun latches:

| Exit code | Meaning |
| --- | --- |
| `0` | The drain completed inside the host shutdown budget. |
| `70` | The host shutdown budget expired and the drain was abandoned part-way, so leaf activations were torn down without banking their projection checkpoints. |

`70` is `EX_SOFTWARE` in the BSD `sysexits.h` convention. The convention is not something any orchestrator interprets, so the value's job is to be distinct and documented: it avoids `0`, `1` and `2` (success, generic failure, shell misuse), Docker's reserved `125`-`127`, and the whole `128 + signal` band - which is where `137` (`SIGKILL`, the killed-mid-drain case of issue #2389) and `143` (`SIGTERM`) live, and those are precisely the neighbouring conditions this code exists to be told apart from.

**Be clear about what the code does and does not change.** It is an observability signal, not a restart control. This compose file runs the container under `restart: unless-stopped`, and Docker restarts on that policy regardless of exit code, so nothing here suppresses or triggers a restart. What changes is what is *recorded*, which is what an alert can be written against:

```console
$ docker inspect --format '{{.State.ExitCode}}' "$(docker compose ps -a -q repocontext)"
70
$ docker ps -a --filter name=repocontext
... Exited (70) 12 seconds ago
```

Under Kubernetes the same container terminates with reason `Error` rather than `Completed`, so an abandoned drain becomes visible in `kubectl get pod` and in `lastState.terminated.exitCode` instead of looking like an ordinary graceful stop.

There is deliberately **no configuration knob to turn this off**. A switch restoring `0` would remove the evidence rather than the problem, and an operator who does not want the signal wants the drain to fit inside its budget instead.

Measured drains for scale, and they are worth reading carefully. The same 400-file rig drained in **33.9s** before its vector trees had landed and in **67.2s** once they had - so drain time scales with resident state, and the second figure was already three quarters of the 90s the host then allowed. This is why the value to clear is the host budget rather than an observed drain: a `stop_grace_period` tuned to the first measurement would have looked carefully chosen and would have begun killing teardowns as the index grew, reintroducing the defect silently. Issue #3304 is that prediction coming true at full scale: the same deployment, grown to 3,334 resident activations, drained in 89.7s and then 91.9s.

It also means the host budget itself is a finite resource, not merely a formality. If a drain exceeds the budget the **host** abandons it, and no `stop_grace_period` can rescue that on its own - the budget has to rise with it, which is why the two values move together.

### Why the budget is not raised to some larger fixed number on principle

The obvious response to a drain at 74.7% of budget is to raise the budget. Issue #2397 investigated that and deliberately did not, because the measurements do not support any particular replacement value, and a value that is not supported is worse than none: it looks chosen.

What the instrumentation on a live, actively-indexing box shows is that the quantity driving drain time has no observed ceiling. Over a three-hour window that box logged 135 idle-deactivation sweeps whose sizes ranged from **1 to 4,418 activations**, with the high-water mark still rising between successive readings taken minutes apart. Per-leaf persistence cost over the same period had a marginal mean of roughly **520 ms** (`orleans_lattice_leaf_write_duration`), sustained at about **2.6x** concurrency. A drain must flush the resident dirty set, so its duration tracks that set - and a fixed ceiling on an unbounded quantity is the wrong shape of fix regardless of which fixed value is chosen. Raising 90s to 150s or 300s moves the threshold without changing the failure mode.

That is why issue #2397 shipped the diagnostic and not the number, and why issue #2402 - which proposed raising the number - did not ship one either.

**Issue #3304 did raise it, and that is not a reversal of this argument.** The distinction is evidence, not size. #2397 and #2402 were asked to raise the budget against a drain that still *fitted*, with no measurement indicating any particular replacement; #3304 raised it against two consecutive drains that did not fit, one of which was abandoned. Raising a value that is demonstrably too small is arithmetic. What this section rejects is raising a value that is currently adequate in the hope of staying ahead of an unbounded quantity, and that is still rejected: 180s is not claimed to be a ceiling, and the forecast below exists precisely because it will not stay sufficient on its own.

### Where the budget comes from, and why it is not a free parameter

Issue #2402 asked for the budget to be raised, or made adaptive from observed residency. Neither is honest here, and the reason is worth stating because it is the opposite of the intuition.

`stop_grace_period` is a **hard ceiling imposed from outside the process**. Docker sends `SIGTERM` and then `SIGKILL` at the grace period whatever the host is doing, and the host can neither read that value nor change it. So a budget set *above* the grant buys no drain time whatsoever. What it does instead is strictly worse than leaving it alone: it arms the overrun alarm for an instant the process never lives to reach, so the `drain ABANDONED` line - the only evidence a drain was cut short - is never emitted. Raising the budget past the grace period therefore **reintroduces the silent teardown of issue #2389** by way of the change meant to prevent it. Deriving the budget from residency has the same defect with extra steps: it would climb straight past a grant nothing can see.

So the budget is derived from the quantity that genuinely bounds it. The deployment declares its grace period to the process through `LATTICE_REPOCONTEXT_STOP_GRACE_PERIOD`, and the host takes 75% of it, or all but a two-second unwind reserve, whichever is smaller. The sample's declared 240s yields 180s; the 120s assumed when nothing is declared yields 90s, which is what the container ran with when that derivation landed, so nothing moved at the time. What changed is that there is now **one number to set instead of two independent ones**, and a budget exceeding its grace period can no longer be expressed. The 75% was calibrated to reproduce that original pair rather than measured, and it is unchanged by issue #3304 because what it was calibrated against is the *relationship* between a grant and its budget rather than either number. The constant reserve exists because the cost it covers - emitting one log line and flushing it - is roughly fixed, so a pure percentage would leave only a second at a four-second grace period.

**The residual risk, stated plainly: the environment variable *declares* the grant, it is not the grant.** A deployment that declares 240s while granting 20s derives a 180s budget under a 20s guillotine, and by the same premise that motivates all of this - the real grace period is unobservable from inside the container - the process cannot detect it. Writing the two values adjacently in the same compose service is the mitigation, and `RepoContextComposeShutdownBudgetTests` asserts they are equal in the sample. That adjacency is **a convention, not an enforcement**. Change the two together, always.

None of this bounds the resident activation set, and drain time still scales with it. If your own box reports the `Error` line, raising both values past your observed drain buys time; it does not fix the cause.

### Knowing before the stop: the drain forecast

Everything above is discovered **at shutdown**, which is the worst moment to learn it. The `drain ABANDONED` line and the exit `70` are honest, but by the time either is emitted the state they were warning about has already been torn down unbanked. Issue #2598 is the case in point: gate run 2 of epic #2368 drained past 102s against a 90s budget, exited `70` exactly as designed, and the first anyone knew of it was the corpse.

The budget cannot be moved **on its own**, for the reason the section above gives: it is bounded by a grant the process cannot see, so raising it alone converts a loud failure into a silent one. Moving the pair is what issue #3304 eventually did once the evidence demanded it. What this section adds is that the mismatch is visible **while the container is running**, hours before anybody types `docker stop`, so the pair can be moved before a stop proves it necessary rather than after.

Two mechanisms supply that, and they are complementary:

**1. Drain measurements survive the restart.** The host writes `drain-history.txt` under its data root: a marker when a drain starts, replaced atomically by its terminal outcome. The version-1 file also retains up to sixteen preceding clean wall-time/residency pairs in optional `completedN...` fields, so older records remain readable. Start, abandoned, missing-duration and missing-residency observations never become clean calibration samples. A start marker with no outcome still identifies a predecessor that died mid-drain; retained clean samples do not erase that finding.

**2. Drain wall time is estimated from measured aggregate service rate (issue #3484).** Deactivations run concurrently; multiplying the last drain's average cost by residency treats fixed shutdown overhead as work that repeats for every activation. The model instead fits nonnegative fixed overhead plus residency times seconds per activation using completed wall-time measurements. That slope measures aggregate throughput, including the concurrency actually achieved, not a guessed parallelism factor. It adds the nearest-rank 90th-percentile positive residual and a 20% safety margin. At least two clean measurements at distinct resident counts are needed. A first start, a single sample, same-count-only samples, incomplete evidence, or a set above the largest calibrated residency is **uncalibrated**, not a forecast of zero or a clean all-clear. The host samples every 10 seconds and retains the trailing 10-minute **instant** and **peak** residency readings. Estimated overruns log at `Error`, estimates consuming at least 70% of the budget at `Warning`, and estimates with headroom at `Information`.

**Gate a stop on the windowed peak, never on the instant reading (issue #3628).** The resident set swings by an order of magnitude within minutes: the hourly compaction and reclaim walks (issue #3607) drive it from about 550 to over 8,000 and back. A stop taken on an instant "fits" reading of 786 activations began its drain fifteen seconds later with 1,791 resident, and was abandoned at the budget. The peak over the window is the reading that says the current wave has passed, so `lattice_repocontext_projected_drain_peak_seconds` is the gauge to check before a planned stop, and the logged verdict follows it.

**An abandoned drain supplies only a floor.** Even a known stranded count does not measure how long the remaining work would take. At the same or a larger resident count, the previous elapsed wall time is reported as **at least** that duration, without extrapolating partial throughput into a clean sample. Below that count no comparable floor is available and the projection is unknown. A floor that fits proves nothing; it logs at `Warning`. One at or above the budget logs at `Error`. `lattice_repocontext_projected_drain_lower_bound` is `1` for an available floor and absent when no projection is available.

**The loss is recorded as well as the duration.** An abandoned drain writes `strandedActivations` into `drain-history.txt`: the resident count at the instant the host stopped waiting, which is the set torn down without banking its projection checkpoints. The abandonment log line reports it too, but that line goes with the container when `docker compose up` recreates it; the file is what survives. The next start names it in the `Exceeded` or `Unproven` line. A record written before this field existed reads with the count absent, never as zero.

**The record describes the last drain, not necessarily the last stop.** A stop that never raised the host's stopping signal (the host sleeping, or Docker Desktop restarting underneath the container) writes nothing, so the next start reports the earlier drain. Check `observedAtUtc` in the file against the stop you think it describes.

The historical verdict still compares the last recorded drain with this process's budget once at startup. Live reports follow the peak and fire on the first poll, a transition between unknown/fits/thin/exceeded/floor, or a material duration change (at least 20% and at least 5 seconds since the last report). An unchanged report refreshes only every 15 minutes, not every poll. A dip does not clear an over-budget peak until it ages out. Live messages distinguish the full container grant from its unwind reserve and enforced budget: a 240s grant includes a 60s reserve and leaves 180s for the drain; an estimate of 184s breaches the enforced budget, not the full 240s grant. The historical verdicts are:

| Verdict | Meaning | Severity |
|---------|---------|----------|
| `NoHistory` | No drain has been measured yet on this volume. | `Information` |
| `Fits` | The last drain fitted the budget with headroom. | `Information` |
| `Thin` | The last drain consumed 70% or more of the budget. | `Warning` |
| `Exceeded` | The last drain did not fit. The next stop will abandon. | `Error` |
| `KilledMidDrain` | A previous process was killed with a drain in flight. | `Error` |
| `Unproven` | The last drain was abandoned under a **smaller** budget than this process has. Its duration is a floor, not a measurement, so nothing is predicted either way. | `Warning` |

`Unproven` exists because of issue #3305, and the alternative was worse than it looks. A recorded abandonment is a fact about the budget in force *when it was recorded*, and replaying it against a larger budget produced a verdict that contradicted its own evidence - a live container printed `last drain took 91.9s and does not fit this process's 180s shutdown budget (51% of it)`, and advised raising a grant to `123s` to a deployment already declaring `240s`. Every figure was individually correct; the fit boolean was evaluated against the previous 90s budget while the percentage rendered from the current 180s one. But the truncated drain is not evidence of fitting either: it was cut short at 91.9s, so 91.9s is a **lower bound** on what a complete drain costs. Reporting `Fits` would have replaced a false alarm with a false all-clear. `Unproven` says what is actually known, and self-clears on the first clean stop.

The `Exceeded` and `Unproven` lines carry the grace period the measurement actually requires, computed by inverting the derivation, so the remedy is a value to copy rather than a number to guess. A `KilledMidDrain` line has no measured duration to invert, because the killed drain recorded none, so it names the grant and budget in force and asks for the service's `stop_grace_period` and `LATTICE_REPOCONTEXT_STOP_GRACE_PERIOD` to be raised together. A drain measured at 102.1s reports a required grant of **137s**, which is what `LATTICE_REPOCONTEXT_STOP_GRACE_PERIOD` and the service's `stop_grace_period` must both be raised to. On an `Unproven` line the figure is a floor on a floor and the line says so, because the grant already declared necessarily covers it - which is what makes it read as confirmation rather than as an instruction to reduce.

Two properties hold structurally since issue #3305, and both are pinned by `RepoContextDrainForecastTests`. A verdict of `Exceeded` is now **equivalent** to the percentage printed beside it being at least 100%, so a line cannot contradict itself. And the grant an `Exceeded` line advises is never below the grant already declared, so following the remedy can never be a reduction.

Those lines also distinguish a **declared** grant from an **assumed** one, because the remedy differs. If the grace period was declared and the evidence contradicts it, the declaration is wrong and must be raised. If it was merely assumed because the variable is unset, the deployment may already grant enough and simply never said so. The same distinction is carried in the effective-configuration dump since issue #2593; before that fix a defaulted `120s` and a declared `120s` printed identically, which is how epic #2368's gate run 2 came to record a grace period nobody had actually set.

The gauges below expose the same state on `/metrics`, so this is alertable without log scraping:

| Gauge | Meaning |
|-------|---------|
| `lattice_repocontext_shutdown_budget_seconds` | The host drain budget in force. |
| `lattice_repocontext_stop_grace_period_declared` | `1` when the grant was declared, `0` when assumed. |
| `lattice_repocontext_last_drain_seconds` | The last measured drain duration. |
| `lattice_repocontext_drain_forecast` | The verdict above, as its numeric value. |
| `lattice_repocontext_resident_activations` | Activations resident now. |
| `lattice_repocontext_projected_drain_seconds` | Projected drain at current residency. |
| `lattice_repocontext_required_stop_grace_period_seconds` | The grant that projection would need. |
| `lattice_repocontext_resident_activations_peak` | The highest residency sampled over the trailing 10 minutes. |
| `lattice_repocontext_projected_drain_peak_seconds` | Projected drain at that peak. Gate a planned stop on this. |
| `lattice_repocontext_projected_drain_lower_bound` | `1` for an available abandoned-drain floor, `0` for a calibrated clean service-rate estimate; absent when the peak projection is unknown. |

`lattice_repocontext_drain_forecast == 3 or lattice_repocontext_drain_forecast == 4` is the alert worth having: it fires on `Exceeded` and `KilledMidDrain`, the two verdicts that predict a failure, and on nothing else. Write it as that pair rather than as `>= 3`: `Unproven` is `5` and would be swept up by the inequality, which is exactly the false alarm issue #3305 was about. The enum's ordinals are wire format for this gauge, so `Unproven` was appended rather than inserted and `0`-`4` are unchanged.

**What this does not do, stated plainly so it is not over-read.** It does not make the drain fit or promise a stop duration. An estimate above the enforced budget signals risk, not certainty about the next workload. The remedy remains to adjust the grace period and its declaration together, or reduce residency. Unknown residency, cold calibration and incomplete observations remain visible as unknown, not success. Check `observedAtUtc`: a stop that writes no marker cannot be inferred from the old file. Estimates depend on the observed storage/load/concurrency conditions; after changing those conditions, collect new clean drains before trusting the calibration.

### Garbage-collector pause time

The host runs a multi-GiB heap by design, so a collector pause is a first-class explanation for a request timeout. The runtime already emits the accumulated pause total by name, and the effective-configuration report names it at startup, where it is necessarily near zero. Two counters make the quantity queryable over a window rather than readable only from a log scrape:

| Counter | Meaning |
|---------|---------|
| `lattice_repocontext_gc_pause_seconds_total` | Accumulated seconds this process has spent suspended for garbage collection since it started. |
| `lattice_repocontext_gc_collections_total` | Garbage collections completed since start, summed across every generation. |

**Read the two together; the first cannot be read alone.** A pause total of zero is otherwise indistinguishable between a collector that has run without suspending the process measurably and a collector that has not run at all. With the count beside it, a zero on `lattice_repocontext_gc_pause_seconds_total` against a rising `lattice_repocontext_gc_collections_total` is a *measured* absence of pause, and both at zero means no collection has happened yet.

Both are observable counters, sampled at scrape time from cumulative runtime figures, so a scrape gap loses resolution rather than corrupting the series and both exist from process start rather than appearing on a first occurrence. A series that is **absent** rather than zero therefore means the host did not construct the meter, or the collector refused the series at one of its ceilings; it never means the process has not paused. Neither carries a tenant dimension: a collector pause is a property of the host process and belongs to no tenant's traffic.

`rate(lattice_repocontext_gc_pause_seconds_total[5m])` is the reading worth alerting on, because it is the fraction of wall-clock the process spent suspended and is directly comparable with a request-latency series.

### Heap ceiling and commitment

Subscribing the runtime meter supplies what the process is *using*. Nothing in it supplies the limit that usage is measured against, and that limit is what this epic's heap work is judged by: the fixes for cold activation of oversized leaves (#2765) and for resident hydrated leaf working set (#2767) both claim adherence to the heap hard limit as their primary effect, and before these gauges neither claim was checkable from inside the container at all. It had to be inferred from `docker stats`, which carries one aggregate number with no attribution and no history.

| Gauge | Meaning |
|-------|---------|
| `lattice_repocontext_heap_limit_bytes` | Memory the garbage collector believes it may use, in bytes. |
| `lattice_repocontext_heap_committed_bytes` | Memory committed by the collector as of its last collection, in bytes. |
| `lattice_repocontext_heap_high_load_threshold_bytes` | Commitment at which the collector begins treating memory as under pressure, in bytes. Computed against total physical/cgroup memory, **not** against the limit, so it may sit above it. |
| `lattice_repocontext_heap_high_load_threshold_reachable` | `1` when the threshold sits at or below the limit and can fire; `0` when it sits above and is dead. |

`lattice_repocontext_heap_committed_bytes / lattice_repocontext_heap_limit_bytes` is heap-ceiling adherence directly. The two are published separately rather than pre-divided so a query can read either alone and neither can drift from the other. A hard limit is enforced against *committed* memory rather than against live heap size, which is why the numerator is commitment and not `dotnet_gc_last_collection_heap_size`.

**The ceiling is read from the runtime, never configured here.** It resolves to whichever limit actually binds - a container memory limit, a configured GC heap hard limit, or physical memory - at the moment of the read, so the same code reports the truth on a 12 GiB container and on a 56 GiB developer machine without being told which it is on. That matters more than it sounds: the resource knobs on this image have already been found to be transcriptions of one developer machine (issue #2779), and a ceiling hard-coded here would be another one, with the added defect that it would look like a measurement. It also means a changed memory grant is followed without a restart and without a configuration change.

**The high-load threshold does not sit below the limit, and assuming it does hides a real exhaustion (#3133).** The runtime computes the two against different denominators: the threshold is a fraction (90% by default) of total physical or cgroup memory, while the limit is the GC hard limit, which in a container defaults to 75% of that same figure. On the 12 GiB deployment that puts the threshold at 10.80 GiB and the limit at 9.00 GiB - the threshold is 1.80 GiB *above* the ceiling, so the hard limit binds first and the threshold can never be crossed. The process OOMs with the pressure signal still reading as uncrossed, which reads as "memory is not under pressure" and is exactly backwards; an alert written on the crossing is silently dead, returning no data rather than erroring. Because the ordering is a property of the deployment's hard-limit percentage rather than of the code, it is measured rather than asserted: read `lattice_repocontext_heap_high_load_threshold_reachable` instead of recomputing two percentages against the cgroup limit. A `0` there means the threshold series is real but unreachable, and heap-ceiling adherence is the only pressure reading you have.
**Zero semantics differ between the four, so they are stated separately.** All four are observable gauges sampled at scrape time and published from process start, so an *absent* series means the host did not construct the meter or the collector refused it at one of its ceilings; it never means memory is unbounded. The limit and the threshold are populated by the runtime before any collection has run, so a zero on either is a fault to investigate rather than a reading. Committed bytes is carried by the last collection's figures and so is genuinely zero until the first collection: read it against `lattice_repocontext_gc_collections_total` exactly as the pause total is read, and a zero beside a rising collection count is the only form that means the process has committed nothing. The reachability gauge is the exception and inverts the rule: a zero there is its most important reading, not a fault - it is the measured statement that the threshold is unreachable. None of the four carries a tenant dimension.

### Measured requirement and startup admission

The gauges above answer "how much is committed right now against the ceiling". They do not answer "how close did this deployment ever come", which is the question a sizing decision actually turns on, and an instantaneous gauge cannot answer it: the peak occurs during ingest, so a scrape landing before or after it reports a comfortable figure that says nothing about the margin really consumed. Four further instruments close that (#3255), and the same measurement feeds a startup admission check.

| Instrument | Meaning |
|------------|---------|
| `lattice_repocontext_heap_committed_peak_bytes` | Highest commitment observed this run: the high-water mark of `lattice_repocontext_heap_committed_bytes`. |
| `lattice_repocontext_heap_peak_occupancy_ratio` | Share of the granted ceiling consumed at that peak, as a fraction of 1. |
| `lattice_repocontext_heap_exhaustion_events_total` | Managed `OutOfMemoryException` observed this run. |
| `lattice_repocontext_heap_insufficient_limit_bytes` | Largest ceiling at which this deployment has ever *recorded* running out of memory. Absent when none is recorded. |

**Size the next grant from the ratio, not from the byte count.** `lattice_repocontext_heap_peak_occupancy_ratio` is normalised against whatever ceiling this process was given, so it transfers between hosts where a byte count does not. It is derived at scrape time from a single reading rather than divided across two series, so its numerator and denominator are provably the same observation. A value approaching 1 means the grant is being fully consumed and exhaustion is near; it does not mean the process is efficient.

**The peak is sampled, so it is a floor on the true peak.** A spike falling entirely between two samples is not seen. It therefore errs low, which is the safe direction for every consumer: the admission check only escalates on it, so under-reporting costs a missed warning rather than a wrong refusal.

**Startup refuses a grant this deployment has already measured to be insufficient.** Before #3255, a grant that was too small was accepted and then crash-looped. Measured on one corpus at a 12 GiB grant: two restarts in 16 minutes, 129 then 304 `OutOfMemoryException`, `ExitCode=0`, `OOMKilled=false`, and `/health/ready` answering 503. It reached the operator as a STORAGE error reading grain state, that is, as *flakiness* rather than as *insufficiency*. The check compares the ceiling the runtime reports now against `lattice_repocontext_heap_insufficient_limit_bytes` carried in `heap-history.txt` on the data mount:

- **Refuse** when a ceiling is recorded and the grant is no larger than it. The process exits with a message naming both numbers and the path the evidence is at.
- **Warn** when the previous run's peak does not fit inside the new ceiling, or when the previous run never recorded stopping cleanly.
- **Admit** otherwise, and on every failure to read.

**A refusal rests only on a measurement, never on a model.** There is no byte constant, no corpus model and no fraction in the check. The deploy-time sizing model in `New-TuningEnv.ps1` is a one-point fit by its own account - two parameters identified by a single observation - and a refusal is an outage, so it may not rest on an unidentified parameter. The check also fails open at every other turn: no record, an unreadable or corrupt record, an unrecognised format version, or a runtime reporting no usable ceiling all admit, because a wrong refusal is an outage in a distroless container with no shell while a wrong admission costs exactly the crash-loop that already exists.

**Overriding a refusal.** Set `LATTICE_REPOCONTEXT_HEAP_ADMISSION_OVERRIDE` to the exact recorded byte count being disbelieved - the value of `lattice_repocontext_heap_insufficient_limit_bytes`, which the refusal message also prints. A boolean flag would be set once, forgotten, and would then suppress correct refusals for ever; echoing the number cannot be set by accident and is self-invalidating, because a later exhaustion at a larger ceiling changes the recorded figure and the stale override stops matching. An honoured override warns on every start it suppresses and is recorded into `heap-history.txt`, so a later reader can see the evidence was deliberately disbelieved. The likeliest reason to need it is that the indexed corpus has shrunk since the exhaustion was recorded, which the check cannot see.

**Retiring recorded evidence.** The override disbelieves the evidence on every start but never removes it, so on a deployment whose workload has genuinely changed - for example a host that exhausted while building a large code index and now runs memory-only at a fraction of its grant - it would have to stay set for ever. To retire the evidence instead (#6873):

1. Read the recorded ceiling from the refusal or override message, or from `lattice_repocontext_heap_insufficient_limit_bytes`.
2. Set `LATTICE_REPOCONTEXT_HEAP_EVIDENCE_RETIRE` to that exact byte count and restart once. The host logs `HEAP EVIDENCE RETIRED` at warning, naming the ceiling retired and why, removes the recorded ceiling from `heap-history.txt`, and records the retirement there (`retiredAtLimitBytes`). Admission then has no exhaustion to refuse on, as on a fresh host; the non-refusing warnings about the previous run's peak and clean stop still apply.
3. Remove both `LATTICE_REPOCONTEXT_HEAP_EVIDENCE_RETIRE` and `LATTICE_REPOCONTEXT_HEAP_ADMISSION_OVERRIDE`.

Any other value - a near miss, `true`, or a figure that no longer matches because a larger exhaustion has since been recorded - is declined at warning and the evidence and the refusal stand unchanged; a refused start appends the declined reason to its message. The retirement is one-shot: the recorded marker is carried forward on every later write, so a setting left in place cannot retire a later exhaustion at the same ceiling, which refuses again as new evidence. Evidence is never expired on a timer; only this deliberate act retires it.

**What the exhaustion counter cannot see, and why a zero on it is not a clean bill of health.** It counts *managed* `OutOfMemoryException` observed first-chance, which is the form the documented failure takes: the exceptions are caught and surface as STORAGE errors, so nothing terminates and no unhandled-exception path ever sees them. A cgroup out-of-memory kill is a different path entirely - `SIGKILL`, no exception, no opportunity to record anything - and is counted here as zero. **The absence of a recorded exhaustion is therefore not evidence that the grant was sufficient.** Read this counter beside the container's restart count and `OOMKilled` status, which is where that path is visible. The only residue a kill leaves inside the container is a previous run's record still reading `Admitted`, which is ambiguous - a host reboot and an orchestrator rescheduling leave the same - so it warns and never refuses.

**Zero semantics.** All four are observable, published from process start with a real value, so an absent series means the host did not construct the meter and never that nothing happened; a zero on the exhaustion counter is a measured absence of managed exhaustion so far this run. `lattice_repocontext_heap_insufficient_limit_bytes` is the deliberate exception and publishes *no measurement at all* rather than a zero when nothing is recorded, because a zero there would read as an exhaustion at a ceiling of zero bytes, which no grant is smaller than. None of the four carries a tenant dimension.

### Agent-memory backup protection

The container captures the durable agent-memory tree to an external sink on a cadence. Until issue #2640 that subsystem published **no series at all**, so a deployment on which every capture threw could not be alerted on by any rule: the evidence existed only as a log line and as a status object nothing exported. Five instruments close that, all of them observable and therefore published from process start with a real value rather than appearing on a first occurrence:

| Instrument | Meaning |
|------------|---------|
| `lattice_repocontext_backup_state` | Protection as a numeric state (see below). Only `5` means the tree is captured as configured. |
| `lattice_repocontext_backup_captures_total` | Captures this container has completed since it started. |
| `lattice_repocontext_backup_last_full_entries` | Key descriptors carried by the most recent full capture's manifest. |
| `lattice_repocontext_backup_sink_backups` | Backups of the tree found in the external sink, or `-1` when the sink has not been enumerated. |
| `lattice_repocontext_backup_incremental_fallbacks_total` | Incremental captures the capture service silently promoted to full ones. |

The state values are `0` disabled, `1` failing with nothing ever captured, `2` configured but nothing captured yet, `3` capturing but the last full capture described zero entries, `4` failing after an earlier success, and `5` protected.

**They are identifiers, not a severity scale, so alert on `lattice_repocontext_backup_state != 5` rather than on a threshold.** Only the last value means the tree is protected as configured; the rest are distinct conditions with no useful ordering between them. The distinction that matters most is between `1` and `4` - both are failing, but `1` means nothing this container produced is recoverable at all, while `4` means an earlier capture survives and only the cadence is broken.

**The counts are what make a state readable, so read them together.** A `0` on `lattice_repocontext_backup_last_full_entries` after a successful capture means an empty or wrongly-scoped selection was captured, which succeeds and reports success through every other signal while protecting nothing - that is what state `3` reports. On `lattice_repocontext_backup_sink_backups`, `0` and `-1` are different facts: `0` means the sink was readable and empty, `-1` means it was never successfully read. That series counts what is recoverable after the store is destroyed, which `lattice_repocontext_backup_captures_total` cannot, because that counts only what this process captured.

A series that is **absent** rather than valued means the host did not construct the meter, or the collector refused the series at one of its ceilings. It never means backup is healthy. This is why every instrument here is observable and constructed unconditionally, including on a deployment with no sink configured, which reports state `0` as a value: an instrument created on a first failure would be missing during exactly the window an alert is meant to cover, and a series first created late can be refused outright by the series cap.


### SQLite grain-storage lock attribution

On the `local` profile every tree shares one SQLite file, and SQLite admits one writer at a time. A lock storm recorded on a deployed container (issue #2431) could only be attributed afterwards by proximity - which grain types appeared in the log lines near each `database is locked` - and log lines from concurrent activations interleave, so that was never attribution. It also could not say whether the busy window had actually been exhausted, or how many writers were queued when a write failed.

The SQLite grain-storage arm therefore wraps the provider in an attributing decorator. It changes no timeout, rethrows the provider's own exception unchanged, and ignores every failure that is not a lock failure. It also bounds how many writes contend at once, and re-issues a lock failure on the writes whose loss generates more writes (see [Write convoy: bounded concurrency and re-issue](#write-convoy-bounded-concurrency-and-re-issue) below). For each failure whose cause chain holds `SQLITE_BUSY` or `SQLITE_LOCKED` it writes one `GrainStorageLockContention` warning (category `Orleans.Lattice.Api.Mcp.RepoContext.Host.RepoContextLockAttributingGrainStorage`) carrying:

| Field | Meaning |
|-------|---------|
| `Operation` | `read`, `write` or `clear`. |
| `GrainType`, `GrainId`, `StateName` | The grain whose own call failed - attribution, not proximity. |
| `SqliteErrorCode`, `SqliteExtendedErrorCode` | The primary and extended result codes, so `SQLITE_BUSY_SNAPSHOT` (517) and `SQLITE_BUSY_RECOVERY` (261) are told apart from a plain busy. |
| `ElapsedMs`, `BusyWindowMs`, `Wait` | How long the call ran against the busy window read from the provider's own connection string. `Wait` is `exhausted` when it failed at or after the window and `early` when SQLite refused the lock before it. |
| `WritesAtEntry`, `WritesAtFailure`, `PeakWrites`, `ReadsAtFailure` | The write convoy - writes and clears in flight, counting the failed call when it is one - when the call started and when it failed, its high-water mark since start, and the reads in flight beside it. |
| `Attempt`, `Retrying` | Which attempt of the call failed (1 for the first), and whether the decorator will re-issue it. Every failed attempt writes its own line. |

Writes and clears form the convoy because both need the write lock; reads are reported beside it, because in `WAL` journal mode a reader does not queue for that lock. Seven instruments on the host meter carry the same evidence in aggregate:

| Instrument | Meaning |
|------------|---------|
| `lattice_repocontext_grain_storage_lock_failures_total` | Lock failures by `operation` and `wait`, one per failed attempt. |
| `lattice_repocontext_grain_storage_lock_retries_total` | Re-issued writes and clears by `operation` and `outcome` (`recovered` or `gave_up`), one per operation rather than per attempt. |
| `lattice_repocontext_grain_storage_lock_convoy_width` | Writes in flight when each lock failure surfaced; `_sum / _count` is the mean width at failure. |
| `lattice_repocontext_grain_storage_writes_in_flight` | Writes and clears in flight now. |
| `lattice_repocontext_grain_storage_writes_in_flight_peak` | The most writes and clears in flight at once since start. |
| `lattice_repocontext_grain_storage_write_gate_admissions_total` | Writes and clears reaching the write gate by `operation` and `admission` (`immediate`, `queued`, `timed_out` or `unbounded`), one per attempt. |
| `lattice_repocontext_grain_storage_write_gate_queued` | Writes and clears waiting for admission now. These hold no connection and no lock, so unlike the in-flight gauge this depth costs the store nothing. |

**Read `wait` first.** A convoy outlasting the busy window fails `exhausted`, with a wide `WritesAtFailure`; a lock SQLite refuses without waiting fails `early`, whatever the convoy. The two call for opposite remedies - widening the write path against throttling the convoy - which is why they are separate arms rather than one total. The peak gauge exists because a scrape interval is far wider than a convoy, so the instantaneous gauge can sample either side of one.

**Zero semantics.** Every arm of the failure counter, and the `write` and `clear` arms of the retry and gate-admission counters, are published at zero from process start, so an absent series means the host did not construct the meter or the collector refused it, never that no lock failure happened. The convoy-width summary is the exception: a zero sample would bias its mean, so it is absent until the first failure; read its absence against the failure counter. None carries a tenant dimension, because the grain store is shared by every tree on the host. Reminders share the same SQLite file but are not wrapped, so a reminder write can hold the lock without appearing in the convoy.

To provoke the condition rather than wait for it, hold the write lock from a second connection with `BEGIN IMMEDIATE`: every writer queued behind it waits out the window and fails `exhausted`. `RepoContextLockAttributingGrainStorageTests` does exactly that against Orleans' real ADO.NET provider and this host's schema.

#### Write convoy: bounded concurrency and re-issue

SQLite has one writer. The attribution above measured what ignoring that costs (issue #2419): a checkpoint write failing after `15016 ms` against a `15000 ms` busy window, with `106 peak` concurrent writes and `reads in flight 0`. Past a small width the extra concurrency buys no throughput at all, because only one of those writers can hold the lock; the surplus is converted directly into exhausted windows. It is not confined to bulk maintenance either - a routine incremental reconcile of seventeen changed files reproduced it.

Two mechanisms address it, and they work in opposite directions: one reduces the contention, the other survives what remains.

**The write gate bounds concurrency.** A write or clear waits for admission before it reaches the provider, up to `8` at once, and a writer that is not admitted within `5 s` proceeds anyway. Queueing at the gate is strictly cheaper than queueing inside SQLite: a writer waiting here holds no connection, takes no lock and burns none of its busy window, so when it is admitted its whole window is still ahead of it. A writer waiting inside SQLite is spending the budget that decides whether its write survives. Read `..._write_gate_queued` as the gate doing its job and a rising `admission="timed_out"` arm as the bound being too tight - or the store too slow - for the offered load, because those writers are contending exactly as they did before the gate existed. Reads are never gated. The gate fails open by design: it sits in front of every grain-storage write the host makes, so its worst case has to be the behaviour that shipped without it.

**Re-issue covers the writes whose loss generates more writes.** A dropped write of that kind is not one lost write, it is the next burst: the leaf's write commits the durable projection checkpoint advance, and the advance is already applied in memory when it is made, so dropping it unretried leaves the leaf to re-enter replay over the span it had already applied (`re-entered replay WITHOUT its persisted checkpoint having advanced ... partition gap 678 entries`) and that replay issues more writes into the convoy that dropped the first one. So the decorator re-issues a lock failure on a write or clear to the leaf and its snapshots (`leaf`, `leaf-snapshot`, `leaf-snapshot-segment`), the shard root (`shardroot`), or the WAL materialiser pin store (`wal-materialiser-pins`, bucketed as `wal-materialiser-pins~b{n}`, whose stale published pin holds the WAL trim floor down - issue #3761 item 6). Up to two re-issues, after a backoff of 250 ms doubling per re-issue and jittered between half and all of it, so writers that failed together do not re-queue together. Neither the admission nor the convoy is held across that backoff.

The set is an allow-list, not everything: a state whose loss does not generate more writes is left to fail, because re-issuing it would add load to a contended writer for no reduction in future load.

A re-issue is safe because the grain-state write is one autocommit statement: a lock failure rolls it back whole, and the provider assigns the new ETag to the grain state only after the statement succeeds, so the re-issue presents the same ETag against an unchanged row. Nothing in that argument is specific to a state name. Reads are never re-issued - a `WAL`-mode reader does not queue for the writer lock - and nor is any failure that is not a lock failure, since a constraint violation is a verdict on the data rather than on contention. Orleans' ADO.NET provider still logs its own `Error writing grain state` line for each failed attempt, so read a recovered write through `lattice_repocontext_grain_storage_lock_retries_total{outcome="recovered"}` rather than by the absence of that line; `outcome="gave_up"` is a write whose lock failure reached the grain even after every allowed re-issue.

Every failed attempt is still attributed and counted as a lock failure, so a recovered write never reads as an uncontended one - the convoy stays visible in the exposition exactly when the retry starts absorbing it.