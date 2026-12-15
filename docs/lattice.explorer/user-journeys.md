---
agent_spec: "docs/agents/capabilities.yaml"
---

# Explorer user journeys

The Explorer user journeys are a role-ordered, end-to-end test series that drives
every area of the Explorer through a real browser, against a production-shaped
cluster on Azurite, in CI. They live in `test/lattice.explorer.e2e/` and were
built by epic [#5401](https://github.com/NSTA1/Orleans.Lattice/issues/5401).
This page describes what the journeys are, how to run them, how CI gates them,
and how known defects are tracked while they stay open.

They complement, and do not replace, the component tests in
`test/lattice.explorer/` (bUnit) and the single-host browser tests in
`test/lattice.explorer.uitests/`.

## The estate

Each journey runs against an *estate* that the harness starts for it:

- Real host processes: a two-silo west region behind a TLS gateway with active
  health checks, an Explorer head whose one endpoint is that gateway, and a
  line-feed service that writes orders into the cluster.
- Every storage provider on Azurite, with the backup sink on a separate
  account. An estate with an east region adds a third account for east,
  peers the regions for replication, and runs its own pinned Prometheus
  container. When the harness starts a region's account it also starts two
  extra table-only accounts that the region's WAL is spread across (see
  [Running journeys locally](#running-journeys-locally)).
- Two storylines, one estate each: **Contoso**, a non-tenanted manufacturing
  estate that carries the main story, and **Fabrikam**, a tenanted hosting
  provider that carries the tenancy storyline.

The journey hosts (`JourneySilo`, `JourneyExplorer`, `JourneyGateway` and
`LineFeed`) live under `test/lattice.explorer.e2e/Hosts/`. Every table and
container an estate creates carries a run-unique prefix.

## Chapters and personas

A journey is one *chapter* of a storyline, played by one or more personas, each
signed in to their own browser session. Chapters are ordered by role:

| Group | Chapters | What they cover |
|---|---|---|
| Admin (Contoso) | A1 to A12 | First contact, the access model, provisioning, schema, apps, backups, replication, capacity and WAL operations, telemetry and the cluster area in depth. |
| Users (Contoso) | U1 to U6 | A data steward's day, a schema owner's week, a team on the task board, the auditor's review, personalising the console, and the schema rule workshop. |
| Crisis (Contoso) | C1 to C4 | Incident recovery, silo failover, offboarding, and running the console under a subpath. |
| Tenancy (Fabrikam) | T1 to T7 | Tenant onboarding through region lifecycle. |

The story outline (`Story/StoryOutline.cs`) declares every chapter with its
tracking issue and the chapters it depends on. A chapter's GitHub issue is the
source of truth for its steps.

Each journey lives in its own folder, `Journeys/<id>/`, derives from
`JourneyChapter`, and declares its chapter with `[JourneyChapter]`. Adding a
journey edits no shared file: the CI planner discovers it from the directory.

Every step ends in a *checkpoint* that sweeps the page with axe-core, fails on a
browser console error or on an Explorer or gateway `fail:` or `crit:` log
record, and files a masked, full-page screenshot with its SHA-256 in
`artifacts/screenshots/<jid>/manifest.json`.

## Run modes

`LATTICE_E2E_MODE` selects how the journeys run:

- **`isolated`** (the default when the variable is unset). Each chapter gets a
  fresh estate. The chapter's *contracts* establish and verify everything it
  consumes through the APIs, its UI steps run, and its own contract verifies
  what it produced. Isolated mode answers "does this one journey work?".
- **`story`**. One estate per storyline. The chapters run in dependency order
  with nothing seeded, each consuming what the chapters before it produced
  through the UI. A failed chapter blocks its dependants, which are reported as
  blocked, by name, and never as passed. A chapter whose journey does not exist
  yet is *stood in* by its contract, and the report says so.

Any other value fails the run rather than falling back to a default.

## Chapter contracts

A *chapter contract* (`IChapterContract`) seeds and verifies one chapter's state
through the facades, never through the UI. `EstablishAsync` produces the
chapter's state and must be idempotent; `VerifyAsync` asserts it. Contracts are
found by reflection, and a session establishes each one at most once, in
dependency order.

Contracts are what make isolated mode possible: a chapter can start from the
exact state its predecessors would have left, without running them. The
contract conformance fixtures (`Contracts/<Storyline>ContractConformanceTests.cs`)
run every contract of a storyline in order, so a contract that drifts from its
journey is caught.

Both storylines have contracts: Contoso's came in phase 1, and Fabrikam's
(T1 to T7) in phase 2 (see [Phase 2](#phase-2)). The CI planner plans a
storyline's story leg only once the tree holds a contract for one of its
chapters, so both `story-contoso` and `story-fabrikam` run.

## Running journeys locally

You need Docker (for Azurite and, on an estate with an east region, Prometheus)
and the Playwright Chromium browser. Building the test project also builds the journey hosts, so a local
run launches what it just compiled. When no storage connection strings are set,
the harness starts an Azurite container for each account it needs and removes
it with the estate.

Run one journey in isolated mode, here A3:

```powershell
dotnet build test/lattice.explorer.e2e --configuration Release
$env:LATTICE_E2E_REQUIRED = '1'
dotnet test test/lattice.explorer.e2e --no-build --configuration Release `
  --filter "FullyQualifiedName~Orleans.Lattice.Explorer.EndToEnd.Tests.Journeys.A3."
```

Run the Contoso storyline in story mode:

```powershell
$env:LATTICE_E2E_MODE = 'story'
$env:LATTICE_E2E_REQUIRED = '1'
dotnet test test/lattice.explorer.e2e --no-build --configuration Release `
  --filter "FullyQualifiedName~Orleans.Lattice.Explorer.EndToEnd.Tests.Story.ContosoStoryTests"
```

Set `LATTICE_E2E_REQUIRED=1`, as CI does. Without it, a workstation that cannot
start or reach storage reports the fixtures as inconclusive, which a test run
summary counts as neither passed nor failed. With it, unreachable storage fails
the run.

The lane also reads `LATTICE_E2E_STORAGE`, `LATTICE_E2E_BACKUP_STORAGE` and
`LATTICE_E2E_EAST_STORAGE` (connection strings to existing accounts),
`LATTICE_E2E_HOSTS_DIR` (a directory of published hosts, as CI publishes them
once per job), `LATTICE_E2E_VIEWPORT`, `LATTICE_E2E_TRACES` (set to `always` to
keep every persona session's Playwright trace, not only a failed test's), and
`LATTICE_E2E_PROMETHEUS_BINARY` (a
Prometheus binary of the pinned version, run as a local process in place of
the Prometheus container where there is no Docker daemon).

Each region's WAL is spread across its primary account and two extra table-only
accounts, through the per-tree `LatticeOptions.WalStorageProvider` resolver, because
one Azurite process serves on one core and the story estate saturates it. When the
harness starts a region's account it also starts that region's extra accounts.
`LATTICE_E2E_WAL_STORAGE` and `LATTICE_E2E_EAST_WAL_STORAGE` name them instead, as
`|`-separated connection strings. With an existing region account and no list, the
region's WAL stays on its primary account.

The per-tree resolver hashes a whole tree to one account, so a hot tree's
partitions still share one Azurite process. Each silo therefore also registers
keyed providers `wal-spread-0` to `wal-spread-2` (`wal-spread-0` on the primary
account, the others on the extra accounts), and the A8 contract places
`factory-telemetry`'s WAL partitions round-robin across them with the admin WAL
placement API, as a deployment would provision a hot tree. Partition 0 is left
out: A8 moves it to `wal-secondary` and reclaims it first. The spread runs after
A8's resize, because a resize does not carry the source tree's placement over.

## CI gating

The journeys run in their own advisory workflow,
`.github/workflows/explorer-journeys.yml`. Its planner,
`.github/workflows/explorer-journeys-plan.py`, decides which legs a run executes;
its docstring is the contract, and its self-test pins it.

| Leg | What it runs |
|---|---|
| `harness` | Every end-to-end fixture that is not a journey, a story, the coverage gate or contract conformance: the estate smoke test, fault seams, parity, checkpoints, and the catalogue and outline checks. It also stops Azurite and requires the smoke fixture to fail, proving the lane fails closed. |
| `isolated-<jid>` | One leg per folder under `Journeys/`, in isolated mode. |
| `contract-<chapter>` | One leg per story-only chapter: a chapter with a contract but no `Journeys/<id>` folder yet. Since phase 2 every chapter has its journey, so the set is currently empty; the leg exists for a chapter whose contract lands before its journey. It runs that chapter's case of its storyline's conformance fixture alone on a fresh estate: the chapters it consumes are established through their contracts in story order, as isolated mode does, then the chapter's own contract is established and verified. The set is discovered from the tree, so a chapter's leg disappears when its journey lands. |
| `story-contoso`, `story-fabrikam` | Each storyline in story mode on one estate, once the tree holds a contract for one of its chapters. |
| `contract-conformance` | One shard per storyline's conformance fixture. |
| `story-contoso-narrow` | Nightly, or a `workflow_dispatch` with the `narrow` input set: the Contoso story at a 390x844 viewport. |
| `coverage-gate` | Runs after the legs and unions every leg's coverage hits. |

Which legs run depends on the event:

- **A member pull request into an integration branch**, and **any other pull
  request that is not a landing pull request** (an ordinary pull request into
  `main` or a release line), runs the `harness` leg and the isolated legs of
  the chapters it touches. A file under an Explorer area folder
  (`src/lattice.explorer/UI/Areas/<Area>/`) adds the chapters whose sources
  name that area. Any other file that can change what a journey sees - the
  rest of the Explorer, the harness, the hosts, a facade, or the lane itself -
  runs every isolated leg. Documentation feeds no chapter. Contract legs follow
  the same rule: a shared file, which includes anything under `Contracts/` and
  the rest of the harness, runs every contract leg; an area file runs the
  contract legs whose chapter, or a chapter it consumes, has a contract naming
  that area; a journey folder runs none. Such a pull request
  runs no story leg and no conformance shard, so an open story defect does
  not redden every pull request that touches the Explorer.
- **A landing pull request** (its head is an integration branch, `*/epic/*`,
  and its base is not), a push, and `workflow_dispatch` run every leg (every
  contract leg included) and every conformance shard. A nightly schedule adds
  `story-contoso-narrow`, as does a dispatch with the `narrow` input
  (`gh workflow run explorer-journeys.yml --ref <branch> -f narrow=true`).
- **A pull request labelled `journeys-full`** runs the full set, as a landing
  pull request does. Adding any other label runs no leg: the planner is skipped,
  and the run takes a concurrency group of its own, so it cannot cancel a run
  already in progress for the pull request.
- **Editing a member pull request's body** runs no leg. It runs the screenshot
  provenance check: every journey pull request carries a
  `## Journey screenshots` section, ordered and captioned, and the check
  matches it against the run it names. `tools/Get-JourneyScreenshots.ps1 -Run
  <id> -Journey <jid>` prints that section for a run.

Legs are routed between GitHub-hosted runners and the self-hosted runner pool
as CI's legs are: the planner runs `.github/workflows/runner-overflow.py`, which
keeps legs hosted while the repository's busy hosted jobs (CI's included) stay
under `HOSTED_RUNNER_BUDGET`, and sends the rest to the pool, longest first. The
planner's `NEEDS_POOL` would pin a `contract-c4` leg to the pool, because it
establishes the whole Contoso storyline in both regions and times out on a
GitHub-hosted runner (#5965), but C4 has its journey, so no such leg is planned
and the pin is currently inert. A
pool leg's name starts with `[pool] `; it runs Azurite from npm and the
Prometheus binary the pool image bakes in. With `RUNNER_POOL` unset every leg
runs hosted. A `workflow_dispatch` run's `hosted_budget` input overrides the
budget for that run, so `0` sends every leg to the pool. See
`tools/ci-runners/README.md`.

On a member pull request, or an ordinary pull request into `main`, the merge
gates are CI (`build-and-test`), UI Tests, the pull request's own isolated
and contract legs, the harness leg, the coverage gate and, on a member pull request,
screenshot provenance. The story legs and contract conformance are advisory:
they run when an integration branch lands, nightly and on demand.

`.github/instructions/testing.instructions.md` describes the lane alongside
the repository's other test tiers.

## The feature-coverage gate

`FeatureCoverage/explorer-features.tsv` catalogues the Explorer's features. Some
rows are reflected from the Explorer's surface, and others are curated against
anchors in these docs. Each journey step records the features it exercises, and
the `coverage-gate` job reports every catalogue feature that has neither a
runtime hit nor a reasoned exemption in `coverage-exemptions.tsv`. It fails on
an exemption for a feature the catalogue does not contain. It currently
reports uncovered features without failing on them (`CoverageGate.Hard`).

## Defects and gaps found by a journey

A journey that finds a problem follows the epic's policy:

- **An Explorer or UI defect** (a page, a component, area gating, wording,
  accessibility) is fixed in the epic, with a regression assertion in the step
  that found it.
- **Any other defect** (core, replication, WAL, storage, scheduling, tenancy,
  the auth engine, a facade, CI infrastructure) is filed as an issue and the
  affected step is wrapped in `KnownDefect("#N", "...")`. The wrapped body
  asserts the defect's *observed symptom*, so the wrapper passes only while the
  defect still reproduces. Once it is fixed the assertion fails, the wrapper
  throws `PendingWrapperResolvedException`, and the step must be unwrapped and
  driven for real. A wrapper can never hide a fix.
- **A missing non-UI concept** is filed as an issue and the step is wrapped in
  `KnownGap("#N", "...")`, which asserts the affordance is still absent and
  fails the same way once it lands.
- **A story chapter stood in by its contract** whose contract fails because of
  a tracked defect is listed in the story fixture's `KnownDefectIssues`. The
  chapter and its dependants are reported against that issue rather than
  failing the leg. A chapter whose journey exists is never tolerated this way.

The `PendingWrapperGateTests` fixture scans the journeys for every wrapper,
lists them in the CI job summary, and fails on any wrapper it cannot read, so
none is hidden. Wrappers do not fail the run (`PendingWrapperGate.Hard` is
off): the epic lands with wrappers, provided each one is counted, reported and
linked to an open issue.

### Wrapper census at landing

At the phase 2 landing (epic [#5585](https://github.com/NSTA1/Orleans.Lattice/issues/5585)) the journeys and chapter contracts carry no `KnownGap` wrappers, no chapter-level `KnownDefectIssues` entries, and the following `KnownDefect` wrappers. Most wrap only the failure branch they name, so a healthy run stays strict; the T2 wrapper runs only when the tenant holds `/resized/` copies. The T3 and T4 wrappers wrap the step itself, because the defect reproduces on every run:

| Issue | Where | Symptom the wrapper asserts |
|---|---|---|
| [#6343](https://github.com/NSTA1/Orleans.Lattice/issues/6343) | `Contracts/Fabrikam/T2Contract.cs` | The tenant tree-count meter counts a tree's physical `/resized/` copy as a second tree. |
| [#6381](https://github.com/NSTA1/Orleans.Lattice/issues/6381) | `Journeys/C1/IncidentAndRecoveryStory.cs` | Reverting a restore under load times out in the per-shard redirect state-write fan-out. |
| [#6382](https://github.com/NSTA1/Orleans.Lattice/issues/6382) | `Journeys/T3/T3Journey.cs` (two sites) | A grantee member cannot list its received grants, so the shared rows are missing. |
| [#6384](https://github.com/NSTA1/Orleans.Lattice/issues/6384) | `Contracts/Contoso/A8Contract.cs` | A shrink reshard under load stalls because its consolidation folds time out behind shard-root purges and merges. |
| [#6398](https://github.com/NSTA1/Orleans.Lattice/issues/6398) | `Journeys/T4/T4Journey.cs` | An operator inside a tenant cannot read the tenant's group and rule history. |

That is six wrapper sites across five issues. The authoritative list for any
run is the one `PendingWrapperGateTests` publishes in that run's job summary.

## Phase 2

Phase 2 (epic [#5585](https://github.com/NSTA1/Orleans.Lattice/issues/5585))
added the cross-region, migration and multi-tenant chapters: the U2 and C1 to C4
journeys, the Fabrikam chapter contracts, and the T1 to T7 journeys. Every
chapter of both storylines now has a journey and a contract, so story mode no
longer stands any chapter in with its contract alone, and `story-fabrikam` runs
alongside `story-contoso`.
