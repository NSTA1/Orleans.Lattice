# TLA+ specification of the two-phase log store

`WalTwoPhaseCommit` models how the Azure Table log provider stores a batch: first its rows, then a line in the
manifest together with `TAIL`. A small batch is packed: its line carries its rows, and one transaction
stores and commits it. The module asks when a caller may be told that a batch is stored, and what
the store may delete after a failure. Two silos may both believe that they own the shard.
The [refinement note](Refinement.md) maps the module to the code.

The other models of the log take a confirmed record for a stored one. That was an assumption, and
it was wrong for this provider (#7016). Here it is the invariant `ConfirmedIsVisible`.

The module belongs to the WAL area and has a directory of its own because a new file beside the
WAL modules makes all of them run again in CI. [`spec/README.md`](../README.md) describes the
layout every module follows, how to run TLC and why TLC runs in CI.

## Files

| File | What it is |
|------|-----------|
| [`WalTwoPhaseCommit.tla`](WalTwoPhaseCommit.tla) | Three batches, two silos, one shard: both phases, packed batches beside those with rows, failures whose outcome is known or not, rows that are stored late, the resync and its deletions, a silo that stops and a second one that opens the shard. |
| [`WalTwoPhaseCommit.cfg`](WalTwoPhaseCommit.cfg) | Its TLC model. |
| [`WalTwoPhaseCommit.OldFirst.cfg`](WalTwoPhaseCommit.OldFirst.cfg) | A rolling upgrade: the first silo still confirms by the old rule. |
| [`WalTwoPhaseCommit.NewFirst.cfg`](WalTwoPhaseCommit.NewFirst.cfg) | A rolling upgrade: the second silo still confirms by the old rule. |
| [`WalTwoPhaseCommit.manifest.json`](WalTwoPhaseCommit.manifest.json) | Its manifest. |
| [`mutations/`](mutations/) | Its mutation catalogue. |
| [`Refinement.md`](Refinement.md) | Its refinement note. |

## What is checked

| Property | Kind | What it states |
|----------|------|----------------|
| `TypeOK` | invariant | Every variable stays in its domain. |
| `ConfirmedKept` | invariant | The rows of a confirmed batch are never deleted. |
| `ConfirmedIsListed` | invariant | The manifest names every confirmed batch, and not another one in its place. |
| `ConfirmedIsVisible` | invariant | A confirmed batch is visible from the moment it is confirmed. |
| `ConfirmedVisibleAtRest` | invariant | Once nothing is under way, every confirmed batch is visible. It is the weaker form that the old rule was meant to keep. |
| `OffsetsOnce` | invariant | No offset is stored twice. |
| `TailCoversVisible` | invariant | `TAIL` is never below a visible batch. |
| `OneAnswer` | invariant | No caller is told both that a batch is stored and that it failed. |
| `VisibleStays` | action | What readers can see stays, also a batch whose caller was told that it failed. |
| `ResyncFreesTheNextPlace` | action | After a resync the place of the next batch is free. |
| `NoBatchAppearsBelowReaders` | action | Once a silo has resynced, no batch becomes visible below what its readers can have passed. |
| `EveryWriteAnswered` | liveness | Every caller gets an answer. |

## Defects

| Issue | What goes wrong | Mutation |
|-------|-----------------|----------|
| #7016 | A batch was confirmed before its own second phase, and was lost when that phase failed or never ran (found by reading; fixed) | `ConfirmedAfterThePhaseBefore`, `ConfirmedByAReplacedSilo` |
| #7017 | A silo that found its place taken deleted the rows there by its own record of failures. They could be another silo's (found by this module; fixed) | `CollisionClearsByTheRecordAlone`, `ProofTakesAnothersBatchForItsOwn` |
| #7017 | A resync deleted the batches above a gap, which another silo could still commit or write again (found by reading, while this module was written; fixed) | `ResyncDeletesAboveTail`, `ResyncWritesTailBeforeItDeletes` |
| #7107 | A silo that was replaced without knowing it confirmed a batch at a free place below `TAIL`, which readers had passed already (found in a review of this module, which refused such a batch where production did not; fixed) | `StartsBelowTail` |

## Counts

| Module | Invariants | Properties | Actions | Mutations | Behaviour rows | Distinct states |
|--------|------------|------------|---------|-----------|----------------|-----------------|
| `WalTwoPhaseCommit` | 8 | 4 | 18 | 33 | 28 | 1,721,020 |

The variants have 522,191 (`OldFirst`) and 498,743 (`NewFirst`) distinct states.
