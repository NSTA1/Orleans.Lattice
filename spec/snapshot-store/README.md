# TLA+ specification of the leaf snapshot store

`WalSnapshotStore` models the grain that stores a leaf's snapshot: a store with a memory of its own,
whose writes can fail, and which can go away and start again without the leaf. The WAL below
a stored snapshot is trimmed, so a snapshot that only seems to be stored loses rows.
`WalDurability` in [`spec/wal/`](../wal/README.md) takes a save as one step and cannot show
that. The [refinement note](Refinement.md) maps the module to the code.

It belongs to the WAL area and has a directory of its own because a new file beside the WAL
modules makes all of them run again in CI. [`spec/README.md`](../README.md) describes the
layout every module follows, how to run TLC and why TLC runs in CI.

## Files

| File | What it is |
|------|-----------|
| [`WalSnapshotStore.tla`](WalSnapshotStore.tla) | One leaf, one store, one partition of the log: saves in one piece and in two parts, failed writes that may still land, a store that goes away between two calls, a leaf that opens again, the pin and the trim. |
| [`WalSnapshotStore.cfg`](WalSnapshotStore.cfg) | Its TLC model. |
| [`WalSnapshotStore.manifest.json`](WalSnapshotStore.manifest.json) | Its manifest. |
| [`mutations/`](mutations/) | Its mutation catalogue. |
| [`Refinement.md`](Refinement.md) | Its refinement note. |

## What is checked

| Property | Kind | What it states |
|----------|------|----------------|
| `TypeOK` | invariant | Every variable stays in its domain. |
| `StoredReachesTheLog` | invariant | The stored snapshot and the log together have every write. |
| `SnapshotIsWhole` | invariant | A snapshot has every row that it claims. |
| `AnswerIsStored` | invariant | The store never answers with a snapshot that is not stored. |
| `LeafCanOpen` | invariant | A leaf that opens finds a snapshot that reaches the log. |
| `PinIsCovered` | invariant | The log is given free only up to the stored snapshot. |
| `SendingEnds` | liveness | A snapshot in parts ends, stored or given up. |

## Defects

Both were found outside the model, which came with the fixes.

| Issue | What goes wrong | Mutation |
|-------|-----------------|----------|
| #6999 | A write failed and the store kept answering with the snapshot it had not stored. A leaf that opened again gave the log up to it free (found by an upgrade test; fixed) | `UnsavedSnapshotStaysInMemory` |
| #7000 | A store that was replaced in the middle of a save counted its parts from zero, and the snapshot was stored without its first parts (found by reading; fixed) | `LostStoreCountsFromZero` |

## Counts

| Module | Invariants | Properties | Actions | Mutations | Behaviour rows | Distinct states |
|--------|------------|------------|---------|-----------|----------------|-----------------|
| `WalSnapshotStore` | 6 | 1 | 15 | 16 | 20 | 305,033 |
