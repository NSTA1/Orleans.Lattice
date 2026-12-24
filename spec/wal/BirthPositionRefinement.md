# Refinement note: where a new leaf starts to read, mapped to production

This note maps [`WalBirthPosition.tla`](WalBirthPosition.tla) to Orleans.Lattice as it exists in code. It is a
documented mapping, not a refinement proof: the gates check its names, detectors and coverage,
and none checks its claims.

A leaf that a division has created holds nothing below its birth position b, and its pin starts
there. When it opened again without a stored snapshot it read the log from the start, saved a
snapshot half way, below b, and the log was trimmed to its pin. The next opening then found a
gap and refused every call for good, although nothing was missing (#7003). The leaf now stores
b in its row and starts there.

The model opens every leaf twice from the same stored state: once by the new rule, and once, as
a ghost, by the old one. `NeverQuieterThanBefore` and `RefusesNoMoreThanBefore` say that the
new rule is never the worse of the two. Four other rules were tried first, and each is now a
mutation that fails:

- `StartsAtThePin`: an operator rebuild leaves the pin high while the log below it still holds
  records the leaf needs.
- `ClaimsHeldBackBelowThePin`: a snapshot that claims nothing looks as if nothing could be
  missing, and the leaf opens with rows missing.
- `RebuildLeavesBAlone`: a rebuilt leaf refuses again at once.
- `ComparesWithTheCheckpoint`: a leaf without a snapshot reads from the start whatever its
  checkpoint says, so it saved a claim below b again.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `head`, `tail` | The next offset of the log partition, and the oldest it still serves. | The WAL shard. |
| `pin` | The leaf's pin: the log may be trimmed up to it. | The materialiser pin that `BPlusLeafGrain.SeedDurableMaterialiserBlockPinAsync` seeds at birth. |
| `late` | A trim that read its pins before the division is under way. | A pass of the WAL garbage collector. |
| `mine`, `waived` | The leaf's acknowledged records, and those an operator has given up. | No counterpart: the promise to the callers. |
| `row` | The stored row: checkpoint, covered flag, b, and the rebuild's mark on b. | `LeafNodeState`, with `LeafNodeState.SnapshotCoveredPartitions`, `LeafNodeState.BirthReadPositions` and `LeafNodeState.BirthReadPositionsRebuilt`. |
| `snap` | The stored snapshot: its claim and its rows. | `LeafSnapshotBlob`. |
| `up`, `cache`, `rp` | Whether the leaf is down, reading, open or refuses; its rows; its read position. | The replay barrier, the row cache and `BPlusLeafGrain.GetCurrentCheckpointForPartition`. |
| `slice` | A record read and not yet looked after. | A slice in `BPlusLeafGrain.ReplayPartitionAsync` before anything of it is applied. |
| `cov` | The highest claim it believes to be stored. | `BPlusLeafGrain.DurableSnapshotCoverageForPartition`. |
| `from`, `atB` | Where this opening started, and whether at b. | The start that `BPlusLeafGrain.StartAtBirthPositionAsync` chooses. |
| `old`, `spoiled`, `odd`, `rebuiltAt`, `known` | The old rule's opening, and what has happened to the leaf. | Ghosts, with no production counterpart. |
| `faults` | Environment faults spent. | A bound of the instance. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Write` | An open leaf appends a record and applies it. | The leaf's write path. | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `OtherLeafWrites` | Another leaf appends to the same partition. | The same, in another leaf. **Environment action.** | Yes: `BPlusLeafGrainTests.Record_of_another_author_that_the_donor_never_read_is_still_found_by_the_born_leaf`. |
| `Trim` | The log is trimmed up to the pin. | The WAL garbage collector. **Environment action.** | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `LateTrim(t)` | A trim that never saw the new pin passes it (#7008). It stops at the head it had read. | The same, when it read the pins before the birth. **Environment action.** | Yes: `BPlusLeafGrainTests.Birth_position_the_log_is_trimmed_past_is_ignored_and_never_claimed`. |
| `PersistCheckpoint` | The row stores the read position. | `BPlusLeafGrain.PersistAsync`. | Yes: `BPlusLeafGrainTests.Birth_position_the_log_is_trimmed_past_is_ignored_and_never_claimed`. |
| `Save` | A snapshot is stored, at any position, also half way through an opening. | `BPlusLeafGrain.CaptureSnapshotCoreAsync`. | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `FalseSave` | A silo of v10.6.0 takes a failed save for a stored one (#6999). | `BPlusLeafGrain.RecordDurableSnapshotCoverage` after a save that was not stored. **Environment action.** | Yes: `LeafSnapshotStorageGrainTests.Advancing_capture_replaces_the_unapplied_records`. |
| `PublishPin` | The covered flag is stored, and then the pin rises. | `BPlusLeafGrain.PersistKeptSnapshotCoverageMarkerAsync` and `BPlusLeafGrain.ResolveDurablePinForPartition`. | Yes: `BPlusLeafGrainTests.Rebuilt_leaf_serves_what_the_log_holds_and_refuses_once_more_of_it_is_trimmed`. |
| `ReadOn` | An open leaf reads on to the head. | A drive through `BPlusLeafGrain.ReplayPartitionAsync`. | Yes: `BPlusLeafGrainTests.Record_of_another_author_that_the_donor_never_read_is_still_found_by_the_born_leaf`. |
| `Stop` | The activation ends. | The end of the activation. **Environment action.** | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `Open` | The leaf loads its snapshot and chooses its start: b if it lies above the old start and is not trimmed past; the old start if b is trimmed past; a refusal if a rebuild has marked that b. | `BPlusLeafGrain.StartAtBirthPositionAsync`, after `BPlusLeafGrain.TryRehydrateFromSnapshotAsync`. | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`, `BPlusLeafGrainTests.Leaf_with_a_checkpoint_but_no_snapshot_starts_at_its_birth_position`, `BPlusLeafGrainTests.Birth_position_the_log_is_trimmed_past_is_ignored_and_never_claimed` and `BPlusLeafGrainTests.Rebuilt_leaf_serves_what_the_log_holds_and_refuses_once_more_of_it_is_trimmed`. |
| `Read` | The replay reads the next record. A trimmed stretch is passed over. | `BPlusLeafGrain.ReplayPartitionAsync`. | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `ReadSlice` | The same behind a marked b; the record does not count yet. | `BPlusLeafGrain.ReplayPartitionAsync`. | Yes: `BPlusLeafGrainTests.Rebuilt_leaf_refuses_when_the_log_is_trimmed_while_it_reads`. |
| `Look` | The slice counts if it was still there when it was read. Otherwise the leaf refuses. | `BPlusLeafGrain.MayStoreReplayProgressAsync` before anything is stored, and `BPlusLeafGrain.FinishReplayReadsAsync` after the last read. Until then nothing that was read counts. | Yes: `BPlusLeafGrainTests.Rebuilt_leaf_refuses_when_the_log_is_trimmed_while_it_reads`. |
| `OpeningEnds` | The replay has reached the head, and the leaf opens. | The end of `BPlusLeafGrain.ExecuteActivationReplayAsync`. | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `LoseSnapshot` | The stored snapshot is lost. | Lost storage. **Environment action.** | Yes: `BPlusLeafGrainTests.Rebuilt_leaf_serves_what_the_log_holds_and_refuses_once_more_of_it_is_trimmed`. |
| `Rebuild` | An operator rebuilds the leaf. Without a snapshot the covered flag goes, and b rises to just below the oldest record and is marked. | `BPlusLeafGrain.RebuildProjectionFromWalAsync` with `BPlusLeafGrain.ForgetKeptSnapshotCoverage` and `BPlusLeafGrain.RaiseBirthReadPositionsToTailAsync`. | Yes: `BPlusLeafGrainTests.Rebuilt_leaf_serves_what_the_log_holds_and_refuses_once_more_of_it_is_trimmed`, `BPlusLeafGrainTests.Rebuild_never_lowers_a_birth_position` and `BPlusLeafGrainTests.Rebuild_leaves_an_unknown_birth_position_unknown`. |
| `OlderSiloDropsB` | A silo of an older build rewrites the row and drops b and its mark. | A row write by v10.6.0. **Environment action.** | Yes: `BPlusLeafGrainTests.Rebuild_leaves_an_unknown_birth_position_unknown`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock. | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `BirthLeafOpens` | A leaf born by a division opens again, whatever snapshot saves failed or stopped half way. It refuses only when a stored snapshot is gone. | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows`. |
| `OpenLeafIsWhole` | An open leaf holds every record it has acknowledged. | Yes: `BPlusLeafGrainTests.Leaf_whose_first_saves_failed_opens_after_a_half_snapshot_and_the_trim_its_birth_pin_allows` and `BPlusLeafGrainTests.Record_of_another_author_that_the_donor_never_read_is_still_found_by_the_born_leaf`. |
| `NeverQuieterThanBefore` | From the same stored state, a leaf never opens with rows missing where it would have refused, or served everything, before #7003 was fixed. | Yes: `BPlusLeafGrainTests.Rebuilt_leaf_refuses_when_the_log_is_trimmed_while_it_reads` and `BPlusLeafGrainTests.Rebuilt_leaf_serves_what_the_log_holds_and_refuses_once_more_of_it_is_trimmed`. |
| `RefusesNoMoreThanBefore` | Nor does it refuse where it would have served everything, but for a position that a rebuild has marked. | Yes: `BPlusLeafGrainTests.Birth_position_the_log_is_trimmed_past_is_ignored_and_never_claimed` and `BPlusLeafGrainTests.Rebuild_leaves_an_unknown_birth_position_unknown`. |
| `RebuildRepairs` | A rebuilt leaf does not refuse again until the log is trimmed further. | Yes: `BPlusLeafGrainTests.Rebuilt_leaf_serves_what_the_log_holds_and_refuses_once_more_of_it_is_trimmed`. |
| `MarkedPositionHolds` | Behind a marked position no row goes missing without a refusal, unless a stored claim has taken its place. | Yes: `BPlusLeafGrainTests.Rebuilt_leaf_refuses_when_the_log_is_trimmed_while_it_reads`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **Quiet openings that are older than this rule.** In the model a log that is trimmed while a
  leaf reads it is passed over in silence, unless a rebuild has marked b, and `OpenLeafIsWhole`
  leaves these leaves out. Production is stricter since #7009: every leaf looks, and one whose
  snapshot once covered a partition refuses when the stored one claims nothing there. It is also
  milder in one place: it opens although its position was trimmed past, when only records from
  before the birth of the shard's first leaf are gone. The model has none of the three yet, so
  `RefusesNoMoreThanBefore` speaks for the rule of #7003 only.
  Production symbols: `BPlusLeafGrain.ThrowIfRecordsAreMissingAsync`, `BPlusLeafGrain.NoteLogEndsAtBirthAsync`.
- **Over a longer life the new rule can meet an old fault that the old rule escaped.** The two
  comparing properties start both rules from the same stored state. A leaf that the old rule had
  shut for good can live on, and later run into the quiet opening above.
  No production symbol: the gap is in what the properties compare.
- **A division that stores no b.** The model's division always knows b. Production stores none
  for a division that is resumed, or while the donor holds undecided work for a moved key
  (`BPlusLeafGrain.HoldsUndecidedWorkFrom`), and stores -1 where the donor cannot prove the position
  (`BPlusLeafGrain.ProvenReadPositions`). Such a leaf opens by the old rule, which the model has as a b
  of -1. Pinned by `BPlusLeafGrainTests.Division_stores_no_birth_position_while_a_moved_key_has_an_undecided_batch`
  and `BPlusLeafGrainTests.Record_of_another_author_that_the_donor_never_read_is_still_found_by_the_born_leaf`.
  Production symbols: `BPlusLeafGrain.HoldsUndecidedWorkFrom`, `BPlusLeafGrain.ProvenReadPositions`.
- **One partition, and no deferred work.** A leaf reads several partitions and keeps records it
  cannot apply yet; [`DeferredReplayWork`](DeferredReplayWorkRefinement.md) has both. b is kept
  for each partition on its own.
  No production symbol: the gap bounds the checked instance.
- **The instance is small.** One leaf born at offset -1, 0 or 1, four offsets, and two faults.
  No production symbol: the gap bounds the checked instance.
