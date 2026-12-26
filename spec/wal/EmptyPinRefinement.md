# Refinement note: what a trim may take where a leaf holds nothing

This note maps [`WalEmptyPin.tla`](WalEmptyPin.tla) to Orleans.Lattice as it exists in code. It
is a documented mapping, not a refinement proof: the gates check its names, detectors and
coverage, and none checks its claims.

A leaf reports for each partition of the log how far it is. Where it holds no row, it says
"nothing here up to clock F", stored as a pin with offset -1. The trim may then take every
record up to F. #7051 was that a write to such a partition could be trimmed before any
snapshot had it. A hard stop then lost it, without an error. There were two ways into it, and
v10.6.0 has both:

- `OpenLeafByItsClock`: for an open leaf the trim used the clock the leaf had last reported,
  and not the pin. That clock says what the leaf has applied, not what a snapshot holds.
- `WritesInFlightIgnored`: a write has its stamp before it is logged and stored. A report in
  between found no row, and named a clock at or above that stamp.

The third rule is older (#4641), and `OldStampWithoutHold` leaves it out: a record that brings
an old stamp along is logged only once the partition is held.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `clock` | The leaf's clock | `LeafNodeState.Clock`. |
| `write` | Each write: its step, its stamp, and whether that is an old one | One turn of a write method of `BPlusLeafGrain`, inside `BPlusLeafGrain.BeginWrite`. |
| `log`, `trimmed` | The records of the partition, and how many the trim has taken | The partition in the log's storage provider. |
| `rows` | What the open leaf holds in rows | The leaf's row cache. |
| `pin` | The stored pin: the clock, how many records a snapshot covers, and the hold | The entry of the leaf and partition in `WalMaterialiserPinState`. |
| `open`, `said` | The leaf is open, and the clock it last reported | The leaf's entry in the cursor registry. |
| `saving`, `kept` | A snapshot under way, and the one in storage | `LeafSnapshotBlob`. |
| `stops` | The hard stops so far | A modelling device that bounds them. |

## Action mapping

| Spec action | Protocol step | Code counterpart | Detector |
|-------------|---------------|------------------|----------|
| `Stamp(w, old)` | A write gets the next stamp, or brings an older one | `BPlusLeafGrain.AdvanceClockOrOverride`. | Yes: `BPlusLeafGrainTests.An_empty_report_during_a_write_stays_below_the_writes_stamp`. |
| `AppendRecord(w)` | It is logged; one with an old stamp only once the partition is held | The append of each write method, after `BPlusLeafGrain.RaiseOverrideHoldsForAsync`. | Yes: `WalPartitionReleaseCoyoteTests.Skipping_the_override_hold_lets_the_gc_trim_an_override_stamped_write_issue_4641`. |
| `Land(w)` | It is stored in a row and acknowledged | The write method after its append. | Yes: `TrimBeforeSnapshotIntegrationTests.Acknowledged_write_survives_when_the_leaf_reported_empty_during_its_append`. |
| `WriteElsewhere` | A write to another partition moves the clock | The same methods, for a key of another partition. | Yes: `BPlusLeafGrainTests.An_empty_report_follows_the_clock_of_a_leaf_that_is_never_idle`. |
| `Report` | A checkpoint is stored and the leaf reports. The clock in an empty pin lies below its writes in flight | `BPlusLeafGrain.ReportCursorIfActiveAsync` with `BPlusLeafGrain.ClockBelowWritesInFlight`. | Yes: `BPlusLeafGrainTests.An_empty_report_during_a_write_stays_below_the_writes_stamp`. |
| `SaveBegins` | A snapshot of the rows is taken | `BPlusLeafGrain.CaptureSnapshotCoreAsync`. | Yes: `TrimBeforeSnapshotIntegrationTests.Acknowledged_write_survives_when_the_leaf_reported_empty_during_its_append`. |
| `SaveEnds(stored)` | It is stored and the pin follows, or the save fails | The end of the same method. | Yes: `LatticeWalGcBlockPinHoldTests.An_open_leafs_clock_does_not_trim_what_it_wrote_after_its_empty_pin`. |
| `Trim` | The trim takes one record from the front | `LatticeWalGc.ApplyDurableMaterialiserFloorAsync`. For an open leaf with an empty pin its result is capped by `CapAtOpenLeafPins`. | Yes: `LatticeWalGcBlockPinHoldTests.An_open_leafs_clock_does_not_trim_what_it_wrote_after_its_empty_pin`. |
| `Stop` | The process stops hard | Not applicable: a fault, with no production step. | Yes: `TrimBeforeSnapshotIntegrationTests.Acknowledged_write_survives_when_the_leaf_reported_empty_during_its_append`. |
| `Open` | The leaf opens from its snapshot and the log | The activation of `BPlusLeafGrain`. | Yes: `TrimBeforeSnapshotIntegrationTests.Acknowledged_write_survives_when_the_leaf_reported_empty_during_its_append`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `AcknowledgedIsKept` | An acknowledged write is in the log or in a stored snapshot. | Yes: `TrimBeforeSnapshotIntegrationTests.Acknowledged_write_survives_when_the_leaf_reported_empty_during_its_append`. |
| `OpenLeafShowsIt` | An open leaf shows every acknowledged write, also after a hard stop. | Yes: `TrimBeforeSnapshotIntegrationTests.Acknowledged_write_survives_when_the_leaf_reported_empty_during_its_append`. |

## Excluded properties

| Spec property | Reason |
|---------------|--------|
| `TypeOK` | Constrains the model's variables to their declared domains; there is no production counterpart or behavioural detector to map. |

## Deliberate abstraction gaps

- **One leaf.** Other leaves can only hold the log back, so the model has none.
  No production symbol: the gap bounds the checked instance.
- **Open batches.** A prepare is in no row until its batch is decided, so the partition looks
  empty. The hold covers it, because a prepare carries its original stamp. A prepare that an
  older silo's router sends without one is not covered (`WalRecord.PrepareStampOriginal`,
  #7051), which is possible only while silos are being updated.
  Production symbols: `WalRecord.PrepareStampOriginal`.
- **The wait inside a report.** The leaf looks at its rows and takes the clock in one turn, and
  may wait after that to ask whether the log is empty
  (`BPlusLeafGrain.ComputeEmptyWalPartitionsAsync`). The model's report is one step.
  Production symbols: `BPlusLeafGrain.ComputeEmptyWalPartitionsAsync`.
- **The clock over a stop.** The model's leaf keeps its clock when it stops and opens, so its next
  stamp lies above the clock in its stored pin. In production it can lie at or below it. The
  stored row alone carries the leaf's clock (`LeafNodeState.Clock`), and the pin can be ahead of
  that row: a write took a stamp and its append failed, or the snapshot is newer than the row.
  If the leaf then opens on a silo whose clock is behind by about the length of the outage, a new
  write can be stamped at or below the pin and be trimmed before a snapshot has it. Found by
  reading, rare, and the same in v10.6.0.
  Production symbols: `LeafNodeState.Clock`.
- **Mixed versions.** Both rules are needed on every silo: the first on the one that trims, the
  second on the one that hosts the leaf.
  No production symbol: the gap bounds the checked instance.
