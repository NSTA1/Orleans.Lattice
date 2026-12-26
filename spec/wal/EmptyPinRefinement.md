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

A third way needs no write under way (#7059): `ReportAheadOfTheRow`. A write takes a stamp and its
append fails. The leaf's clock has moved, and nothing stored says so. If the leaf then reports
without storing its row, the pin names that clock. After a hard stop the leaf opens with the older
clock of its row, and its next write is stamped at or below the pin. The same older clock can make
a new write to an existing key lose against the row it replaces (#7060):
`OpeningForgetsTheSnapshotsClock`. v10.6.0 has both.

The rule for old stamps is older (#4641), and `OldStampWithoutHold` leaves it out: a record that brings
an old stamp along is logged only once the partition is held.

## Variable mapping

| Spec variable | Protocol role | Code counterpart |
|---------------|---------------|------------------|
| `clock` | The leaf's clock | `LeafNodeState.Clock`. |
| `rowClock` | The clock in the row that is stored | `BPlusLeafGrain.PersistAsync`, which notes it once the row is stored. |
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
| `Report(storesRow)` | The leaf reports, mostly after it has stored its row. The clock in an empty pin lies below its writes in flight, and is no higher than the clock in the stored row | `BPlusLeafGrain.ReportCursorIfActiveAsync` with `BPlusLeafGrain.ClockBelowWritesInFlight` and `BPlusLeafGrain.StoredClock`. | Yes: `BPlusLeafGrainTests.An_empty_report_claims_no_clock_that_the_stored_row_does_not_have`. |
| `SaveBegins` | A snapshot of the rows is taken | `BPlusLeafGrain.CaptureSnapshotCoreAsync`. | Yes: `TrimBeforeSnapshotIntegrationTests.Acknowledged_write_survives_when_the_leaf_reported_empty_during_its_append`. |
| `SaveEnds(stored)` | It is stored and the pin follows, or the save fails | The end of the same method. | Yes: `LatticeWalGcBlockPinHoldTests.An_open_leafs_clock_does_not_trim_what_it_wrote_after_its_empty_pin`. |
| `Trim` | The trim takes one record from the front | `LatticeWalGc.ApplyDurableMaterialiserFloorAsync`. For an open leaf with an empty pin its result is capped by `CapAtOpenLeafPins`. | Yes: `LatticeWalGcBlockPinHoldTests.An_open_leafs_clock_does_not_trim_what_it_wrote_after_its_empty_pin`. |
| `Stop` | The process stops hard | Not applicable: a fault, with no production step. | Yes: `TrimBeforeSnapshotIntegrationTests.Acknowledged_write_survives_when_the_leaf_reported_empty_during_its_append`. |
| `Open` | The leaf opens from its snapshot and the log, and takes the clock of both | The activation of `BPlusLeafGrain`, with `BPlusLeafGrain.AdoptClock` for the snapshot. | Yes: `BPlusLeafGrainTests.A_leaf_that_opens_from_a_snapshot_has_a_clock_at_or_above_everything_in_it`. |
| `Stutter` | Terminal self-loop so a finished run is not reported as a deadlock | Not applicable: a modelling device with no production step. | Not applicable |

## Property mapping

| Spec property | Code-level property it abstracts | Detector |
|---------------|----------------------------------|----------|
| `AcknowledgedIsKept` | An acknowledged write is in the log or in a stored snapshot. | Yes: `TrimBeforeSnapshotIntegrationTests.Acknowledged_write_survives_when_the_leaf_reported_empty_during_its_append`. |
| `OpenLeafShowsIt` | An open leaf shows every acknowledged write, also after a hard stop. | Yes: `TrimBeforeSnapshotIntegrationTests.Acknowledged_write_survives_when_the_leaf_reported_empty_during_its_append`. |
| `ClockCoversRows` | The leaf's clock is at or above every row's stamp, so a new write or delete of a key counts. | Yes: `TrimBeforeSnapshotIntegrationTests.Writes_to_existing_keys_count_after_a_crash_behind_a_snapshot_that_is_ahead_of_the_row`. |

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
- **Real time.** The model's clock only counts up by one. That is a leaf whose silo is behind, or that
  has taken over a stamp of a cluster whose clock is ahead. Usually the silo's clock lifts the next
  stamp above everything anyway.
  Production symbols: `HybridLogicalClock.Tick`.
- **What a snapshot names.** In production it names the leaf's clock (`LeafSnapshotBlob.LeafClock`), which
  also covers deletes that left no row. The model takes only the stamps of its rows, which is less.
  A snapshot of v10.6.0 names no clock, and then its rows' stamps are read.
  Production symbols: `LeafSnapshotBlob.LeafClock`, `LeafSnapshotCodec.NewestStamp`.
- **Pins of an older build.** v10.6.0 can have stored a pin above the row's clock. The leaf does not read
  its pins, so such a pin stays as it is.
  No production symbol: the gap bounds the checked instance.
- **Mixed versions.** Both rules are needed on every silo: the first on the one that trims, the
  second on the one that hosts the leaf.
  No production symbol: the gap bounds the checked instance.
