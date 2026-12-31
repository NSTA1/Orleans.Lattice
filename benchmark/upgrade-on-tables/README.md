# A rolling upgrade on real Azure tables

Replaces the two silos of a v10.6.0 cluster by silos of this checkout, one after the other, while writers go on,
and checks that every confirmed write is still there (epic #7131). Everything runs on one machine; the cluster,
its state and its log are in tables of one storage account.

The larger test of a rolling upgrade is in [`../multi-silo-local`](../multi-silo-local/README.md), with containers and
the storage emulator. This one is for what an emulator does not show, and for the packed batches of the log, which
v10.6.0 cannot read.

## Use

```powershell
dotnet publish . -c Release -o out/new
dotnet publish v10.6.0 -c Release -o out/old   # the published package
```

```bash
export UPGRADE_STORAGE=https://<account>.table.core.windows.net   # by managed identity; or a connection string
cd out && dotnet new/upgrade-on-tables.dll --old old --new new
```

`--keys` (24000) sets how much is written first, `--soak` (90) the seconds of writing in each step, `--out` the
directory for the report and the silos' logs, and `--keep` leaves the four tables of the run, as a run that failed does. It ends with `PASSED` and
exit code 0, or says what is wrong.

## Steps

| Step | What happens | Then |
|------|--------------|------|
| (a) | Two silos of v10.6.0. The trees are filled until their leaves have divided, then written to. | Check |
| (b) | One silo is stopped gracefully and replaced. | Check; no packed line may be in the log |
| (c) | The other one too. | Check; the first packed line may not be older than the end of the last old silo (2 s are allowed between its last word in the membership table and the end of its process) |
| (d) | All silos are stopped and started, so every leaf opens again. | Check |
| (e) | All silos are killed and started. | Check |

The writers use a tree for single writes, new keys and deletes, one for batches of 50 keys, one for atomic batches of 2
to 20, and one for counters. A check holds them, reads every key back and compares it, scans each tree, looks that each
atomic batch without an answer is there as a whole or not at all, and compares the counters. A call that failed or got no answer
counts as neither: the key may hold what was there or what it wrote, also after a later call. The stamp of the value
tells such a late call from a confirmed write that was lost. Each wrong key is told once, with the build that had the
silos when it was confirmed.

v10.6.0 can lose confirmed writes by itself when a commit takes more than 12 s (issue #7016). What is wrong after step (a)
is therefore shown and does not fail the run. Such a write can also come to light later, when its leaf opens again: look
at the build that is named beside it.
