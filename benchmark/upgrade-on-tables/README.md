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
exit code 0, or says what is wrong. Further options:

| Option | What it does |
|--------|--------------|
| `--way stop`, `--way kill` | How each silo of v10.6.0 ends (`stop`). |
| `--hot` | Some shards of three trees get so many calls that the silos split them by themselves. Each step heats others, and prints the splits, the folds and how many leaves there are. Without a split in step (b) the run is `VOID`. Use `--soak 180`. |
| `--defaults` | The log is trimmed by the default settings, which is never within a run. Otherwise it is trimmed every 30 s. |
| `--evidence` | The log is not trimmed, and the records of each wrong key are written to `log-<step>.txt`. The tables are deleted afterwards, also if the run failed. |
| `--quiet` | The batches that increase counters are held back while a silo is replaced. |
| `--singles <n>` | How many writers make single increases of each counter that batches increase too (1). |
| `--counter-readers <n>` | With `--hot`: how many readers ask for the counters outside the hot shards all the time (16). They keep every leaf awake; with 0 a leaf is asked now and then only. |
| `--growing <n>` | With `--hot`: how many writers make new counters from step (b) on (0), so that leaves of all shards divide. 12 make each divide about once in a step. |
| `--crowd <n>` | With `--hot`: how many writers of batches increase the same few counters at once (10). They soon fill the list of the batches decided lately, and then the silos refuse most batches. With 0 the other writers' batches go through. |
| `--batch-pause <ms>` | How long a writer of batches of increases waits at least before the next one (200, with `--hot` 2000). |

With the same directory for `--old` and `--new` the run is the control: it shows what v10.6.0 does by itself in the same steps. Judge a run
only beside one. `UPGRADE_PORTS` is added to the silos' ports, so that several runs can go on side by side. Leave enough
processors free: a silo that is declared dead is named in the report, and its run says nothing.

## Afterwards

These commands look into the tables of a run that was kept (`run up...` at the start of its report):

| Command | What it prints |
|---------|----------------|
| `log <run> <file> <tree>/<key> ...` | Writes every record of these keys, and of the batches they are in, to the file. |
| `resets <run>` | The single increases that counted from less than was there. One that was never confirmed may be harmless. |
| `near <run> <tree> <shard> <from> <until>` | What was written to a shard between two times of day; `-1` stands for all shards. |

## Steps

| Step | What happens | Then |
|------|--------------|------|
| (a) | Two silos of v10.6.0. The trees are filled until their leaves have divided, then written to. | Check |
| (b) | One silo is stopped gracefully and replaced. | Check; no packed line may be in the log |
| (c) | The other one too. | Check; The first packed line may not be older than the last word of the last old silo (2 s are allowed between the membership table and that) |
| (d) | All silos are stopped and started, so every leaf opens again. | Check |
| (e) | All silos are killed and started. | Check |

The writers use a tree for single writes, new keys and deletes, one for batches of 50 keys, one for atomic batches of 2
to 20, and one for counters. Two more trees, one that declares its counters and one that does not, get single increases and atomic batches of increases
side by side. Each writer has its own share of a counter, so a lost increase can be told from one that is late. A check holds them, reads every key back and compares it, scans each tree, compares the scan of the two trees of counters with the reads, looks that each
atomic batch without an answer is there as a whole or not at all, and compares the counters. A call that failed or got no answer
counts as neither: the key may hold what was there or what it wrote, also after a later call. The stamp of the value
tells such a late call from a confirmed write that was lost. Each wrong key is told once, with the build that had the
silos when it was confirmed.

With `--hot` there are readers beside the writers. Each asks for a key whose write was confirmed, and a counter has to hold what its
writer had confirmed on it before the read was asked. A read that says otherwise and is right again soon after is printed as `MISSING` with
its times and fails the run from step (b) on. Nobody else would notice it, except an increase that it makes start from nothing.

After each step the report says for each kind of counter how much was added and how much of that is gone:

| Kind | Who increases it |
|------|------------------|
| with one writer | one client, one call after the other, half of them batches |
| with two writers | one client by single calls and one by batches |
| in hot shards with one, two writers | the same in the shards that are split |
| that many batches increase at once | ten clients by batches of 2 to 8 of the same 8 counters |
| made from step (b) on | one client, once (`--growing`) |

v10.6.0 can lose confirmed writes by itself when a commit takes more than 12 s (issue #7016), and it loses increases
where a batch and another call change the same counter. What is wrong after step (a)
is therefore shown and does not fail the run. Such a write can also come to light later, when its leaf opens again: look
at the build that is named beside it, and at its log.
