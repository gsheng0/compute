# Fleet states: work state that is not tied to a machine

George, 2026-11-28, after version 1: "I wanted you to build a layer of abstraction between the state of the work and the job, because I'm planning on
introducing more machines."

Version 1 placed jobs where their state already was (pins, `--dir`, probe labels). That is the opposite of what a growing fleet needs: with it, a new
machine only ever got the stateless jobs. This layer removes the tie. Status: built (`fleetlib/states.py`, `blobs.py`), tested on Linux
with a folder store and an rclone remote; one design review (section 9), which changed it a good deal. It extends `design.md`; where the two differ,
this file holds. User guide: `README.md`.

## 1. The idea

A **state** is a named, versioned directory tree: everything a piece of long-lived work has built up and needs to go on. Examples: a training run's
directory (`run/n9c`), a loop's stored best (`loop/orderfog`), a game version (`game/v25`).

A **job** says which states it works on and where it expects to find them:

```
fleet submit --ref <commit> --state run/n9c:runs/n9c_20261201 --use game/v25:releases/game-v25 --gpu 1 -- <the launch command>
```

- `--state NAME:PATH` (read-write): before the job starts, the latest version of `NAME` is put at `PATH` inside the job's directory, as a real
  directory; when the job has ended, what it left is saved as the next version. **One job at a time** writes a state. `--new-state NAME:PATH` is the
  same for a state that does not exist yet (a mistyped `--state` name waits with a clear reason instead of quietly starting from nothing).
- `--use NAME[@VERSION]:PATH[#PATTERN,...]` (read-only): the job gets that version (default: the latest at the moment it is claimed), optionally only
  the files matching the patterns. Any number of readers, also beside a writer.

So a job is the code (a commit), a command, and named states. **Nothing in it refers to a machine or to a directory that has to exist somewhere.** Any
worker with the capacity and labels can take it; the next job on the same state can land on a different machine and continues where the last one
stopped. Adding a machine means starting a worker: from then on it can take *any* job, including the next chunk of a run or a loop's next bench.

**Work advances in jobs.** A state is saved when a job ends, not while it runs. Long work is therefore submitted in chunks (a training run for 30
iterations, a loop for one round), each a job that starts from the last version. A machine that dies costs the chunk it was running, nothing more.

## 2. Where states live

| What | Where | Why |
|---|---|---|
| **Content**: every file, stored once under its SHA-256 (`blobs/ab/abcdef...`), and one manifest per version (paths, sizes, hashes, modification times) | a **blob store** every machine can reach: a folder on a NAS or file server, or any rclone remote (S3, R2, B2, SFTP to a machine that is always on, ...) | content-addressed files are write-once: no races, no partial states, and unchanged files (an old checkpoint, the jar, a pool snapshot) are never sent twice |
| **Heads**: which manifest is the current version of each state, and its history | the **queue** (`states/<name>.json` on the queue branch) | the queue is already the one place with atomic compare-and-swap, so "this job is done" and "its state is version n+1" are one transaction |

The store is configured per machine (`FLEET_STORE`, or `store` in the worker config and `~/.fleet/config.json`), because one store is
reached differently from different machines: `dir:/Volumes/fleet`, `dir:Z:/fleet`, `rclone:r2:stickfront-fleet`. `fleet store init` makes a path a
store (a marker file); a path without the marker is "not reachable now", never "an empty store", so an unmounted share cannot be filled on the local
disk by mistake.

**Dropbox (George's choice, 2026-11-30): through rclone, not through the synced folder.** `rclone:dropbox:stickfront-fleet` talks to Dropbox's API:
an upload has landed when the command returns, so a version is never published before its files are there. The Dropbox app's local folder used as
`dir:~/Dropbox/...` is not a store: each machine sees files when its own sync gets to them, so a machine can be told "version 5" before version 5's
files have arrived, and two machines writing at once get "conflicted copy" files. Not yet run against a real Dropbox account.

## 3. What happens around a job

```
claim (worker, in the queue transaction)
    a job that writes S is claimable only when no running job writes S
    the versions the job starts from are fixed in its record (state_in: {S: manifest})
prepare (the job's runner, before the command)
    writable S: make this machine's copy equal to that manifest (download only the files that differ), move it to PATH
    read-only S: a separate copy at exactly that version, linked at PATH
run
end (any ending: success, failure, timeout, cancel)
    save: hash what changed, upload it, upload the manifest last; move the tree back to this machine's cache
    the worker publishes the manifest as the next version in the same transaction that reports the job
```

- **The local cache** (`~/.fleet/states/<name>/`) makes the next job on the same machine cheap: nothing is downloaded, and an index (size,
  mtime, hash per file) means unchanged files are not hashed again.
- **A writable state is a real directory** at the path the job asked for (the tree is moved there and back: a rename on one volume). Tools that check
  their worktree (`bench.py` refuses untracked files, and a symlink named `state` is one) and tools that resolve real paths see nothing unusual. A
  read-only state is a symlink (Windows: a directory junction); every state's location is also in the job's environment as `FLEET_STATE_<NAME>`.
- **An existing directory can be a state without being moved**: `fleet state put run/dmbook2 /path/to/runs/dmbook2_20261018 --link` uploads it as a
  version and makes that directory this machine's copy. Today's runs on the PC become states that way.
- **Never part of a state**: pid files, lock files, `*.tmp`, `__pycache__` (they belong to one process on one machine), plus what the state itself
  excludes (`fleet state set NAME --exclude 'rollouts/*'`). Excluded files are never uploaded and never deleted on a machine that has them.
- **A state can ask for a kind of machine**: `fleet state set run/n9c --needs gpu:cuda` keeps every job on that state on machines with that label.
  A run resumed on another device is not bit-identical (`trainer.py`), so a run should say which device it lives on.

## 4. Failure rules

| Event | Result |
|---|---|
| The machine running the writer dies | the job is re-queued (`--attempts`) and the next worker starts from the last version. If the dead machine comes back, its half-done copy is recognised: when nothing else has continued the state it is **continued** (the progress is not lost); when another machine has, it is **moved aside** (`orphan-<time>` in the cache), never deleted and never published. |
| The machine is only offline or asleep | a job that writes a state is given `writer_stale_s` (an hour) before anyone reruns it, because its machine is probably still working. **Only the job that holds the claim can move a head**, so a copy that lost its claim publishes nothing. |
| The store is unreachable when a job should start | the job is handed back, not failed (no attempt used); the worker takes no state jobs for five minutes |
| The store is unreachable when a job ends | the runner keeps the job "running" and retries the save; nobody else can start on the state meanwhile, so nobody starts from a stale version. If it is stopped before it succeeds, the job fails with "state not saved" and the work stays in that machine's cache, ahead of the store. |
| Something is still writing when the job has ended (a process it left behind) | the save is refused ("is something still writing there?"): a state is never saved from a moving tree |
| A download does not match its hash | it is fetched again, then refused: a state is never materialised from content that does not verify (`fleet state verify NAME --repair` on a machine that has the version puts the content back) |
| An earlier job's runner on the same machine is still finishing with the state | the new job is handed back and tried again half a minute later: one runner at a time has a state's writable copy |
| A job fails | its state is still saved (it is what the job left); `fleet state rollback NAME VERSION` moves the head back, and the history says which job wrote which version |
| A tree with unsaved work is in the way | it is never overwritten or cleaned: continued if it continues the wanted version, moved aside if not. A directory linked with `--link` is never moved: the job fails and says what to do. |

## 5. Placement with states

Jobs with states are movable by default and are not pinned. Three rules replace the pin:

1. **The writer lock** (section 3).
2. **Warm first**: a worker whose cache already holds the version a job starts from takes it at once; a worker that would have to download first
   waits `cold_wait_s` (90) from the moment it sees the job startable. So work stays on its machine while that machine is free, and moves when it is not.
3. **The state's own needs** (`fleet state set NAME --needs ...`).

`--dir` jobs (run in a machine's own directory, pinned) remain for work that has not been made a state.

## 6. How the project's work maps

| Work | States | What stands in the way today |
|---|---|---|
| **A loop's bench** | `--ref <the loop branch's commit> --state loop/<name>:autoresearch/<name>/state --state loop/<name>-last:autoresearch/<name>/last_run` | **Works** (run here, section 8): the stored best travels and another machine's bench finds it CURRENT instead of re-baselining. The round itself (the edit, `--keep`'s commit, `results.tsv`) is still the driver's, in its own worktree: making one round one job is the loop owner's step. A stored best is valid for one commit and suite; a job at another commit re-baselines, as the bench always does. |
| **Game versions** | `fleet state put game/v25 releases/game-v25 --frozen` once; jobs `--use game/v25:releases/game-v25` | nothing: a version is an immutable jar and data folder |
| **Panels, ladders, drilltransfer on a run's weights** | `--use run/<name>:runs/<dir>#weights/it_00120/*`, `--use game/vN:...` | nothing on the fleet side; `#PATTERN` keeps a reader from fetching the whole run |
| **A training run, in chunks** | `--state run/<name>:runs/<dir>` (exclude `rollouts/*`), `--use game/vN:...`, `fleet state set run/<name> --needs gpu:cuda` | the trainer, not the fleet (below) |
| Scenario banks | `--state bank/<name>:runs/_scenario_banks/<name>` | - |
| Gates, builds | none | - |

Machine-bound things that stay labels, not states: the GPU, the Python venv with torch, an installed JDK. A worker says where its venv is through its
`env` (for example `TRAIN_PY`), and job commands use that.

**What in the training code is not portable yet** (found by the review, checked in the code; none of it is in `this repository`):

1. Pipelined rollouts keep **absolute paths of pool nets** in the checkpoint (`trainer.py` builds `net:<resolved path>` slots and stores the
   pipeline's slots in the checkpoint), and `runtime.json` holds absolute panel paths. A run moved to another directory or machine resumes with paths
   that are not there. They need to be run-relative.
2. `run_pilot.sh` (macOS) ignores a run's frozen trainer copy (`RUN/trainer`), so a run frozen on Windows would continue with different code.
3. A `--ref` checkout has no `training/.venv`: launches need the interpreter from the worker's environment rather than a path inside the checkout.
4. **Fixed here:** the learner lock on macOS and Linux called itself forever (`runlock.py`, since a merge on 2026-11-19), so no learner could start
   off Windows at all.

Until 1-3 are done, a run can be saved, restored and continued on the machine and path it lives on (through `--link`, which changes nothing about how
it runs today), and its weights can be read anywhere; moving the run itself to another machine is not safe yet.

## 7. Commands

```
fleet submit ... --state NAME:PATH | --new-state NAME:PATH | --use NAME[@VERSION][:PATH][#PATTERN,...] ...
fleet store init                         make the configured folder or rclone remote a blob store (once)
fleet state list                         every state: version, size, files, who writes it now, which workers hold it warm
fleet state show NAME                    its history (version, time, size, job)
fleet state put NAME DIR [--link] [--exclude P ...] [--needs L,...] [--frozen]     make DIR a new version of NAME
fleet state get NAME[@VERSION] DIR       materialise it somewhere, to look at it
fleet state set NAME [--exclude P ...] [--needs L,...] [--frozen|--unfrozen]
fleet state rollback NAME VERSION
fleet state verify NAME [--repair]       check every blob of the current version; --repair re-uploads bad ones from this machine's copy
fleet state gc [--keep 3] [--days 2] [--dry-run] [--unlock]
```

`gc` deletes blobs that no kept version refers to. It runs alone: it starts only when no job with states is running, sets a flag in the queue that
keeps such jobs and `state put` from starting, cuts each history to `--keep` versions, tells every machine to forget what it believed to be in the
store, deletes unreferenced blobs older than `--days`, and clears the flag. If any kept manifest cannot be read it stops without deleting anything.

## 8. Verified here (Linux, 2026-11-28)

- Unit and end-to-end tests with real workers on separate homes (`tests/test_states.py`, `tests/test_e2e.py` `StatesEndToEnd`), on a folder store and
  an rclone remote: work continuing on another machine and back, one writer at a time, readers at a fixed version, warm-first and takeover, a lost
  machine, the store going away, corrupt and missing blobs, an unmounted store, linked directories, rollback, freeze, gc.
- **A real bench.** `autoresearch/bench --loop elementalfog` (a full baseline: blocks S, A and B, 20 m 21 s on 4 cores) ran as a fleet job on worker
  m1, in a pool checkout, with the loop's `state/` and `last_run/` as states on an rclone store. It printed
  `BASELINE gate_score: 64.5 (old_score 67.2; insane 47.1 | orderbot 60.2 | chaosbot 87.0 | mirror 75.8 | self 50.0 | i10 60.9 | dm 78.1 @c972+h0)`:
  the same numbers as the loop's own last `results.tsv` row from George's machine (the games are deterministic across machines). Before it,
  `--baseline-needed` said STALE; after it, CURRENT. The states were saved as version 1 (11.8 MB and 12.0 MB). Then m1 was stopped and worker m2,
  which had never run a bench, ran `--baseline-needed` at the same commit: **STALE without the state, CURRENT with `--use loop/elementalfog:...`**
  (4 files fetched). So the next bench of that loop can run on any machine without the 20-minute re-baseline.

Not verified: Windows (directory junctions for read-only states, moving a tree with open handles), macOS, a store over a real network, a training run.

## 9. Review (2026-11-28): what it changed

An independent reviewer read draft 1 against the trainer, the bench and the first code. Adopted:

- **States are saved when a job ends, never while it runs.** Draft 1 took snapshots every ten minutes. On Windows a snapshot reading `latest.pt` could
  make the trainer's own `os.replace` fail, and a snapshot could pair a new `latest.pt.prev` with an older `latest.pt`. Chunked jobs give the same
  protection against a dead machine without either problem, and without a version (and an upload of the checkpoint) every ten minutes.
- **Writable states are real directories**, not symlinks: `bench.py` refuses a symlinked `state`.
- `--new-state`, so a typo cannot start a state (and a run) from nothing; default excludes for pid, lock and temp files; modification times travel
  (`launch.py` and `harvest.py` decide by them); read-only subsets (`#PATTERN`).
- **States carry `needs`**, and a writer on a silent machine gets an hour before it is rerun elsewhere.
- **gc runs alone and refuses to guess**; every machine's memory of "already in the store" ends with each gc.
- A store's mount is checked before every batch, and nothing above `blobs/xx` is ever created.
- The warm-first wait counts from when a worker first sees the job startable (not from submission, and not across two machines' clocks), and a job
  reported in a transaction frees its CPUs and GPU for claims in that same transaction.
- Section 6's honest list of what in the trainer is not portable; the loop row corrected (two states, real directories, what stays with the driver).

Found by the tests while building: an observer judged a worker lost from its previous look at the queue even when the record it had just read showed
a fresh heartbeat, so it could re-queue a job another machine had only just claimed (fixed in the worker, with a test); a job folder that still held a
state was deleted with it (now brought back to the cache first).

**Second review (of the code, 2026-11-28).** The reviewer reproduced four ways state could be lost or a bad version published. All fixed, each
with a test:

- Two runners on one machine using the same state copy (a job whose machine was silent for an hour is re-queued; back online the machine drops the
  old copy and claims the job again while the old runner is still stopping): the new runner pulled the tree away, the old one saved an empty
  directory. Now one runner at a time holds an OS lock on a state's writable copy (a job that finds it held is handed back and tried again), a job
  moves back only the tree it was given, and a missing tree is never saved as "no files".
- A move across volumes that was interrupted half way left a partial tree under the name a job uses, and it was then "continued". Now a copy is
  made under a temporary name and renamed when complete, and only a cross-volume rename falls back to copying at all.
- An error while moving a state out of a job folder or a checkout was swallowed and the directory then deleted. Now the directory is kept
  (`KEEP`) and tried again later; a checkout that still holds a state is not cleaned.
- A head could point at content that is not in the store: a store that was made again kept the old "already there" memory (the epoch is now unique
  per `store init`); `state put` could publish across a concurrent `gc` (it now uploads again when the store's epoch changed, and refuses to
  publish across one); on rclone stores a blob's age said nothing (`--days` now reads the upload time where the store has one, and the gc's
  exclusivity is what protects).
- "Ahead" could continue an abandoned line after a rollback: it now needs the head to be at the same version this machine's copy started from,
  and a saved line that never became a version is moved aside, not overwritten.
- A local problem (a path that changed from file to directory, a full disk) was reported as "store unavailable" and the job handed back forever:
  paths in the way are now removed first, and only the store's side of a copy counts as the store.
- `fleet state verify NAME [--repair]` for a blob damaged in the store (a same-size wrong blob is otherwise never replaced); `__` is not allowed in
  names; the command-line slips (`state show` without a name, `put NAME@7`, `gc --keep 0`).

Not adopted: replacing the store by restic (one more program on every machine, and the content-addressed store is 250 lines); a single backend.

## 10. Costs and limits

- **A chunk is the unit of loss.** A machine that dies loses the job it was running; size the chunks accordingly.
- **The first job on a cold machine** downloads the whole state; a big run directory makes that the cost of moving.
- **Many small files** cost one store object each on the first upload; afterwards only new ones.
- **A state is a directory, not a database**: two writers are excluded, not merged.
- Each version of a run uploads the changed checkpoint again; `gc` drops old versions.
