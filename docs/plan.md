# Fleet: build plan

Design: `design.md`. Everything is under this repository (Python 3.10+, stdlib only; never packaged, not part of the game or the training code).

## Version 1 (this branch): done 2026-11-28, on Linux

All eight steps are built; step 8 ran here (a `--ref` job built `train.jar` in a pool checkout: 8 s to check out, 30 s to build, check passed).
`fleet selftest` was added so steps 3 and 4 can be verified on Windows and macOS with one command.

| Step | What | Files | Done when |
|---|---|---|---|
| 1 | The queue as a git branch: clone, transaction loop, `init`, `squash` | `fleetlib/store.py` | two writers racing on one bare repo both land; a rejected push retries; line endings pinned |
| 2 | Records and rules, as pure functions of the queue's files: job validation, order, placement (labels, dirs, pins, capacity), dependencies, lost workers, retire, retry, gc, "why does it wait" | `fleetlib/model.py` | unit tests with no git and no processes cover every rule of design sections 3-4 |
| 3 | Machine facts: logical CPUs, total and free physical RAM (Linux, macOS, Windows), automatic labels, directory probes, process-tree stop | `fleetlib/sysinfo.py` | tests on Linux; the macOS and Windows branches are small and marked untested |
| 4 | The runner: one detached process per job (log, liveness lock, timeout, `check`, stop file, tree kill, `exit.json`) | `fleetlib/runjob.py` | tests: exit codes, check, timeout, clean stop via stop file, hard stop kills a grandchild in its own session |
| 5 | The worker loop: beat, report, cancel, adopt after restart, re-queue lost movable jobs, claim, pool checkouts for `ref` jobs, drain / now / leave | `fleetlib/worker.py` | end-to-end tests on a bare repo with two workers: both take work, capacity respected, `after` chains, cancel, worker restart adopts a running job, a killed worker's movable job is rerun by the other, a pinned job is not |
| 6 | The client | `fleetlib/cli.py`, `fleet`, `fleet.cmd` | every command of design section 7, exercised by the end-to-end tests |
| 7 | Guide and pointers | `README.md`, a `fleet` skill for thinking agents, a paragraph in `CLAUDE.md` | a session that reads only the skill can submit, wait and read a result |
| 8 | One real job on this cloud machine | - | a `ref` job builds `train.jar` in a pool checkout through a worker and reports `done` |

Gate for the branch: `python3 -m unittest discover -s tests` (also collected by `pytest tests`). Nothing under `core/`, `data/`,
`train/`, `training/` or `autoresearch/` changes, so no game gate, no rules hash, no baseline.

## States (2026-11-28, after George's correction): done on Linux

George: "I wanted you to build a layer of abstraction between the state of the work and the job, because I'm planning on introducing more machines."
Design: `state.md`.

| Step | What | Files | Done when |
|---|---|---|---|
| S1 | The blob store: a folder, an rclone remote; batches, marker, epoch | `fleetlib/blobs.py` | the same tests pass on both stores |
| S2 | A state on a machine: cache, snapshot, materialise, the rules that keep unsaved work | `fleetlib/states.py` | `tests/test_states.py` |
| S3 | Queue rules: heads in the queue, writer lock, fixed input versions, warm-first, state needs, frozen, gc flag | `fleetlib/model.py` | unit and end-to-end tests |
| S4 | The runner fetches states before the job and saves them after it; the worker publishes versions under the claim | `fleetlib/runjob.py`, `worker.py` | `StatesEndToEnd` |
| S5 | Client: `--state`, `--new-state`, `--use`, `fleet state ...`, `fleet store init`; selftest check | `fleetlib/cli.py`, `selftest.py` | used by the tests |
| S6 | A real bench with its loop state on two workers | - | `state.md` section 8, README |

Gate: `python3 -m unittest discover -s tests -t .` (134 tests, about 5 minutes; the rclone cases skip themselves without rclone).

## Works (2026-11-28, after George's second correction): done on Linux

George: "idle compute should be used up with this layer of abstraction, regardless of which machine it's on. right now, it would require a lot of
coordination." Design: `works.md`.

| Step | What | Files |
|---|---|---|
| W1 | Standing works: a job template the fleet turns into jobs one after the other; fed by every worker in its queue transaction; pause on failures, `until`, `max-jobs`, `parallel` | `fleetlib/model.py` (`new_work`, `feed`), `worker.py`, `runjob.py` (`until`) |
| W2 | Jobs take the CPUs that are free (`--cpu N-M`) | `model.py` (`claimable`), `worker.py` |
| W3 | Jobs that follow a branch (`--follow`) | `worker.py` (`branch_head`) |
| W4 | A machine joins without a config: defaults, the clone it runs from, tool labels, the queue-wide store (`fleet config`) | `worker.py`, `sysinfo.py`, `cli.py` |
| W5 | `fleet work ...`, works and idle machines in `fleet status` | `cli.py`, `model.py` (`idle`) |

Next, by George's decision: the loop driver's "one round, then push" entry point (works.md section 5), which is what turns the loops into standing
works; the trainer's portability items (state.md section 6).

## First use of states on George's machines

1. Choose the store (George): an rclone remote every machine can reach (an R2 or B2 bucket, or SFTP to a machine that is always on) or a NAS folder.
   Put `FLEET_STORE` (or `store` in `worker.json`) on every machine, `fleet store init` once, `fleet selftest` on each kind of machine.
2. Game versions: `fleet state put game/vN releases/game-vN --frozen` on the PC.
3. A loop: one bench as a job with `--new-state loop/<name>:autoresearch/<name>/state` (and `-last` for `last_run`), then the same job on a second
   machine: it must print CURRENT for `--baseline-needed`. Then decide how the driver hands rounds to the fleet (design.md section 10.1).
4. Existing runs: `fleet state put run/<name> runs/<dir> --link --exclude 'rollouts/*' --needs gpu:cuda` on the PC. That saves them and lets panels
   read their weights anywhere (`--use run/<name>:...#weights/it_NNNNN/*`). Do not continue a run on another machine before the trainer's absolute
   paths are fixed (`state.md` section 6).

## What cannot be verified in the cloud session (for George's machines)

1. **Windows**: the runner's detached start, Ctrl-Break and `taskkill`, `msvcrt` locks, free-RAM reading, paths with spaces. Written, not run:
   `fleet.cmd selftest` is the first thing to do there.
2. **macOS**: free-RAM reading through `vm_stat`, the process-tree walk through `ps`: `fleet selftest`.
3. **WSL**: push access to the queue remote from WSL's own key; fetching `ref` commits from the `win` remote.
4. **Real workloads**: a training launch as a foreground job with a `check`, a panel beside it, `--lease` beside a live loop. The README gives the commands
   as starting points; the first run of each on a real machine is the test.
5. **Cloud sessions as submitters**: a cloud session may push only its own branch unless George allows the queue branch (or a queue repository).

## First use on George's machines (in this order)

1. Create the queue (recommended: a new private repository; else `fleet init` makes branch `fleet-queue` here).
2. On the Mac: `fleet selftest`, then `fleet worker config > ~/.fleet/worker.json`, edit (`repo`: a clone), `fleet worker run`.
   Submit a gate job at `main`. Check `fleet status`.
3. On the PC, native Windows: the same, with `gpu: 1`, `dirs: {"main": <the clone>}`, `probe_dirs` for `runs` and `releases`. Submit a panel of an existing
   run (`--dir main --needs run:...,game:...`), then the next queued training run with `--gpu 1`.
4. On WSL (PC and laptop): a worker with `lease_cmd` set and a small `cpu` beside the loops; gate jobs with `--lease`.
5. Only then decide step 10.1 of the design (the loops).

## After version 1 (each needs George's decision; design section 10)

| Step | What | Why it is not in version 1 |
|---|---|---|
| A | Candidate screens as `ref` jobs: the agent commits each candidate on a scratch branch, one job per candidate, results read from the log tail | `probe --screen` keeps a per-block ledger of arms for its selection-bias correction (`probe.py` `dev_block`); spreading arms over machines needs that ledger to travel or the block to be assigned by the submitter. A change to the loops' statistics is the loop owner's call. |
| B | Bounded loop jobs, then loops that can change machine | driver exit codes, revert at start, `stop_all`'s `wsl --shutdown`, hard-coded replay paths in `loop.json` |
| C | ~~Artifact store for game versions, weights and stored bests~~ | done: `state.md` |
| E | The trainer's run directory made portable: run-relative net paths in the checkpoint and `runtime.json`, `run_pilot.sh` honouring `RUN/trainer`, the interpreter taken from the environment | training code, George's and the training owner's call; until then a run does not move between machines |
| F | Live saves of a running job's state (draft 1 of `state.md`) | unsafe with the trainer on Windows; chunked jobs do the same job |
| D | One Windows worker that starts WSL jobs | needs testing on the PC |
