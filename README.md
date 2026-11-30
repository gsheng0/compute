# Fleet: one job queue for all machines

This repository is the compute layer for George's projects (first of all the Stickfront game, `gsheng0/skinny-kingodm`): the tool (`fleet`,
`fleetlib/`), its design (`docs/`), and, on the branch `fleet-queue`, the queue itself. It was built inside the game repository on 2026-11-28 and moved
here on 2026-11-30; what is specific to the game (the loop round script, the driver's seams, the agent skill) stays there.

Thinking agents (Claude or Codex sessions, George) **submit jobs**; one **worker** per machine **runs** the ones that fit it. Nobody names a machine.
The work's **state** (a run directory, a loop's stored best, a game version) is a named thing in a shared store, not a folder on one machine: a job says
which states it works on, any worker fetches them, runs, and saves them back.
Ongoing work is declared once as a **standing work**; the fleet then keeps it running, chunk after chunk, on whatever machine is idle.
Design and its limits: `docs/design.md` (the queue and the workers), `docs/state.md` (states), `docs/works.md` (standing works, idle compute); what is
and is not verified: `docs/plan.md`.

Python 3.10+, standard library only. `fleet` on Linux, WSL and macOS; `fleet.cmd` on Windows (`FLEET_PYTHON` picks the interpreter).

**Status (2026-11-28): built and tested on Linux only.** Run `fleet selftest` once on each kind of machine (Windows, macOS, WSL) before trusting it there.
The example commands for training and the loops below are starting points that have not been run on George's machines.

## The five things to know

0. **Declare ongoing work once** (`fleet work add NAME ... -- CMD`) and the fleet queues its next chunk whenever the last one ends; idle machines pick
   them up. Single jobs (`fleet submit`) are for one-off things.

1. **A job is a command plus what it needs**: CPUs, RAM, GPU, labels (`--needs`), the code (`--ref`, a fresh checkout of a commit) and the **states** it
   works on (`--state NAME:PATH`, `--use NAME:PATH`). Such a job can run on any machine.
2. **A state is saved when a job ends.** Long work goes in chunks (a run for 30 iterations, a loop for one round): each job starts from the last saved
   version, on whichever machine takes it. A machine that dies costs the chunk it was running.
3. **`--dir NAME` is the old way**: run in a directory that exists on some machine, pinned to it. Use it for work that has not been made a state.
4. **Exit code 0 is not always success** for this project's tools (`run_pilot`, `codex_loop.sh`): give such jobs a `--check`.

## Setup, once

**The queue** is the branch `fleet-queue` of this repository: a machine that has cloned the tool needs no setting. Every worker and every submitter
must be able to **push** to it. (`FLEET_QUEUE=<git url>[#branch]`, or `{"queue": "..."}` in `~/.fleet/config.json`, names another one.)

```
git clone https://github.com/gsheng0/compute.git ~/compute && cd ~/compute
./fleet init                                         # once, on one machine: creates the branch
```

Put `fleet` on the PATH (`ln -s ~/compute/fleet ~/.local/bin/fleet`) so that sessions working in other repositories can call it.

**The blob store** holds the content of states. Every machine must reach it; each says how in its own words (`FLEET_STORE`, or `store` in
`worker.json` and `~/.fleet/config.json`):

```
export FLEET_STORE=rclone:r2:stickfront-fleet        # any rclone remote: S3, R2, B2, SFTP to a machine that is always on (needs rclone, configured)
export FLEET_STORE=rclone:dropbox:stickfront-fleet   # Dropbox, through rclone's own Dropbox remote (`rclone config`, once per machine)
export FLEET_STORE=dir:/Volumes/fleet                # or a folder on a NAS / file server that every machine mounts
                                                     # NOT the Dropbox app's synced folder as dir:...: its files arrive whenever each machine's sync gets to them
fleet store init                         # once: marks the place as a store
```

A machine without a store still takes jobs that have no states.

Name the store once for all machines: `fleet config store rclone:r2:stickfront-fleet` (a machine that reaches it differently overrides it).

**A worker, per machine.** A new machine needs a clone of the repository and one command:

```
fleet selftest                                       # locks, the runner, process-tree stop, memory readings, states on this OS
fleet worker run                                     # in a terminal that stays open, tmux, launchd, a scheduled task: NOT a Claude session's shell
```

Without a config it offers all its CPUs and 80 % of its RAM under its host name, clones the repositories its jobs name as they come, and takes the
store from the queue's settings. Write a config only for what cannot be detected (`fleet worker config > ~/.fleet/worker.json`): an AMD or
Apple GPU, a venv, a smaller share of the machine.

Start it outside any Claude Code session: the background-shell reaper kills what a session starts. Jobs run under detached runner processes, so the
worker itself can be stopped and restarted (an upgrade) without touching them. Under systemd use `KillMode=process`. A WSL distro ends when its last
`wsl.exe` session closes: keep one open (as for `codex_loop.sh`).

`worker.json`:

| Key | Meaning |
|---|---|
| `name` | unique per worker (`pc`, `pc-wsl`, `mac`, `laptop-wsl`): lower case. WSL shares its Windows host's name, so the default there ends in `-wsl`. |
| `queue` | this worker's queue, if not from `FLEET_QUEUE` |
| `cpu`, `ram_gb`, `gpu` | what this worker may hand out (default: all CPUs, 80 % of RAM, the GPUs `nvidia-smi` lists). Two workers on one box (native Windows + WSL) must split the cores between them. |
| `reserve_ram_gb` | measured free RAM that must remain after a job's `--ram` (the "heap + 4 GB" rule: set 4 on the PC) |
| `labels` | extra labels (`venv`, `codex`, ...) |
| `dirs` | `{"main": "C:/Users/George/proj/stick-empires"}`: existing directories that `--dir main` jobs run in |
| `probe_dirs` | `{"run": ".../runs", "game": ".../releases"}`: every subdirectory becomes a label (`run:dmbook2_20261018`, `game:game-v18`) |
| `repos`, `pool` | nothing is needed: a repository a job names is cloned on first use into `~/.fleet/repos` (a job's checkout is a worktree of it, kept warm in `~/.fleet/workers/NAME/pool`). `repos` maps a repository to a clone this machine already has and the remote to use there: `{"github.com/gsheng0/skinny-kingodm": {"path": "~/prj/skinny-kingodm", "remote": "win"}}` (the WSL clone, whose `origin` it cannot reach). `pool`: how many checkouts at once. |
| `lease_cmd` | `["python3", "/home/you/prj/skinny-kingodm/autoresearch/tools/lease.py", "run"]`: lets this worker take `--lease` jobs |
| `store` | the blob store as this machine reaches it (`dir:Z:/fleet`, `rclone:r2:stickfront-fleet`); default `FLEET_STORE` |
| `shell` | argv prefix for one-string commands (default `/bin/sh -c`, on Windows `cmd.exe /d /s /c`); set Git Bash here to give a Windows worker the `sh` label |
| `env`, `poll_s` | extra environment for every job; seconds between queue polls (30) |

Automatic labels: `os:linux|darwin|windows`, `arch:...`, `host:...`, `wsl`, `gpu` (when `gpu` > 0), `sh` (one-string commands run under a POSIX shell),
`has:java`, `has:git`, `has:rclone`, `has:codex`, `has:claude` (the tools found on its PATH).

## Standing works: what keeps idle machines busy

```
fleet work add NAME [any job option] [--follow BRANCH] [--until CMD] [--max-jobs N] [--parallel N] [--max-failures 2] [--gap 60] -- CMD ARGS...
fleet work list        fleet work show NAME        fleet work pause NAME        fleet work resume NAME        fleet work remove NAME
```

The fleet queues the work's next job whenever its last one has ended (every worker checks, every poll: there is nothing to keep alive), and any
machine with room takes it. `{seq}` in the command is the chunk's number. `--follow BRANCH`: each job runs at that branch's head when it starts, so work
that commits and pushes continues from its own last commit (the checkout's remote for the push is in `$FLEET_REMOTE`). `--until CMD` (exit 0 after
a successful job) or `--max-jobs` finish a work. A job that exits 75 says "not now" (a usage limit, an outage): the work waits `--retry-after`
seconds (30 minutes) and tries again, and that is not a failure. A work
**pauses itself** after two failed jobs in a row, or when its job is cancelled, and `fleet status` says why; `fleet work resume` restarts it.
Its jobs start at most once per `--gap` seconds (default 60), so a job that ends at once cannot flood the queue, and the records of its old
successful jobs are dropped as it goes (the last 50 stay).

Give fillers a low `--priority`: they use what is left and yield to anything more important. `fleet status` ends with the machines that have free
CPUs and no job they could take: that line means "add standing work" (or loosen a work's `--needs` or minimum CPUs).

```
fleet work add counter-demo --new-state demo/counter:data --needs sh --cpu 1-8 --until 'test "$(cat data/n)" -ge 6' -- \
    'n=$(cat data/n 2>/dev/null || echo 0); echo $((n+1)) > data/n'
```

## Submitting work (agents)

```
fleet submit [options] -- CMD ARGS...        # the `--` is required; options go before it
                                             # several words: run as is, no shell.  One quoted string: a shell command line (add --needs sh)
fleet wait ID...                             # exit 0 done, 1 failed, 2 canceled, 75 timeout; prints the log tail of what failed (--log: of everything)
                                             # (it waits through a queue outage; 69 = the queue could not be reached at all)
fleet status                                 # workers, running and queued jobs, and why each queued job waits
fleet log ID        fleet show ID        fleet list [--all]        fleet cancel ID...        fleet retry [--unpin] ID
```

An ID may be the full id, a unique prefix, or the job's `--name` (the newest of that name). `submit` prints the id; `--wait` waits right away.

| Option | |
|---|---|
| `--ref REF` | run in a clean checkout of that commit (a branch name is resolved now). It must be pushed. Movable: another machine reruns it if its worker is lost. Run `fleet submit` inside a clone of the repository the commit belongs to (its `origin` is recorded with the job), or pass `--repo URL`. |
| `--state NAME:PATH` | a state the job works on: its latest version is put at PATH (a real directory) before the job and saved as the next version after it. One job at a time per state. |
| `--new-state NAME:PATH` | the same, and the job may start a state that does not exist yet (a mistyped `--state` waits instead of starting from nothing) |
| `--use NAME[@V]:PATH[#PATTERN,...]` | a state the job only reads: the latest version when it is claimed, or version V; with `#PATTERN` only those files. Also in the environment: `FLEET_STATE_<NAME>`. |
| `--dir NAME` | run in the worker's existing directory of that name, as it is. Pinned to the worker that first runs it. |
| `--cwd SUB` | subdirectory of either |
| `--cpu N` or `--cpu N-M`, `--ram GB`, `--gpu N` | reserved on the worker. `N-M`: between N and M CPUs, as many as the machine has free. `{cpu}` in the command or in `--env` values, and `$FLEET_CPU`, carry the number it got. |
| `--follow BRANCH` | like `--ref`, at the branch's head when the job starts (it records the commit it ran at) |
| `--needs a,b` | labels the worker must have |
| `--after ID,...` | start only when those are `done`; if one fails or is canceled this job fails (`dependency ...`) |
| `--priority P` | higher first; default 0 |
| `--check CMD` | must also exit 0 for the job to be `done` |
| `--lease` | run under the autoresearch machine lease (use for heavy jobs on a machine that also runs a loop) |
| `--timeout MIN` | stop it after that long (`failed`, reason `timeout`) |
| `--stop-file F --stop-grace S` | how to stop it cleanly (a cancel, a timeout, `worker stop --now`): create F, wait S seconds, then terminate the process tree |
| `--attempts N` | starts allowed when a worker or machine is lost (default 2). A job that fails is never rerun by itself. |

A job's environment has `FLEET_JOB`, `FLEET_CPU`, `FLEET_RAM_GB`, `FLEET_GPU`, `FLEET_WORKER`, `FLEET_ATTEMPT`. Its output: the last 200 lines travel with
the result (`fleet log`); the whole log stays on the machine (`~/.fleet/workers/NAME/logs/ID.log`, `fleet log --full` there). Print verdict and
summary lines at the end of a job; bulk results stay in the run or output directory on that machine.

### States

```
fleet state list                                   # every state: version, size, who writes it now, which workers have it warm
fleet state show run/n9c                           # its versions and the jobs that wrote them
fleet state put game/v25 releases/game-v25 --frozen                         # import a directory as a state (frozen: no more versions)
fleet state put run/dmbook2 runs/dmbook2_20261018 --link --exclude 'rollouts/*' --needs gpu:cuda
                                                   # an existing run becomes a state; --link: that directory stays this machine's copy, in place
fleet state get run/dmbook2@3 /tmp/look            # look at a version
fleet state set run/dmbook2 --needs gpu:cuda       # work on this state only on machines with that label
fleet state verify run/dmbook2 [--repair]          # check the stored content against its hashes; --repair re-uploads from this machine's copy
fleet state rollback run/dmbook2 3                 # George: the head becomes version 3's content again
fleet state gc                                     # George: delete content no kept version needs (runs alone; --dry-run first)
```

What decides where a job with states runs: capacity and labels as always, the state's own `--needs`, and warmth: a machine that already has the
version takes the job at once, one that would have to download it waits 90 seconds first. So work stays put while its machine is free and moves
when it is not. `fleet status` says which of these a queued job is waiting for.

### Examples

A loop's bench on whichever machine is free, with the loop's stored best travelling (run here on 2026-11-28, see the end of this file):

```
fleet submit --name ef-bench --ref <the loop branch's commit> --needs sh --cpu 4-12 --ram 8 --timeout 120 \
    --state loop/elementalfog:autoresearch/elementalfog/state --state loop/elementalfog-last:autoresearch/elementalfog/last_run \
    --env 'AUTORESEARCH_THREADS={cpu}' -- 'autoresearch/bench --loop elementalfog'
```

A gate at a pushed commit, on whichever machine is free:

```
fleet submit --name gate --ref HEAD --cpu 4 --ram 6 --timeout 60 --wait -- \
    ./gradlew --no-daemon --max-workers=4 core:test dev:test netplay:test train:test replay:test
```

The next training run when the GPU frees, then its confirmation panel (not yet run on the PC; the launch must be a foreground one, YAML
`supervisor.foreground: true`, and the check reads the run's own verdict because `run_pilot` exits 0 after giving up):

```
RUN=runs/n9c_20261201
T=$(fleet submit --name n9c --dir main --needs os:windows --gpu 1 --cpu 12 --ram 22 --attempts 5 \
      --stop-file $RUN/STOP --stop-grace 900 --check "findstr /c:\"stopped cleanly or reached\" $RUN\\SUPERVISOR_EXIT" -- \
      training/.venv/Scripts/python.exe training/launch.py training/launch/runs/n9c.yaml)
fleet submit --name n9c-confp --dir main --after $T --needs game:game-v25 --cpu 12 --ram 28 -- \
      training/.venv/Scripts/python.exe tools/confp/confp.py runs/_confp/n9c $RUN/weights/it_00120 --game v25 --workers 12 --xmx 2g
```

A relaunch of a run resumes it, so `--attempts 5` means "pick it up again after a crash of the machine", at the cost of at most one iteration. A queue of
`--gpu 1` jobs is the "GPU never idle" rule.

A side job beside a live run: say what it takes (`--cpu 2 --ram 6`); the worker starts it only when that much is free by its accounting and physically.

On a machine that also runs an autoresearch loop: add `--lease` to anything heavy, so it and the loop's benches take turns as they do today.

## Operating (George)

```
fleet status                         fleet workers                     # with labels
fleet config [KEY VALUE]             # the settings every machine shares: store, stale_s, cold_wait_s, writer_stale_s, beat_s
fleet drain WORKER                   fleet resume WORKER              # stop / start giving a worker new jobs, from anywhere
fleet worker stop                    # on that machine: finish the jobs, then exit
fleet worker stop --now              #                  stop the jobs, hand them back to the queue (no attempt used), exit
fleet worker stop --leave            #                  exit at once, jobs keep running; the next `worker run` adopts them (Ctrl-C does the same)
fleet retire WORKER                  # the machine leaves for good: its movable jobs are requeued, its pinned ones fail ("worker retired")
fleet retry --unpin ID               # rerun a pinned job on another machine, on your say-so
fleet gc [--days 14] [--squash]      # forget old finished jobs; --squash also collapses the queue's git history
```

**Add a machine:** give it the queue and the store, start a worker on it. It takes any job it has the capacity and labels for, states included.
**Take one away for a while:** `fleet worker stop` (or just switch it off: its jobs move after 15 minutes of silence, a job that writes a state after an
hour, since its machine may only be offline; `--dir` jobs wait for it). **For good:** `fleet retire`.

What happens when things go wrong:

| Event | Result |
|---|---|
| The worker process dies or is restarted | jobs keep running; the next start adopts them and reports the ones that ended meanwhile |
| The machine reboots or loses power | its jobs are lost: requeued while they have attempts left, and a job on a state starts again from the last saved version, on any machine. (`--dir` jobs: for the same machine.) |
| The machine sleeps or is offline for long | its jobs are rerun elsewhere (its own copies are stopped when it wakes, and what they did to a state is kept aside on that machine, never published); `--dir` jobs just continue |
| The blob store cannot be reached | a job with states that should start is handed back; one that has ended keeps trying to save, and holds its state until it has |
| The queue remote is unreachable | running jobs continue; nothing new is claimed until it is back |
| Two workers get the same name | the second is refused at start; if both are already up, the one that notices steps aside (its jobs keep running) and says so in its log |
| A record in the queue is damaged, a push is refused, the worker's local queue clone breaks | the worker logs it and goes on; the clone is made again; `fleet status` lists a damaged record |
| A mapped directory is gone (an unplugged drive), or the fetch remote is down | the job is handed back, not failed; the worker stops offering that until it is back |
| A job hangs | `--timeout`, or `fleet cancel` |

## What it does not do (design sections 9 and 10)

- It moves the bytes of a state; it cannot make a tool portable. The bench is (shown below). **A training run is not yet**: its checkpoint and
  `runtime.json` hold absolute paths, and the macOS launcher ignores a frozen trainer (`docs/state.md` section 6). Until that is fixed in
  the trainer, a run can be a state on the machine it lives on (`--link`: saved, restorable, its weights readable anywhere), not move to another.
- A state is saved when a job ends, not during it: chunk long work.
- The autoresearch loops' drivers still run their rounds as before (`tools/wsl/README.md`); the lease keeps them and fleet jobs apart.
- No reservations: a big job can wait behind a stream of small ones. Give it `--priority`.
- A WSL worker measures the VM's free memory, not the Windows host's.
- **Trust:** a job is a command run with the worker's rights. Whoever can push to the queue can run code on every worker; keep the queue as private as the code.

## Run for real (Linux, 2026-11-28)

`autoresearch/bench --loop elementalfog`, a full baseline, as a fleet job with the loop's `state/` and `last_run/` as states on an rclone store:

```
m1:  before: STALE
     BASELINE gate_score: 64.5  (old_score 67.2; insane 47.1 | orderbot 60.2 | chaosbot 87.0 | mirror 75.8 | self 50.0 | i10 60.9 | dm 78.1 @c972+h0)  [20m21s S204s A457s B465s]
     after: CURRENT
     state loop/elementalfog saved: 4 file(s), 11.8 MB       state loop/elementalfog-last saved: 24 file(s), 12.0 MB
m2 (never ran a bench), same commit:
     without the state:        STALE      (it would re-baseline for 20 minutes)
     with --use loop/elementalfog:...:    CURRENT     (4 files fetched)
```

The baseline's numbers are those of the loop's own last `results.tsv` row.

**A loop as a standing work (2026-11-30).** The game's `order` loop, `fleet work add order --follow loop ... -- bash tools/wsl/fleet_round.sh order loop`,
two workers, an rclone store; the loop's own driver and bench, with a stub in place of the Codex worker (it makes one edit and runs the bench):

```
round 1  m1   re-baseline (no stored best yet), then the candidate: DISCARD: block B did not confirm      37 min   pushed 1 commit
round 2  m1   queued by the fleet the moment round 1 was reported; started at round 1's commit,
              states warm, no re-baseline: DISCARD                                                         18 min   pushed 1 commit
round 3  m2   a machine that had never seen the loop: cloned the repository itself, fetched the states
              (21.7 MB stored best, 62.4 MB last run), no re-baseline:
              DISCARD gate_score 64.9 (old 81.9) stage 0: S -9.1 < -3.0; changed S 512/944                  4 min   pushed 1 commit
```

Nobody submitted a round or named a machine. Not run for real: a round with a real Codex or Claude worker, a training launch, and anything on
Windows or macOS.

## Tests

`python3 -m unittest discover -s tests -t .` (134 tests, about five minutes; also `pytest tests`). They start real workers against a
temporary queue and cover: races on the queue, capacity, dependencies, cancel, clean stop, timeout, worker restart, a lost machine (movable vs pinned),
retire, labels, `--ref` checkouts, duplicate names, missing push rights; and for states, on a folder store and an rclone remote: work continuing on
another machine and back, one writer at a time, readers at a fixed version, warm-first, a lost machine, the store going away, corrupt and missing
blobs, rollback, freeze, gc.
