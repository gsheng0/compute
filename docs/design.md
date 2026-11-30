# Fleet: one job queue, machine workers, thinking agents (design)

George, 2026-11-28: "a management layer to allocate compute resources for the project. Simple and robust. Dedicated machine workers that run the jobs and
separate thinking agents that put jobs in a pipeline for the workers to run. If I add or remove machines, I do not have to move work around. It auto scales
to use the compute I have available."

Status: version 1 is built (this repository), tested on Linux only; three review rounds (section 12). Build order and what is unverified: `plan.md`.
**`state.md` supersedes what this file says about state staying on its machine** (finding 1, the pins of section 3.3, section 5's `dir` jobs as the way
to do stateful work, sections 9 and 10.2): since 2026-11-28 the work's state is a named, versioned thing in a shared store, and jobs on it run anywhere.
User guide: `README.md`.

## 1. What uses compute today (survey, 2026-11-28)

Machines named in the docs: the Mac (14 cores, MPS), the Windows PC (Ryzen 7800X3D, 8 cores / 16 threads, 32 GB, RX 7900 XTX; native Windows for training,
WSL for the loops), an ARM64 Windows laptop (12 cores, WSL 2). There is no shared filesystem; code moves by git; `runs/`, `releases/` and each loop's
`state/` are machine-local.

| Work | Command | CPU | RAM | GPU | Length | State it needs on the machine |
|---|---|---|---|---|---|---|
| Autoresearch bench (per round) | `autoresearch/bench --loop L` | 12 threads (`AUTORESEARCH_THREADS`), Gradle 4 workers | one JVM `-Xmx6g` | - | 3-35 min (orderfog median 19 min) | the loop's worktree: `state/` (stored best), `build/` |
| Bench holdout / re-baseline | `bench --holdout`, baseline | 12 | 6 GB | - | 27-52 min | same |
| Screens and pre-bench checks | `probe --screen`, `divergence.py`, `scenarios.py dryrun`, `smoke.py` | 2-12 | 6 GB | - | 0.5-5 min | a built `train.jar`; a screen compares a candidate file with HEAD's bot and needs no stored best |
| Round "thinking" | Codex or a Claude subagent | ~0 | - | - | minutes | the worktree (reads, edits the bot file) |
| Training run | `training/launch.py RUN.yaml` (Windows), `run_pilot.sh` (Mac) | 11-14 (rollout workers, then torch threads) | 18-26 GB cap | 1 | ~2.6 h per 120 iterations; resumable per iteration | `runs/NAME` (checkpoint, snapshot jar+data), `releases/game-vN`, the venv |
| Panels, confirmation panels | `stickfront_train.panel run`, `tools/confp/confp.py` | 10-12 workers | workers x `-Xmx` (2-6 g each) | - | 5-30 min | `releases/game-vN`, a weights dir (usually in a run) |
| scnpanel, custom ladder | `scnpanel run`, `tools/custom-ladder` | 3-10 | as panels | - | minutes | same |
| Harvest, drilltransfer, armyshape | `harvest mine`, `drilltransfer run` | 2-4 probe JVMs at 2 CPUs | 2 g each | - | minutes to an hour | the run's replays, the recording jar |
| Botsearch | `botsearch search --minutes 50` | 10 (3 beside a run) | | - | wall-clock bounded | a weights dir |
| Game version cut, Gradle gates | `tools/game-release cut`, `./gradlew ...:test` | 2-4 | 2-4 GB | - | minutes | a checkout |

How the machines are shared today, all by hand or by convention:

- the **machine lease** (`autoresearch/tools/lease.py`): one bench per machine, others wait or run "reduced" at 2 threads;
- the training process rules (`docs/plans/m9/process_2026-10-18.md` section 6): at most 4 build threads beside a run, a side panel only when physical free
  RAM is at least its heap plus 4 GB, keep 6 GB free, "the GPU is never idle more than 15 minutes";
- `botsearch` looks for a training process and drops to 3 workers;
- sequencing by `HOLD` files, chain scripts and `tools/chains/launch_detached.sh` (written because Claude Code's background-shell reaper killed chains);
- which loop or run sits on which machine is decided by whoever starts it, and stays there.

Three findings shape the design:

1. **Most heavy work is tied to state on one machine** (a loop's stored best and worktree, a run's directory, a game version). Nothing moves that state today.
   A queue that pretends every job can run anywhere would fork runs; a queue that knows where state lives can still place work without anyone naming a machine.
2. **The sharing rules above are all admission rules** (how many cores, how much RAM, is the GPU free). One process per machine that owns them replaces the
   conventions.
3. **The work that can spread over machines today is the work that needs only a commit**: Gradle gates, and candidate screens (`probe --screen`), which is
   also where a loop spends compute before its one bench. That is where adding a machine helps on day one.

## 2. The design in one paragraph

A **queue** is a small git branch holding one JSON file per job and one per worker. A **worker** is one long-running Python process per machine (stdlib only;
Linux, WSL, macOS, Windows). It knows its machine's capacity (CPUs, RAM, GPUs) and labels, pulls the queue, claims the jobs that fit, runs each under a small
detached runner process, and writes the result back. **Thinking agents** (any Claude or Codex session, local or cloud, or George) only run
`fleet submit ...` and `fleet wait ...`; they never name a machine. Adding a machine is "start a worker on it"; taking one away is "stop its
worker".

Why git as the queue: a git remote is the one thing every machine already uses, and a push is an atomic compare-and-swap, so claiming a job needs no server
and no lock service. The history of who ran what is a `git log`. A single machine or a LAN can use a bare repository on disk; the code path is the same.

## 3. The queue

```
fleet.json                 {"version": 1, "beat_s": 120, "stale_s": 900}
jobs/<id>.json             spec + state of one job
workers/<name>.json        one worker: capacity, labels, heartbeat, what it runs
results/<id>.log           the last lines of the job's output (200 lines, 32 KB)
```

**Every change is one transaction:** fetch, hard-reset the local clone to the remote head, apply a function to the files, commit, push. A rejected push means
someone else changed the queue: start again from the fetch. All changes are thus serialized by the remote, there are no merges, and a local clone never holds
state of its own. Transactions take about a second; with a handful of workers collisions are rare and cost one retry.

**Where the queue lives.** `FLEET_QUEUE=<git url>[#branch]` (or `~/.fleet/config.json`); the default is this repository's `origin`, branch
`fleet-queue`. **Recommended: a separate small private repository**, so heartbeat commits stay out of the game repository's fetches. Every worker and every
submitting agent needs push access to it. A worker pushes its record when it starts and refuses to run when that fails, so a missing key shows at once (WSL
has its own SSH key, which today is not on GitHub: `tools/wsl/README.md`).

### 3.1 A job

```json
{
  "id": "20261128-031502-7f3a-gate", "name": "gate", "by": "george", "created": 1795835702,
  "cmd": "./gradlew --no-daemon --max-workers=$FLEET_CPU core:test dev:test",
  "ref": "3f2c...40 hex", "dir": null, "cwd": "",
  "cpu": 4, "ram_gb": 4, "gpu": 0,
  "needs": [], "priority": 0, "after": [],
  "env": {}, "check": null, "lease": false,
  "timeout_min": 60, "max_attempts": 2, "stop_file": null, "stop_grace_s": 30, "movable": true,
  "state": "queued", "attempt": 0, "worker": null, "claim": null, "pin": null, "cancel": false,
  "exit": null, "reason": null, "queued": 1795835702, "started": null, "ended": null
}
```

- `cmd`: an argv list (run as it is, no shell; what `fleet submit -- a b c` stores) or one string (a command line for the worker's shell: `/bin/sh -c`,
  on Windows `cmd.exe`; such a job should need the label `sh`). It must stay in the foreground. `{cpu}` in it becomes the job's CPU count.
- `ref` or `dir`: where it runs (section 5). `cwd`: a subdirectory of that.
- `cpu`, `ram_gb`, `gpu`: what the job reserves on the worker. The worker passes them as `FLEET_CPU`, `FLEET_RAM_GB`, `FLEET_GPU` (and `{cpu}` in `env` values).
- `needs`: labels the worker must have (section 4). `priority`: higher first, then oldest first.
- `after`: job ids that must be `done` first; a failed or cancelled dependency fails this job with reason `dependency`. That is the pipeline.
- `check`: an optional second command, run in the same place after `cmd` exits 0; the job is `done` only if it also exits 0. Needed because the main tools
  do not report failure in their exit code (`run_pilot` and `codex_loop.sh` exit 0 after giving up).
- `lease`: run the job under the autoresearch machine lease (section 6).
- `timeout_min` (null = none), `stop_file` (a file to create for a clean stop, e.g. a run's `STOP`), `stop_grace_s` (how long to wait before terminating).
  A cancel, a timeout and `worker stop --now` all end a job this way.
- `max_attempts`: how often the job may be started after a lost worker or machine. A job that exits non-zero is `failed` and is never rerun by itself.
- `movable`: may another machine rerun it when its worker is lost? Default: yes for `ref` jobs (they need only the commit), no for `dir` jobs.

States: `queued -> running -> done | failed | canceled`. `fleet retry` puts a finished job back in the queue under the same id (and with it the jobs that
failed only because it had failed).

### 3.2 A worker record

`name`, `host`, `where` and `instance` (which machine and which process holds the name), `labels`, `dirs` (the directory names it maps), `refs` and `lease`
(does it take such jobs), `capacity {cpu, ram_gb, gpu}`, `free`, `beat` (a counter) and `seen` (wall time, for display only), `state` (`live`,
`draining`, `stopped`, `retired`), `desired` (`run` or `drain`), `running` (job ids).

A name belongs to one worker. A start under a name that a live worker elsewhere holds is refused; if two do end up with one name, the one that sees
the other's `instance` in its record steps aside (it exits and leaves its jobs running) rather than fight over the record.

### 3.3 Lost workers

A worker bumps its beat counter every `beat_s` while it runs jobs (every 5 x `beat_s` when idle). Each worker remembers, on its own clock, when it last saw
every other worker's counter change. **A worker is lost for an observer when its counter has not changed for `stale_s` of the observer's time**; no clocks are
compared across machines (WSL clocks drift after the host sleeps). An observer that was itself away (no successful sync for a few polls: asleep, offline)
forgets what it saw and starts watching afresh, so nobody is declared lost on a stale view.

- A **movable** job of a lost worker is re-queued by whoever notices (`attempt` permitting, else `failed`, reason `lost`). When the lost worker comes back and
  finds the claim is no longer its own, it stops its copy and reports nothing.
- A **non-movable** job is never touched by another worker. From its first start it is **pinned** to the worker that ran it (`pin`), because its state is
  there: a re-queued training run must resume on the same machine, not start again on another. While the machine is away the job stays `running` and
  `fleet status` says "worker X not seen for 3 h". When the worker is back it resolves the job itself: still running, finished meanwhile (result reported), or
  gone (a reboot): re-queued for itself, or `failed` when out of attempts.
- `fleet retire WORKER` is how a machine leaves for good: its record becomes a tombstone (a worker that reads `retired` exits), its movable jobs are re-queued
  and its pinned jobs fail with reason `worker retired`. `fleet retry --unpin ID` re-runs one of those elsewhere, by George's explicit choice.

## 4. Placement: labels, capacity, pins

A worker claims a queued job when all of these hold:

1. every job in `after` is `done`;
2. `needs` is a subset of the worker's labels, and the job's `dir` (if any) is one the worker maps;
3. the job is not pinned to another worker;
4. `cpu`, `ram_gb` and `gpu` fit in what the worker has free by its own accounting;
5. measured free physical RAM is at least `ram_gb` plus the worker's `reserve_ram_gb` (the process rule of 2026-10-20, applied by the machine); the
   `ram_gb` of jobs started in the last two minutes is taken off the measurement, since they have not allocated it yet.

Jobs are tried in order (priority, then age); a job that does not fit is skipped and smaller ones behind it may start. There is no reservation for big jobs
in version 1: raise the priority of a job that must not wait behind small ones.

Labels come from three places: automatic (`os:linux|darwin|windows`, `wsl`, `arch:...`, `host:<hostname>`, `gpu` when it has one), the worker's config, and
**directory probes**: `probe_dirs: {"game": "~/proj/stick/releases", "run": "~/proj/stick/runs"}` publishes one label per subdirectory (`game:game-v18`,
`run:dmbook2_20261018`), refreshed with every beat. So "a panel on v18 with the weights of run X" needs `["game:game-v18", "run:dmbook2_20261018"]` and lands
on the machine that has both, without the agent knowing which that is; `fleet status` says so when no machine has them.

Capacity is per worker, from its config (default: all logical CPUs, 80 % of RAM, no GPU).

## 5. Where a job runs

| Job has | Runs in | For |
|---|---|---|
| `ref` (a commit) | a free checkout from the worker's pool (`pool-1..n`: git worktrees of the worker's clone of the game repository), detached at that commit | work that needs only the code: Gradle gates, candidate screens, anything reproducible from a commit. Any machine, several at once, movable. |
| `dir` (a name) | the existing directory the worker's config maps that name to (`dirs: {"main": "C:/Users/George/proj/stick-empires"}`), as it is: the worker never runs git there | everything that lives in today's clones: training runs, panels on a run's weights, a loop's worktree. Only workers that map the name can take it; pinned after the first start. |
| neither | an empty scratch directory | commands that need no files |

A `ref` must be a full commit id that some branch of the remote contains; `fleet submit` resolves a branch name and refuses a commit that is not pushed. The
worker fetches it (`git fetch <remote> <sha>`) into its clone, then `git checkout --detach`, `git reset --hard`, `git clean -fd` in the pool checkout; ignored
files (`build/`) stay, so builds are warm. The worker's `fetch_remote` is configurable: the WSL clone fetches from the Windows clone (`win`).

Several jobs may share one `dir` at the same time (panels beside a run); the tools' own locks (`.learner.lock`, the bench's run lock) guard what must be
exclusive.

## 6. The worker

```
every 2 s:    look at my jobs' folders: finished? runner still alive?
every 30 s (at once when a job ends):
    one transaction:
        write my record when a beat is due or something changed
        report my finished jobs: state, exit code, log tail
        my running jobs: cancel requested? claim still mine?
        re-queue the movable jobs of lost workers; fail queued jobs whose dependency failed
        claim the jobs that fit (section 4)
    start the claimed jobs
```

**Each job runs under a runner** (`fleetlib/runjob.py`), a small detached process that starts the command in its own process group, writes its output to a
local log, holds an OS lock on `runner.lock` for as long as it lives, enforces the timeout on a monotonic clock, runs the `check`, and finally writes
`exit.json`. The worker only starts runners and reads their folders (`~/.fleet/workers/<worker>/jobs/<id>.<claim>/`, one per start of a job).
"Is the runner alive" is "can its lock be taken": no clock, no pid, so a machine that slept or a reused pid cannot mislead it. So:

- **the worker can be restarted or upgraded without touching the jobs** (`fleet worker stop --leave`): the next start finds the folders, adopts the live
  jobs and reports the ones that ended meanwhile. Nothing is ever killed by a remembered pid;
- a job whose runner is gone without an `exit.json` (a reboot, a kill) is lost: re-queued if it has attempts left;
- a stop is a `stop` file in the job's folder: the runner creates the job's `stop_file` if it has one, waits `stop_grace_s`, then terminates the whole
  process tree (POSIX: TERM to the group, then KILL to the group and to every descendant, since `bench.py` puts its arena JVMs in a session of their own;
  Windows: Ctrl-Break, then `taskkill /T /F`).

Stopping a worker, on its machine: `fleet worker stop` (no new claims, exit when the jobs end), `--now` (stop the jobs, give them back to the queue
without using up an attempt, exit), `--leave` (exit, jobs keep running). Ctrl-C, TERM and a closed terminal mean `--leave`: a signal never stops a job.
From anywhere: `fleet drain WORKER` gives a worker no new jobs (it stays up), `fleet resume WORKER` undoes it.

When the queue remote is unreachable the worker keeps its jobs running and retries; it cannot claim meanwhile.

**The machine lease stays the arbiter on loop machines.** The loops' benches take the lease themselves, as today. A fleet job with `lease: true` is run as
`lease.py run -- CMD`, so it waits for a bench and a bench waits for it. Heavy fleet jobs on a machine that also runs a loop set it; the worker's config says
where `lease.py` is (`lease_cmd`), and a worker without it does not take `lease` jobs.

**Trust.** A job is an arbitrary command run with the worker's rights: whoever can push to the queue can run code on every worker. That is the same trust
as pushing code to a repository whose loops build and run it; keep the queue repository as private as the code.

## 7. The client (for thinking agents and George)

```
fleet submit [--name N] [--ref REF | --dir NAME] [--cwd SUB] [--cpu N] [--ram G] [--gpu N] [--needs L,...] [--priority P] [--after ID,...]
             [--env K=V ...] [--check CMD] [--lease] [--timeout MIN] [--attempts N] [--stop-file F] [--stop-grace S] [--movable|--pinned] [--wait] -- CMD ...
fleet status [--json]     workers (state, capacity, free, running) and the queue, with the reason each queued job waits
fleet list [--state S] [--all]      fleet show ID      fleet log ID      fleet wait ID... [--timeout MIN]
fleet cancel ID...        fleet retry [--unpin] ID
fleet workers             fleet drain WORKER    fleet resume WORKER    fleet retire WORKER
fleet gc [--days 14] [--squash]
fleet init                create the queue branch
fleet worker run [--config FILE]     fleet worker stop [--now|--leave]     fleet worker config   (print a starting config for this machine)
fleet selftest            check the OS-dependent parts on this machine (locks, the runner, process-tree stop, memory readings)
```

`fleet status` explains waiting: "needs cpu 12, pc has 4 free", "no worker has label game:game-v25", "pinned to laptop-wsl, not seen for 3 h",
"after 2026...-train (running)". `fleet wait` exits with the job's result (0 done, 1 failed, 2 cancelled, 75 timeout), so scripts can chain on it. **Idle
capacity is visible** (`fleet status --json`, `idle`), so the agent that owns a list of ideas (the autoresearch coordinator, the training manager) sees spare
machines and posts more work: the fleet scales the running of jobs, the agents scale the supply.

## 8. How today's work maps onto it

| Work | Version 1 | How |
|---|---|---|
| Gradle gates and tests at a commit | **spreads over all machines** | `fleet submit --ref HEAD --cpu 4 --ram 4 -- ./gradlew --no-daemon --max-workers=4 core:test ...` (`--lease` on loop machines) |
| Candidate screens of a loop (`probe --screen`) | **spreads over all machines**, once the screen is run from a commit (plan, step 7): the agent commits each candidate on a scratch branch and submits one `ref` job per candidate | this is the step where a loop can use more machines today: screen many candidates at once, bench the best |
| Training runs | **queued and sequenced on the GPU machine** (`--gpu 1`, `--dir main`, `--stop-file`, `--check`, `--after`); pinned after the first start; a lost worker or a reboot resumes the run | the "GPU never idle" rule becomes a queue of `gpu 1` jobs. The launch must be a foreground one (YAML `supervisor.foreground`) with a `check` that reads the run's own end state. |
| Panels, confirmation panels, ladder, scnpanel, harvest, drilltransfer, botsearch | **queued on the machine that has the inputs** (`--dir main --needs game:game-vN,run:X`), admitted by CPU and measured RAM, chained with `--after` | replaces the "side panel" RAM rule and the chain scripts |
| The loops' rounds and benches | **unchanged**: the drivers keep running as today, with the lease as the arbiter between them and fleet jobs | moving them needs harness and driver changes (section 10) |

The worker is started once per machine by George, outside any Claude session, so the background-shell reaper cannot touch its jobs.

## 9. Does it meet the brief?

- **Workers and thinking agents are separate**: yes. Agents submit and wait; workers run.
- **Add a machine without moving work**: yes for everything that needs only a commit (it starts taking those jobs at once), and for `dir` work whose inputs
  that machine has (labels). No for state that exists on one machine: a run or a loop's worktree does not move to the new machine.
- **Remove a machine without moving work**: stop its worker and its queued, movable work goes elsewhere. Work pinned to it waits (machine off) or fails
  visibly (`retire`); nothing forks or restarts from zero silently.
- **Auto scale**: the queue drains as fast as the live workers allow, and idle capacity is visible to the agents that feed it. Today's two biggest consumers
  (a loop's serial benches, a run on the one GPU) do not get faster from more machines until section 10's steps.

## 10. Next steps, by George's decision (not in version 1)

1. **Loop benches as fleet jobs.** A bench is reproducible from a commit plus the candidate file; only the stored best is a (20-40 min) cache. Options, in
   order of effort: (a) bounded loop jobs (`codex_loop.sh WORKTREE LOOP 5`, resubmitted), which needs the driver to exit non-zero on failure, revert a
   half-edited bot at start, and not depend on `stop_all`'s `wsl --shutdown`; (b) the loop branch pushed after every keep, and a worker without the worktree
   may take the next chunk and pay one lazy re-baseline; (c) benches as `ref` jobs with the stored best fetched from an artifact store, blocks S, A, B on
   different machines. All three touch `bench.py` or the driver, which the loops may not edit: George decides.
2. **State that travels.** A content-addressed store for `releases/game-vN`, weights and `state/best*`; then `needs game:...` becomes "fetch it".
3. **One worker for a Windows box** that starts WSL jobs through `wsl.exe` (as `bench.ps1` does), so one process owns all cores and reads the host's free
   RAM (a WSL worker sees only the VM's memory).
4. Reservations for big jobs, elastic CPU grants (`cpu 6-12`), a per-`dir` lock, a status page, notifications.

## 11. Decisions I made that George may want to change

| Decision | Why | Alternative |
|---|---|---|
| Git branch as the queue | every machine already has git and a remote; atomic; auditable; no server to keep alive | a small HTTP coordinator on one machine (faster, a single point of failure, needs a network between the machines) |
| Default queue: this repo, branch `fleet-queue`; recommended: a separate repo | zero setup vs clean history | - |
| Non-movable jobs are pinned and never rerun elsewhere automatically | forking a training run is worse than waiting | `retry --unpin` by hand |
| A failed job is never rerun automatically; a lost one at most `max_attempts` (2) times | a crash loop must not eat a night | per job |
| The loops stay outside in version 1 | their driver cannot be stopped or restarted safely by a generic runner yet (section 10.1) | - |
| Python stdlib only | runs in WSL, on the Mac and under the Windows venv without installs | - |

## 12. Review round 1 (2026-11-28): what changed

An independent reviewer read draft 2 against the repo. Adopted:

- lost-worker detection no longer compares clocks across machines (section 3.3);
- `check`, because `run_pilot` and `codex_loop.sh` exit 0 after failing;
- pinning of non-movable jobs, so a re-queued run cannot start from zero on another machine; `retire` leaves a tombstone;
- jobs run under a detached runner and are adopted after a worker restart, instead of being killed by a remembered pid;
- stops kill descendants outside the process group (the bench's arena JVMs), and Windows gets Ctrl-Break before the hard kill;
- the lease is the one arbiter on loop machines (`lease: true`), instead of the worker ignoring it;
- a worker proves it can push at start; a `ref` must be pushed (an error, not a warning);
- line endings pinned on the queue branch (`* -text`), `gc --squash` only with `--force-with-lease` on the commit it read;
- section 8 corrected: no "loop as one forever-job" (it would hold 12 cores while thinking, and its driver is not safe to stop), training launches need
  `supervisor.foreground` and a `check`, panels do not serialize per directory.

Cut from version 1 as not simple enough: fleet-created named workspaces, re-claiming a job in place after sleep, the starvation rule, elastic CPU grants,
`exclusive`, a command allowlist, recipes, copying output files into the queue (the log tail carries verdict lines).

Known limits kept: a WSL worker measures the VM's free memory, not the host's; two workers on one box split the cores statically (section 10.3).

## 13. Review rounds 2 and 3 (2026-11-28)

Round 2 (draft 3, the plan and the first `store.py`; the reviewer ran the store against a bare repository) changed the implementation:

- git runs with the caller's `GIT_DIR`/`GIT_WORK_TREE` removed, its identity and settings passed on every call, in its own process group, and its whole tree
  is killed on a timeout; the queue's clone is marked as fleet's and nothing else is ever deleted; a clone git can no longer use is made again;
- local locks are OS locks (released by the kernel when a process dies), not lock files with a staleness rule;
- a refused push (no rights, a hook) is told from a lost race by whether the remote head moved, not by the words of the error;
- runner liveness by an OS lock instead of a file's age; one job folder per claim; a claim whose push landed without the worker seeing it is recognised
  on the retry and started once;
- a signal to the worker means "leave"; a worker name used twice is detected; WSL workers get a `-wsl` default name;
- a timeout takes the clean-stop path too; a job that ended well before a cancel reached it is `done`;
- `fleet selftest`, so the Windows and macOS code paths can be checked with one command on those machines.

Round 3 was a code review of the finished implementation (the reviewer reproduced most findings). Fixed:

- nothing that happens after start-up ends the worker: each turn of its loop is guarded, a record that is not a job (another program's, a damaged file) is
  set aside and listed by `fleet status`, a refused push or a broken local clone is logged and retried; start-up problems (no queue, no push rights, the name
  in use) stay fatal and are said at once;
- a local clone that git cannot use is told from an outage by asking the remote a plain question, and is made again; the "fleet made this clone" marker
  lives beside the clone, not in its git config;
- Windows: one-string commands and checks are given to `cmd.exe` as one command line (a list would be quoted in a way `cmd.exe` does not read), and a stop
  kills the whole tree at once while its root is alive (after a polite signal the root alone could die and hide its children);
- a second worker under one name from another folder (WSL and its host, a second `FLEET_HOME`) is refused at start by a per-folder id, so it cannot fork a
  pinned job;
- a job whose start fails through the worker's own fault (a mapped directory gone, the fetch remote down) is handed back, unpinned if it never ran, and
  the worker stops offering that kind of job meanwhile, instead of failing every such job in the queue;
- a claim whose push timed out is remembered until the next completed sync; `fleet wait` waits through an outage; submission order is kept within one second;
  the runner never exits without stopping its job; `submit` requires `--` before the command.
