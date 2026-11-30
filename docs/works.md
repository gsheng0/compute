# Fleet works: idle compute is used without anyone coordinating

George, 2026-11-28: "the idea is that idle compute should be used up with this layer of abstraction, regardless of which machine it's on. right now,
it would require a lot of coordination."

With jobs and states alone, something still had to submit every chunk, at the right moment, for the right machine size, and every new machine had to
be configured by hand. This layer removes that. Status: built and tested on Linux (`tests/test_e2e.py` `WorksEndToEnd`, `tests/test_model.py`).

## 1. A standing work

A **work** is a job template the fleet keeps turning into jobs, one after the other, for as long as it is active:

```
fleet work add orderfog --follow autoresearch/orderfog-20261101 --needs has:codex,sh --cpu 6-12 --ram 8 \
    --state loop/orderfog:autoresearch/orderfog/state --state loop/orderfog-last:autoresearch/orderfog/last_run \
    -- '<one round of the loop: think, edit, bench, keep or discard, commit, push>'
```

- Whoever looks at the queue (every worker, every 30 seconds, and the client) makes sure each active work has its next job queued (`model.feed`). There
  is no scheduler process to keep alive and no session that has to remember to submit.
- The job is an ordinary job: any machine with the capacity and labels takes it, fetches its states, runs, saves them. The next one is queued the
  moment the last one is reported, usually in the same queue transaction, and may run somewhere else.
- So **a machine that becomes free picks up whatever work is waiting**, and a machine that is added starts taking chunks of the existing works at
  once. Nobody decides which machine runs which work.

What a work can say:

| Option | Meaning |
|---|---|
| any job option | resources, `--needs`, states, `--check`, `--timeout`, priority |
| `--follow BRANCH` | each job runs at the branch's head at the moment it starts: work that commits and pushes as it goes (a loop's keeps) continues from its own last commit, on any machine. The job records the commit it ran at. |
| `{seq}` in the command, name or env | the chunk's number |
| `--until CMD` | run after every job that succeeded, in the job's directory with its states in place; exit 0 = the work is finished (a run reached its last iteration) |
| `--max-jobs N` | finished after N jobs |
| `--parallel N` | N of its jobs at once, for work without a writable state (screens, panels over a list); work on a state is one job at a time by its writer lock |
| `--max-failures N` | default 2 |
| `--gap S` | at least S seconds between the starts of its jobs (default 60): the brake for a work whose jobs end at once |
| `--retry-after S` | how long the work waits after a job that exits 75 (default 1800). Exit 75 means "nothing can be done now" (a usage limit of the thinking worker, an outage): it is not a failure and does not pause the work |
| `--priority P` | lower for fillers: they take what is left and are overtaken whenever something more important is queued |

**A work stops itself rather than burn a night.** After `max-failures` failed jobs in a row it is paused with the reason (`fleet status` shows
`PAUSED: 2 job(s) in a row failed (last: <job>: exit 3)`), and it is paused when someone cancels its job. `fleet work resume NAME` starts it again.
A job that is merely lost with its machine is re-queued as any job is (a work's job is always movable), and is not a failure. A job that workers
keep handing back unstarted (the store or the remote away) fails after 20 hand-backs, with the reason, so the work pauses instead of circling.

**A work cannot flood or stall the fleet.** Its jobs start at most once per `--gap` (a job that ends in a second would otherwise make thousands
of records and commits a night); the records of its old successful jobs are dropped as it goes (the last 50 stay); and a work record this code
cannot handle (written by a newer version, or damaged) is paused with the error instead of failing every worker's look at the queue.

## 2. Jobs take the CPUs that are free

`--cpu 6-12`: the job runs with at least 6 and at most 12 CPUs, as many as the machine that takes it has free; the number is in `$FLEET_CPU` and
`{cpu}`. One description of a bench therefore fits the 8-core PC, the 12-core laptop and the 14-core Mac, and uses each fully. (The bench's games do
not depend on the thread count.) Do not use a range for work whose result depends on the count: a training run resumes bit-for-bit only with the same
workers.

## 3. A machine joins with one command

```
git clone https://github.com/gsheng0/compute.git ~/compute && cd ~/compute
./fleet selftest && ./fleet worker run
```

No `worker.json` is needed, and no queue setting: the queue is the `fleet-queue` branch of the repository the tool was cloned from. The worker takes
its name from the host, offers all its CPUs and 80 % of its RAM, clones the repositories its jobs name the first time it meets them (a job at a
commit records which repository the commit is in), counts NVIDIA GPUs through `nvidia-smi`, and publishes what it has as labels (`os:`, `arch:`, `has:java`,
`has:codex`, `has:rclone`, `sh`, ...). The blob store comes from the queue's own settings (`fleet config store rclone:r2:stickfront-fleet`, or
`fleet init --store ...`), so it is named once for all machines; a machine that reaches it differently says so in its own config. A config file is
only for what cannot be detected: an AMD or Apple GPU, a venv (`labels`, `env`), a smaller share of the machine.

## 4. Seeing what is idle

`fleet status` lists the works with their state, and ends with the machines that have free CPUs and no queued job they could take:

```
WORKS (kept running by the fleet)
  orderfog               active    job 41, 40 done  2026...-orderfog (running on laptop-wsl)
  n9c                    PAUSED    job 3, 2 done    PAUSED: 2 job(s) in a row failed (last: 2026...-n9c: check failed (exit 1))
IDLE: mac has 14 CPU free and no queued job it can take  (a standing work would use it: fleet work add ...)
```

That line is the whole coordination that is left: if machines are idle, there is not enough standing work that fits them (add a work, or lower a
work's minimum CPUs or its `--needs`); if a work is paused, someone must look at why. `fleet status --json` has the same as `works` and `idle`.

## 5. How the project's work becomes works

| Work | As a standing work | What is needed first |
|---|---|---|
| Fillers that need only a commit and a game version: extra holdouts, custom-ladder runs, `dev:simulate` sweeps, bot searches | `fleet work add ... --priority -5 --parallel N --use game/vN:...` | nothing |
| A loop's rounds | `--follow <loop branch>`, the loop's `state/`, `last_run/` and the driver's log folder as states, one round per job: `bash tools/wsl/fleet_round.sh LOOP BRANCH` (in the game repository; its `docs/plans/fleet/loop_rounds.md`) | built 2026-11-30: the loop's own driver runs exactly one round in the job's checkout and pushes. Each machine that takes rounds needs the thinking worker (Codex, or `ROUND_WORKER_CMD`) logged in. Not yet run with a real worker. |
| A training run in chunks | `--state run/<name>:...`, `--until '<the run reached its last iteration>'`, `fleet state set run/<name> --needs gpu:cuda` | the trainer's portability items (state.md section 6), unless every GPU machine keeps the same paths; chunks on the one PC work today through `--link` |
| Panels after each chunk of a run | a second work, `--use run/<name>:...#weights/*`, or `--after` from the agent that reads them | - |

## 6. Review (2026-11-28)

An independent review of this layer reproduced eight bugs; all are fixed, each with a test: one unusable work record stopped every worker; a work
whose job ends at once had no brake (32 jobs and commits a minute); `fleet config` stored anything, and a wrong value then broke every worker (the
settings are now a closed, typed list, and a bad value in the queue is ignored and reported); a work without `--ref`, `--follow` or a state was
pinned to its first machine; a `--follow` branch that could not be resolved was handed back for ever (the head is now asked of the remote directly,
a missing branch fails the job, impossible names are refused); `fleet retry` on a work's job gave the work two jobs, and re-ran a branch-following
job at its old commit; `fleet init --store` was not accepted; `work add --after NAME` was not resolved, and `work resume` on a finished work claimed
to resume it. Also: a fault in a machine's own clone hands the job back instead of failing it, a broken `--until` command is a failure rather than
"not finished" for ever, `fleet config store` reaches running workers, and `--parallel` with `--follow` is refused (the pushes would race).

## 7. Limits

- A work is a queue of identical chunks. Deciding *what* to try next (a loop's idea, a run's contract) stays with the thinking inside the chunk or
  with the agents; the fleet only guarantees the chunk runs wherever there is room.
- Priorities are strict, with backfill: a filler can take cores a bigger job is waiting for. Fillers should be short, or low enough in CPUs.
- CPUs are granted at the start of a job and do not grow while it runs.
