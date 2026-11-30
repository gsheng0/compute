"""The worker: one process per machine. It owns the machine's capacity, claims the queued jobs that fit, runs each under a detached runner
(runjob.py) and reports the result (design section 6)."""
from __future__ import annotations

import json
import os
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import time
import traceback
from pathlib import Path

from . import model, states, sysinfo
from .store import Queue, QueueError, QueueUnreachable, _git, git_env, parse_queue, read_json, try_lock, write_json

VERSION = 1
RUNJOB = Path(__file__).resolve().parent / "runjob.py"
FETCH_TIMEOUT, CHECKOUT_TIMEOUT = 200, 120   # a checkout blocks the loop: together well under stale_s, so the worker is not taken for lost meanwhile
REF_PAUSE_S = 300       # no new --ref jobs for this long after the fetch remote did not answer
CLONE_POLL_S = 20       # ... and this long while a repository is being cloned for the first time
STORE_PAUSE_S = 300     # no new jobs with states for this long after the blob store did not answer
FRESH_S = 120           # a job this young has not allocated its memory yet: its ram_gb is taken off the measured free RAM


def fleet_home():
    return Path(os.environ.get("FLEET_HOME") or "~/.fleet").expanduser()


def default_config(name=None):
    total = sysinfo.mem_total_gb()
    return {
        "name": name or sysinfo.default_worker_name(),
        "queue": None,                 # "<git url>#<branch>"; None = FLEET_QUEUE, the client config, or this repo's origin
        "cpu": sysinfo.cpu_count(), "ram_gb": int((total or 8) * 0.8), "gpu": sysinfo.nvidia_gpus(),
        "reserve_ram_gb": 2,           # measured free RAM that must remain after a job's ram_gb
        "labels": [],
        "dirs": {},                    # name -> existing directory, for `--dir NAME` jobs
        "probe_dirs": {},              # label prefix -> directory whose subdirectories become labels (run:..., game:...)
        # Repositories for `--ref` / `--follow` jobs. Nothing is needed here: a repository a job names is cloned on first use into
        # ~/.fleet/repos (a job's checkout is a worktree of that clone, kept warm in the worker's pool). An entry maps a repository to a
        # clone this machine already has, and the remote to fetch from and push to there:
        #   {"github.com/gsheng0/skinny-kingodm": {"path": "~/prj/skinny-kingodm", "remote": "win"}}
        "repos": {},
        "pool": 2,                     # how many ref jobs at once (checkouts)
        "lease_cmd": None,             # e.g. ["python3", "/home/me/prj/skinny-kingodm/autoresearch/tools/lease.py", "run"]; None = no `--lease` jobs
        "store": None,                 # the blob store for states, as this machine reaches it: "dir:/Volumes/fleet", "rclone:r2:bucket/fleet"; None = FLEET_STORE
        "shell": None,                 # argv prefix for string commands; None = ["/bin/sh", "-c"] or ["cmd.exe", "/d", "/s", "/c"]
        "env": {}, "poll_s": 30,
    }


def safe_key(key):
    """A folder name for a repository key: readable, and never the same for two keys (`a/b_c` and `a_b/c` would both read `a_b_c`)."""
    import hashlib
    return "%s-%s" % (re.sub(r"[^A-Za-z0-9._-]+", "_", key)[-60:].strip("_"), hashlib.sha256(key.encode()).hexdigest()[:8])


def load_config(path=None):
    explicit = bool(path)
    path = Path(path) if path else fleet_home() / "worker.json"
    cfg = default_config()
    user = read_json(path)
    if user is None:
        if path.exists() or explicit:
            raise QueueError("cannot read the worker config %s" % path)
        user = {}  # no config: this machine joins with what it has (all CPUs, 80 % of RAM, the clone this code is in, the queue's store)
    unknown = set(user) - set(cfg)
    if unknown:
        raise QueueError("unknown key(s) in %s: %s" % (path, ", ".join(sorted(unknown))))
    cfg.update(user)
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]*", str(cfg["name"])):
        raise QueueError("worker name %r: use lower-case letters, digits, . _ -" % (cfg["name"],))
    cfg["dirs"] = {k: str(Path(v).expanduser()) for k, v in cfg["dirs"].items()}
    repos = {}
    for k, v in (cfg["repos"] or {}).items():
        v = {"path": v} if isinstance(v, str) else dict(v)
        if not v.get("path"):
            raise QueueError("%s: repos[%s] needs a path" % (path, k))
        repos[model.repo_key(k)] = {"path": str(Path(v["path"]).expanduser()), "remote": v.get("remote") or "origin"}
    cfg["repos"] = repos
    return cfg


class Local:
    """One job folder on this machine: jobs/<job id>.<claim>/ (one per start of a job, so a second start never meets the first one's files)."""

    def __init__(self, meta, folder):
        self.id, self.claim = meta["id"], meta["claim"]
        self.res = {k: meta.get(k, 0) for k in ("cpu", "ram_gb", "gpu")}
        self.slot = meta.get("slot")
        self.folder = folder
        self.key = folder.name
        self.status = "running"   # running | ended | lost
        self.exit = None
        self.born = time.monotonic()
        self.stop_asked = (folder / "stop").exists()
        self.ran_ref = meta.get("ran_ref")
        self.state_out = None     # what the runner last reported about the job's states: {"seq": n, "states": {name: {"manifest", ...}}}
        self.published = 0        # the seq of it that is in the queue
        self.discard = False      # the claim is no longer ours: stop it, report nothing
        try:  # stopped by `worker stop --now`, or never started through the worker's fault: back to the queue (the file holds why)
            self.giveback = (folder / "giveback").read_text().strip() or "1"
        except OSError:
            self.giveback = False


class Worker:
    def __init__(self, cfg, queue_spec, out=None):
        self.cfg = cfg
        self.name = cfg["name"]
        self.dir = fleet_home() / "workers" / self.name
        for sub in ("jobs", "logs", "pool"):
            (self.dir / sub).mkdir(parents=True, exist_ok=True)
        url, branch = parse_queue(queue_spec)
        self.q = Queue(url, branch, self.dir / "queue", ident=self.name)
        self.out = out or sys.stdout
        self.local = {}           # folder name -> Local
        self.procs = {}           # folder name -> Popen of the runner (only for runners this process started)
        self.ended = []           # runners that wrote their result and were still exiting when their folder was archived: reaped in scan
        self.instance = secrets.token_hex(4)   # this process; a record with another instance means the name is in use elsewhere
        self.where = "%s/%s%s" % (socket.gethostname(), sys.platform, "/wsl" if sysinfo.is_wsl() else "")
        home_id = self.dir / "home.id"         # this folder: two homes (two machines, WSL and its host, a second FLEET_HOME) never share a name
        if not home_id.exists():
            home_id.write_text(secrets.token_hex(6))
        self.home = home_id.read_text().strip()
        self.heads = {}
        self.cloning = {}         # repository key -> the running `git clone` of its first use
        self.works_until = {}
        self.cold_seen = {}       # job id -> monotonic time this worker first saw the job startable but with a state it would have to download
        self.claims = {}          # job id -> claim token, kept until a sync completes (so a claim whose push landed unseen is recognised)
        self.ref_pause = 0.0      # monotonic time until which no --ref job is claimed
        self.store_pause = 0.0    # ... and no job with states
        self.store_spec = cfg.get("store") or os.environ.get("FLEET_STORE") or (read_json(fleet_home() / "config.json") or {}).get("store")  # else the queue's (startup_check)
        self.store_own = bool(self.store_spec)  # this machine says where the store is; otherwise the queue's setting is followed
        self.warm_seen = (0.0, {})
        self.errors = 0
        self.beat = 0
        self.last_beat = None     # monotonic
        self.last_sync = None
        self.watch = {}           # other worker -> (beat seen, monotonic time it last changed)
        self.mode = "run"         # run | drain | now | retired
        self.leave = False        # exit now, jobs keep running (a signal, `worker stop --leave`, or the name taken over)
        self.wake = True          # sync at once
        self.unreachable = 0
        self.tried = 0.0
        self._lock = None

    def mine(self, job_id, claim=None):
        """My live (not discarded) folder of a job, for a given claim or any."""
        for loc in self.local.values():
            if loc.id == job_id and not loc.discard and (claim is None or loc.claim == claim):
                return loc
        return None

    # ---------------------------------------------------------------------------------------------- log

    def log(self, msg):
        line = "%s %s: %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), self.name, msg)
        try:
            print(line, file=self.out, flush=True)
        except (OSError, ValueError):
            pass
        try:
            with open(self.dir / "worker.log", "a", encoding="utf-8") as f:
                f.write(line + "\n")
        except OSError:
            pass

    # ---------------------------------------------------------------------------------------------- the local job folders

    def scan(self):
        """Reads the job folders: which jobs ended, which runners are gone. Adopts folders left by an earlier worker process."""
        self.ended = [p for p in self.ended if p.poll() is None]
        for d in sorted((self.dir / "jobs").iterdir()):
            if not d.is_dir():
                continue
            loc = self.local.get(d.name)
            if loc is None and (d / "KEEP").exists():  # an ended job's folder that still holds a state: try again to move it home, then delete
                if not states.bring_home_under(d, log=None):
                    shutil.rmtree(d, ignore_errors=True)
                continue
            if loc is None:
                meta = read_json(d / "meta.json")
                if not (isinstance(meta, dict) and isinstance(meta.get("id"), str) and isinstance(meta.get("claim"), str)):
                    if not states.bring_home_under(d, log=self.log):
                        shutil.rmtree(d, ignore_errors=True)
                    continue
                loc = self.local[d.name] = Local(meta, d)
                self.log("adopted job folder %s" % d.name)
            if loc.status != "running":
                continue
            out = read_json(d / "state_out.json")
            if isinstance(out, dict) and isinstance(out.get("states"), dict) and out.get("seq", 0) != (loc.state_out or {}).get("seq"):
                loc.state_out = out
                self.wake = True
            ex = read_json(d / "exit.json")
            if ex is None and not self.runner_alive(loc):
                ex = read_json(d / "exit.json")  # written just before the runner exited?
                if ex is None:
                    loc.status = "lost"
            if ex is not None:
                loc.status, loc.exit = "ended", ex
                out = read_json(d / "state_out.json")  # the final save is written before exit.json
                if isinstance(out, dict) and isinstance(out.get("states"), dict):
                    loc.state_out = out
            if loc.status != "running":
                self.wake = True

    def runner_alive(self, loc):
        """The runner holds an OS lock on runner.lock for its whole life: alive = the lock cannot be taken. No clock and no pid is involved, so a
        machine that slept, a reused pid or a zombie cannot fool it."""
        proc = self.procs.get(loc.key)
        if proc is not None:
            return proc.poll() is None
        if not (loc.folder / "runner.lock").exists():
            return False  # an adopted folder whose runner never started
        f = try_lock(loc.folder / "runner.lock")
        if f is None:
            return True
        f.close()
        return False

    def ask_stop(self, loc):
        if not loc.stop_asked and loc.status == "running":
            loc.stop_asked = True
            try:
                (loc.folder / "stop").write_text("stop")
            except OSError:
                pass

    def archive(self, loc):
        try:
            if (loc.folder / "log.txt").exists():
                shutil.move(str(loc.folder / "log.txt"), str(self.dir / "logs" / (loc.id + ".log")))
        except OSError:
            pass
        # A state the job was working on inside its folder is never deleted with it: it goes back to its cache first, and when that fails (a file
        # held open) the folder is kept and marked, and tried again later.
        if states.bring_home_under(loc.folder, log=self.log):
            try:
                (loc.folder / "KEEP").write_text("holds a state that could not be moved back yet\n")
            except OSError:
                pass
        else:
            shutil.rmtree(loc.folder, ignore_errors=True)
        self.local.pop(loc.key, None)
        proc = self.procs.pop(loc.key, None)
        if proc is not None and proc.poll() is None:
            self.ended.append(proc)  # exit.json is written just before the runner exits: do not drop the handle of a live process
        logs = sorted((self.dir / "logs").glob("*.log"), key=lambda p: p.stat().st_mtime)
        for p in logs[:-300]:
            p.unlink(missing_ok=True)

    def log_tail(self, loc):
        try:
            with open(loc.folder / "log.txt", "rb") as f:
                f.seek(0, os.SEEK_END)
                f.seek(max(0, f.tell() - model.LOG_BYTES))
                return model.tail(f.read().decode("utf-8", "replace").replace("\r\n", "\n"))
        except OSError:
            return ""

    # ---------------------------------------------------------------------------------------------- capacity

    def capacity(self):
        return {"cpu": int(self.cfg["cpu"]), "ram_gb": self.cfg["ram_gb"], "gpu": int(self.cfg["gpu"])}

    def free(self):
        free = self.capacity()
        for loc in self.local.values():
            for k in free:
                free[k] -= loc.res[k]
        return free

    def can_ref(self):
        return int(self.cfg["pool"]) > 0 and shutil.which("git") is not None

    def free_slots(self):
        if not self.can_ref() or time.monotonic() < self.ref_pause:
            return 0
        return int(self.cfg["pool"]) - sum(1 for l in self.local.values() if l.slot is not None)

    def record(self, old, state):
        labels = sorted(set(sysinfo.auto_labels(self.cfg["gpu"]) + list(self.cfg["labels"]) + sysinfo.probe_labels(self.cfg["probe_dirs"])
                            + (["sh"] if self.cfg["shell"] else [])))
        dirs = sorted(k for k, v in self.cfg["dirs"].items() if os.path.isdir(v))  # only what is there now (an unmounted drive is not offered)
        return {"name": self.name, "host": socket.gethostname(), "where": self.where, "home": self.home, "instance": self.instance, "labels": labels,
                "dirs": dirs, "refs": self.can_ref(), "store": bool(self.store_spec), "warm": self.warm_states(),
                "lease": bool(self.cfg["lease_cmd"]), "capacity": self.capacity(), "free": self.free(),
                "running": sorted(l.id for l in self.local.values() if not l.discard), "state": state,
                "desired": (old or {}).get("desired", "run"), "version": VERSION,
                "beat": (old or {}).get("beat", 0), "seen": (old or {}).get("seen", 0)}

    def warm_states(self):
        """{state name: the manifest this machine's cache holds}, for `fleet state list` (looked up at most once a minute)."""
        if time.monotonic() - self.warm_seen[0] < 60 and self.warm_seen[0]:
            return self.warm_seen[1]
        out = {}
        for d in sorted((fleet_home() / "states").glob("*")):
            m = (read_json(d / "rw.index.json") or {}).get("manifest")
            if m:
                out[d.name.replace("__", "/")] = m[:12]
        self.warm_seen = (time.monotonic(), out)
        return out

    def publish_states(self, st, j, loc, now):
        """Makes the manifests the job's runner reported the next versions of its writable states. Called only for a job whose claim is this worker's:
        that is the fence that keeps a copy that lost its claim from moving a head."""
        out = loc.state_out
        if not out or out.get("seq", 0) <= loc.published:
            return False
        rw = {s["name"] for s in j["states"] if s["mode"] == "rw"}
        changed = False
        for name, info in sorted(out["states"].items()):
            if name in rw and isinstance(info, dict) and isinstance(info.get("manifest"), str):
                before = (st.states.get(name) or {}).get("manifest")
                model.publish(st, j, name, info["manifest"], info, now)
                changed = changed or before != info["manifest"]
        return changed

    # ---------------------------------------------------------------------------------------------- the transaction

    def lost_workers(self, stale_s):
        now = time.monotonic()
        return {w for w, (_, t) in self.watch.items() if now - t > stale_s}

    def sync(self, final_state=None):
        """One transaction with the queue; then acts on what it decided. Returns False when the queue could not be reached."""
        mono = time.monotonic()
        poll = float(self.cfg["poll_s"])
        if self.last_sync is not None and mono - self.last_sync > max(3 * poll, 60):
            self.watch = {}  # we were not watching (asleep, offline): nobody is lost on our word until we have watched for stale_s again
        plan = {}
        claims = self.claims
        fresh_ram = sum(l.res["ram_gb"] for l in self.local.values() if mono - l.born < FRESH_S)
        measured = sysinfo.mem_free_gb()
        mem_free = None if measured is None else measured - fresh_ram

        def fn(root):
            st = model.State(root)
            now = time.time()
            plan.clear()
            plan.update({"start": [], "stop": [], "drop": [], "reported": [], "beats": {}, "retired": False, "usurped": None, "notes": [], "seqs": {}})
            old = st.workers.get(self.name)
            if old and old.get("state") == "retired":
                plan["retired"] = True
                plan["drop"] = [l.key for l in self.local.values()]
                return
            if old and old.get("instance") not in (None, self.instance) and self.last_sync is not None and old.get("state") in ("live", "draining"):
                plan["usurped"] = old.get("where") or "another process"  # someone else started under my name after me: do not fight over the record
                return
            dirty = False
            # 1. my jobs: report the ended ones, notice cancels and claims that are no longer mine
            for loc in list(self.local.values()):
                if loc.discard:
                    continue
                j = st.jobs.get(loc.id)
                if not (j and j["state"] == "running" and j["worker"] == self.name and j["claim"] == loc.claim):
                    plan["drop"].append(loc.key)
                    continue
                if self.publish_states(st, j, loc, now):
                    dirty = True
                plan["seqs"][loc.key] = (loc.state_out or {}).get("seq", 0)
                if loc.ran_ref and not j["ref"]:
                    j["ref"] = loc.ran_ref  # the commit a branch-following job actually ran at
                    dirty = True
                if loc.status == "ended":
                    why = str(loc.exit.get("reason") or "")
                    if why.startswith(("state unavailable", "state busy")) and not j["cancel"]:  # the store did not answer, or the state's copy here is still in use: not the job's fault
                        model.give_back(j, now, why[:200])
                        plan["store_down"] = STORE_PAUSE_S if why.startswith("state unavailable") else 30
                    elif loc.giveback and not j["cancel"] and loc.exit.get("reason") == "stopped":
                        why = loc.giveback if isinstance(loc.giveback, str) and loc.giveback != "1" else "worker stopped"
                        model.give_back(j, now, why, count=not why.startswith(("cloning ", "still cloning ")))
                        if j["attempt"] == 0 and not (loc.folder / "run.json").exists():
                            j["pin"] = None  # it never started here: nothing of it is on this machine
                    else:
                        model.finish(j, loc.exit.get("code"), loc.exit.get("reason"), now)
                        j["work_done"] = bool(loc.exit.get("until")) and j["state"] == "done"
                    st.set_log(j["id"], self.log_tail(loc))
                    plan["reported"].append(loc.key)
                    plan["notes"].append("%s %s%s" % (j["id"], j["state"], (" (%s)" % j["reason"]) if j["reason"] else ""))
                    dirty = True
                elif loc.status == "lost":
                    model.release_lost(j, now, "its runner is gone")
                    st.set_log(j["id"], self.log_tail(loc))
                    plan["reported"].append(loc.key)
                    plan["notes"].append("%s lost, now %s" % (j["id"], j["state"]))
                    dirty = True
                elif j["cancel"]:
                    plan["stop"].append(loc.key)
            # 2. the queue says I run a job I have no folder for: a claim of this very sync whose push landed unseen, or a crash between a claim and the start
            for j in st.jobs.values():
                if j["state"] == "running" and j["worker"] == self.name and not self.mine(j["id"], j["claim"]):
                    if claims.get(j["id"]) == j["claim"]:
                        plan["start"].append(json.loads(json.dumps(j)))
                    else:
                        model.release_lost(j, now, "the worker has no trace of it")
                        plan["notes"].append("%s lost (no folder), now %s" % (j["id"], j["state"]))
                        dirty = True
            # 3. housekeeping any worker does
            before = {i: j["state"] for i, j in st.jobs.items()}
            # Lost = silent for stale_s by my own earlier looks AND still showing the same heartbeat in what I have just read: a worker that
            # was idle for long and has this minute claimed a job is not lost.
            same = {n for n, w in st.workers.items() if n in self.watch and w.get("beat") == self.watch[n][0]}
            model.reap(st, self.lost_workers(st.cfg["stale_s"]) & same, now,
                       lost_long=self.lost_workers(max(st.cfg["stale_s"], st.cfg["writer_stale_s"])) & same)
            model.fail_dependents(st, now)
            dirty = dirty or any(before[i] != j["state"] for i, j in st.jobs.items())
            # 3b. the standing works: whoever looks at the queue makes sure each has its next job (this is what keeps idle machines busy)
            fed = model.feed(st, now)
            plan["notes"] += fed
            dirty = dirty or bool(fed)
            # 4. claim
            desired = (old or {}).get("desired", "run")
            reserved = {k: 0 for k in ("cpu", "ram_gb", "gpu")}
            for j in plan["start"]:
                for k in reserved:
                    reserved[k] += j["cpu_granted"] if k == "cpu" else j[k]
            if self.mode == "run" and desired == "run" and final_state is None and not self.leave:
                me = self.record(old, "live")
                if time.monotonic() < self.store_pause:
                    me["store"] = False
                free = {k: v - reserved[k] for k, v in self.free().items()}
                slots = self.free_slots() - sum(1 for j in plan["start"] if j["ref"])
                for key in plan["reported"]:  # what the jobs reported in this very transaction held is free again
                    for k in free:
                        free[k] += self.local[key].res[k]
                    slots += self.local[key].slot is not None and self.can_ref() and time.monotonic() >= self.ref_pause
                busy = model.writers(st)
                startable = {j["id"] for j in st.jobs.values() if j["state"] == "queued" and j["states"] and model.dep_status(j, st.jobs)[0] == "ok"
                             and not any(s["mode"] == "rw" and s["name"] in busy for s in j["states"])}
                for i in startable:
                    self.cold_seen.setdefault(i, mono)
                for i in [i for i in self.cold_seen if i not in startable]:
                    del self.cold_seen[i]
                wait = st.cfg["cold_wait_s"]
                for j in model.claimable(st, me, free, slots, mem_free, self.cfg["reserve_ram_gb"], warm=self.is_warm,
                                         cold_ok=lambda job: mono - self.cold_seen.get(job["id"], mono) >= wait):
                    model.claim(j, self.name, claims.setdefault(j["id"], secrets.token_hex(5)), now, inputs=model.state_inputs(j, st)[0])
                    plan["start"].append(json.loads(json.dumps(j)))
                    plan["notes"].append("claim %s" % j["id"])
                    for k in reserved:
                        reserved[k] += j["cpu_granted"] if k == "cpu" else j[k]
                    dirty = True
            # 5. my record
            state = final_state or ("draining" if (self.mode != "run" or desired == "drain") else "live")
            rec = self.record(old, state)
            gone = set(plan["reported"])
            rec["running"] = sorted({l.id for l in self.local.values() if not l.discard and l.key not in gone} | {j["id"] for j in plan["start"]})
            for key in gone:
                for k in rec["free"]:
                    rec["free"][k] += self.local[key].res[k]
            for k in reserved:
                rec["free"][k] -= reserved[k]
            # an idle worker beats less often, but always well inside stale_s
            due = self.last_beat is None or mono - self.last_beat >= (st.cfg["beat_s"] if rec["running"] else min(5 * st.cfg["beat_s"], st.cfg["stale_s"] / 3.0))
            same = old is not None and all(old.get(k) == v for k, v in rec.items() if k not in ("beat", "seen"))
            if dirty or due or not same:
                rec["beat"] = (old or {}).get("beat", 0) + 1
                rec["seen"] = int(now)
                plan["beat"] = True
            st.workers[self.name] = rec
            # what a runner needs to know about each state of the jobs about to start: its excludes and which manifests were ever published
            plan["until"] = {w["name"]: w["until"] for w in st.works.values() if w.get("until")}
            plan["cfg_store"] = st.cfg.get("store")
            plan["heads"] = {s["name"]: {"exclude": (st.states.get(s["name"]) or {}).get("exclude", []), "version": (st.states.get(s["name"]) or {}).get("version", 0),
                                         "published": [h["manifest"] for h in (st.states.get(s["name"]) or {}).get("history", [])]}
                             for j in plan["start"] for s in j["states"]}
            plan["beats"] = {n: w.get("beat") for n, w in st.workers.items() if n != self.name and w.get("state") in ("live", "draining")}
            st.save()

        try:
            self.q.txn(fn, "sync")
        except QueueUnreachable as e:
            self.unreachable += 1
            if self.unreachable in (1, 10) or self.unreachable % 100 == 0:
                self.log("queue unreachable (%d): %s" % (self.unreachable, e))
            return False
        self.unreachable = 0
        self.last_sync = mono
        self.claims = {}
        if plan.get("beat"):
            self.last_beat = mono
        for n, b in plan["beats"].items():
            if n not in self.watch or self.watch[n][0] != b:
                self.watch[n] = (b, mono)
        for n in [n for n in self.watch if n not in plan["beats"]]:
            del self.watch[n]
        if plan["retired"] and self.mode != "retired":
            self.log("this worker was retired: stopping its jobs and exiting")
            self.mode = "retired"
        if plan["usurped"]:
            self.log("another worker now runs under the name %s (%s): leaving; give each worker its own name" % (self.name, plan["usurped"]))
            self.leave = True
            return True
        for note in plan["notes"]:
            self.log(note)
        for key, seq in plan["seqs"].items():
            if key in self.local:
                self.local[key].published = seq
        if plan.get("store_down"):
            self.store_pause = time.monotonic() + plan["store_down"]
            self.log("a job's state could not be had (the store did not answer, or its copy here is busy): no jobs with states for %d s" % plan["store_down"])
        self.heads = plan.get("heads", {})
        self.works_until = plan.get("until", {})
        if not self.store_own and "cfg_store" in plan:
            self.store_spec = plan["cfg_store"]  # the queue's store, as it is now (`fleet config store ...` reaches running workers)
        for key in plan["drop"]:
            loc = self.local.get(key)
            if loc and not loc.discard:
                loc.discard = True
                self.log("%s is no longer mine: stopping my copy" % loc.id)
                self.ask_stop(loc)
        for key in plan["stop"]:
            loc = self.local.get(key)
            if loc and not loc.stop_asked:
                self.log("cancel %s" % loc.id)
                self.ask_stop(loc)
        for key in plan["reported"]:
            self.archive(self.local[key])
        for job in plan["start"]:
            self.start(job)
        return True

    # ---------------------------------------------------------------------------------------------- starting a job

    def clone_of(self, url):
        """(this machine's clone of the repository, the remote to use there). A repository seen for the first time is cloned in the background
        (a big one takes minutes, and the worker must go on beating): until it is there, its jobs are handed back."""
        key = model.repo_key(url)
        mapped = self.cfg["repos"].get(key)
        if mapped:
            if not Path(mapped["path"], ".git").exists():
                raise NotNow("the clone %s that the config maps %s to is not there" % (mapped["path"], key), "ref")
            return mapped["path"], mapped["remote"]
        path = fleet_home() / "repos" / safe_key(key)
        if (path / ".git").exists():
            return str(path), "origin"
        part = Path("%s.cloning-%d" % (path, os.getpid()))  # this process's own: a restarted worker never deletes a clone another one is making
        proc = self.cloning.get(key)
        if proc is None:
            shutil.rmtree(part, ignore_errors=True)
            path.parent.mkdir(parents=True, exist_ok=True)
            with open(str(path) + ".clone.log", "ab") as out:
                self.cloning[key] = subprocess.Popen(["git", "clone", "-q", "--no-checkout", url, str(part)], stdin=subprocess.DEVNULL, stdout=out,
                                                     stderr=subprocess.STDOUT, env=git_env(), **({} if sysinfo.WINDOWS else {"start_new_session": True}))
            self.log("cloning %s for the first time (into %s)" % (url, path))
            proc = self.cloning[key]
            try:
                proc.wait(timeout=5)  # a small repository is there at once; a big one is waited for in the background
            except subprocess.TimeoutExpired:
                raise NotNow("cloning %s for the first time" % url, "clone")
        rc = proc.poll()
        if rc is None:
            raise NotNow("still cloning %s" % url, "clone")
        del self.cloning[key]
        if rc != 0:
            try:
                why = Path(str(path) + ".clone.log").read_text(errors="replace").strip().splitlines()[-1][:200]
            except (OSError, IndexError):
                why = "git clone exit %s" % rc
            shutil.rmtree(part, ignore_errors=True)
            raise NotNow("cannot clone %s here: %s" % (url, why), "ref")
        if (path / ".git").exists():  # another worker process of this home finished the same clone first
            shutil.rmtree(part, ignore_errors=True)
        else:
            os.replace(part, path)
        self.log("cloned %s" % url)
        return str(path), "origin"

    def branch_head(self, repo, remote, branch):
        """The commit a branch is at now, asked of the remote: where a branch-following job starts."""
        try:  # asked of the remote directly: nothing is kept locally that could conflict or pile up (checkout fetches the commit)
            rc, out, err = _git(["ls-remote", remote, "refs/heads/" + branch], cwd=repo, check=False, timeout=FETCH_TIMEOUT)
        except QueueUnreachable as e:
            raise NotNow("the remote %s of %s does not answer: %s" % (remote, repo, e), "ref")
        if rc != 0:
            raise NotNow("the remote %s of %s does not answer: %s" % (remote, repo, err.strip()[-200:]), "ref")
        heads = [line.split()[0] for line in out.splitlines() if line.split()[1:] == ["refs/heads/" + branch]]
        if not heads:
            raise QueueError("the remote %s has no branch %s" % (remote, branch))  # the job's fault: it fails, and its work pauses
        return heads[0]

    def checkout(self, job, slot, repo, remote):
        sha = job["ref"]
        if _git(["cat-file", "-e", sha + "^{commit}"], cwd=repo, check=False)[0] != 0:
            try:
                if _git(["fetch", "-q", "--no-tags", remote, sha], cwd=repo, check=False, timeout=FETCH_TIMEOUT)[0] != 0:
                    _git(["fetch", "-q", "--no-tags", remote], cwd=repo, check=False, timeout=FETCH_TIMEOUT)
                answers = _git(["ls-remote", "--heads", remote], cwd=repo, check=False, timeout=60)[0] == 0
            except QueueUnreachable:
                answers = False
            if _git(["cat-file", "-e", sha + "^{commit}"], cwd=repo, check=False)[0] != 0:
                if not answers:  # this worker's fault, not the job's
                    raise NotNow("the remote %s of %s does not answer" % (remote, repo), "ref")
                raise QueueError("commit %s is not in remote %s of %s (is it pushed?)" % (sha[:12], remote, repo))
        path = self.dir / "pool" / safe_key(model.repo_key(job["repo"])) / ("pool-%d" % slot)
        # a state that a cut-short job left in this checkout must not be cleaned away with it
        left = states.bring_home_under(path, log=self.log)
        if left:
            raise NotNow("the checkout %s still holds state %s, which cannot be moved back now" % (path, ", ".join(left)), "ref")
        try:
            if not (path / ".git").exists():
                shutil.rmtree(path, ignore_errors=True)
                _git(["worktree", "prune"], cwd=repo, check=False)
                _git(["worktree", "add", "-f", "--detach", str(path), sha], cwd=repo, timeout=CHECKOUT_TIMEOUT * 3)
            else:
                _git(["checkout", "-q", "-f", "--detach", sha], cwd=path, timeout=CHECKOUT_TIMEOUT)
                _git(["reset", "-q", "--hard", sha], cwd=path, timeout=CHECKOUT_TIMEOUT)
                _git(["clean", "-qfd"], cwd=path, timeout=CHECKOUT_TIMEOUT)  # ignored files (build/) stay: warm builds
        except QueueError as e:  # the commit is here, so this is this machine's clone or disk, not the job
            raise NotNow("cannot make the checkout %s: %s" % (path, e), "ref")
        return path

    def start(self, job):
        """Starts a claimed job under a runner. Whatever goes wrong here ends as that job's result (failed, or given back when the fault is this worker's);
        the worker goes on."""
        d = self.dir / "jobs" / ("%s.%s" % (job["id"], job["claim"]))
        loc = None
        try:
            d.mkdir(parents=True, exist_ok=True)
            slot = None
            if job["ref"] or job["ref_branch"]:
                used = {l.slot for l in self.local.values()}
                slot = next(n for n in range(1, len(used) + 2) if n not in used)
            granted = job.get("cpu_granted") or job["cpu"]
            meta = {"id": job["id"], "claim": job["claim"], "cpu": granted, "ram_gb": job["ram_gb"], "gpu": job["gpu"], "slot": slot}
            write_json(d / "meta.json", meta)
            loc = self.local[d.name] = Local(meta, d)
            remote = None
            if job["ref"] or job["ref_branch"]:
                if not job.get("repo"):
                    raise QueueError("the job names no repository for its ref")
                repo, remote = self.clone_of(job["repo"])
                if not job["ref"]:
                    job["ref"] = loc.ran_ref = self.branch_head(repo, remote, job["ref_branch"])
                    write_json(d / "meta.json", dict(meta, ran_ref=loc.ran_ref))
                base = self.checkout(job, slot, repo, remote)
            elif job["dir"]:
                base = Path(self.cfg["dirs"][job["dir"]])
                if not base.is_dir():
                    raise NotNow("the directory %s (%s) is not there" % (job["dir"], base), "dir")
            else:
                base = d / "work"
                base.mkdir(exist_ok=True)
            cwd = base / job["cwd"] if job["cwd"] else base
            if not cwd.is_dir():
                raise QueueError("no directory %s" % cwd)
            cpu = str(granted)
            argv = [a.replace("{cpu}", cpu) for a in job["cmd"]] if isinstance(job["cmd"], list) else self.shell_argv(job["cmd"].replace("{cpu}", cpu))
            if job["lease"]:
                lease = list(self.cfg["lease_cmd"]) + ["--purpose", "fleet " + job["id"], "--"]
                argv = (subprocess.list2cmdline(lease) + " " + argv) if isinstance(argv, str) else lease + argv
            env = {str(k): str(v) for k, v in self.cfg["env"].items()}
            env.update({"FLEET_JOB": job["id"], "FLEET_CPU": cpu, "FLEET_RAM_GB": model._num(job["ram_gb"]), "FLEET_GPU": str(job["gpu"]),
                        "FLEET_WORKER": self.name, "FLEET_ATTEMPT": str(job["attempt"])})
            if remote:
                env["FLEET_REMOTE"] = remote  # the remote of this checkout that is the job's repository (to push to, for work that follows a branch)
            env.update({str(k): str(v).replace("{cpu}", cpu) for k, v in job["env"].items()})
            sts = [{"name": s["name"], "mode": s["mode"], "manifest": job["state_in"].get(s["name"]), "mount": str(base / s["path"]) if s["path"] else None,
                    "only": s.get("only"), "version": self.heads.get(s["name"], {}).get("version"), "exclude": self.heads.get(s["name"], {}).get("exclude", []), "published": self.heads.get(s["name"], {}).get("published", [])}
                   for s in job["states"]]
            write_json(d / "run.json", {"argv": argv, "cwd": str(cwd), "env": env, "check": self.shell_argv(job["check"]) if job["check"] else None,
                                         "timeout_s": job["timeout_min"] * 60 if job["timeout_min"] else None,
                                         "stop_file": str(base / job["stop_file"]) if job["stop_file"] else None, "stop_grace_s": job["stop_grace_s"],
                                         "states": sts, "store": self.store_spec, "state_home": str(fleet_home()),
                                         "until": self.shell_argv(self.works_until.get(job.get("work"))) if self.works_until.get(job.get("work")) else None})
            with open(d / "runner.log", "ab") as rl:
                self.procs[d.name] = sysinfo.popen_detached([sys.executable, str(RUNJOB), str(d)], cwd=str(d), stdin=subprocess.DEVNULL, stdout=rl,
                                                            stderr=subprocess.STDOUT)
            self.log("started %s (cpu %s, ram %s, gpu %s) in %s" % (job["id"], granted, model._num(job["ram_gb"]), job["gpu"], cwd))
        except Exception as e:
            mine = isinstance(e, NotNow)
            self.log("cannot start %s: %s%s" % (job["id"], e, " (handing it back)" if mine else ""))
            if mine and e.kind in ("ref", "clone"):
                self.ref_pause = time.monotonic() + (REF_PAUSE_S if e.kind == "ref" else CLONE_POLL_S)
            if loc is None:
                return  # not even a folder: the next sync finds the claim without a trace and re-queues it
            try:
                with open(d / "log.txt", "a", encoding="utf-8") as f:
                    f.write("fleet: cannot prepare the job: %s\n" % e)
                if mine:
                    (d / "giveback").write_text(str(e)[:200])
                    loc.giveback = str(e)[:200]
                write_json(d / "exit.json", {"code": 1, "reason": "stopped" if mine else "cannot prepare: %s" % str(e)[:300], "ended": int(time.time())})
            except OSError:
                pass  # (a full disk) the folder has no runner: the scan reports the job lost
            self.wake = True

    def is_warm(self, name, manifest):
        try:
            return states.Cache(name).warm(manifest)
        except Exception:
            return False

    def shell_argv(self, line):
        """A one-string command for the runner: argv through the configured shell, or on Windows one command line for cmd.exe. (A list would be quoted the
        MSVC way, with backslash-escaped quotes that cmd.exe does not understand.)"""
        if self.cfg["shell"]:
            return list(self.cfg["shell"]) + [line]
        if sysinfo.WINDOWS:
            return 'cmd.exe /d /s /c "%s"' % line
        return ["/bin/sh", "-c", line]

    # ---------------------------------------------------------------------------------------------- the loop

    def control(self):
        for name, mode in (("LEAVE", "leave"), ("STOPNOW", "now"), ("DRAIN", "drain")):
            if (self.dir / name).exists():
                (self.dir / name).unlink(missing_ok=True)
                return mode
        return None

    def startup_check(self):
        """Refuses to start under a name that a live worker on another machine (or the other side of WSL) is using."""
        def look(root):
            st = model.State(root)
            return st.workers.get(self.name), st.cfg
        old, cfg = self.q.read(look)  # QueueError when the branch is missing
        self.store_spec = self.store_spec or cfg.get("store")  # the store every machine uses unless it says otherwise
        if old and old.get("state") in ("live", "draining") and old.get("home") not in (None, self.home) and time.time() - (old.get("seen") or 0) < cfg["stale_s"]:
            raise QueueError("the name %s is in use by a worker on %s (seen %s ago): give this worker another name in its config (if that worker is gone "
                             "for good, wait %d minutes or `fleet retire %s` and `fleet resume %s`)" % (
                                 self.name, old.get("where"), model.ago(time.time() - old["seen"]), cfg["stale_s"] // 60, self.name, self.name))

    def run(self):
        self._lock = try_lock(self.dir / "worker.lock")
        if self._lock is None:
            raise QueueError("a worker named %s is already running on this machine" % self.name)
        (self.dir / "worker.pid").write_text(str(os.getpid()))
        for name in ("LEAVE", "STOPNOW", "DRAIN"):
            (self.dir / name).unlink(missing_ok=True)

        def on_signal(*_):  # Ctrl-C, TERM, a closed terminal: leave, the jobs keep running. Stopping jobs is always an explicit `fleet worker stop`.
            self.leave = True
        for name in ("SIGTERM", "SIGINT", "SIGHUP", "SIGBREAK"):
            try:
                signal.signal(getattr(signal, name), on_signal)
            except (AttributeError, ValueError, OSError):
                pass
        self.scan()
        self.log("worker starting: capacity %s, queue %s#%s, %d job folder(s) found" % (self.capacity(), self.q.url, self.q.branch, len(self.local)))
        # Start-up problems are fatal and said at once (no queue, no push rights, the name in use); after that the loop survives anything.
        self.startup_check()
        if not self.sync():
            raise QueueUnreachable("cannot reach the queue at start; the worker needs to fetch and push %s" % self.q.url)
        if self.q.pushes == 0 and self.mode != "retired" and not self.leave:
            raise QueueError("the first transaction pushed nothing: cannot prove push access")
        while True:
            try:
                if self.step():
                    return 0
                self.errors = 0
            except Exception as e:  # a bad record, a refused push, a full disk: log it, keep the jobs, try again
                self.errors += 1
                if self.errors in (1, 2, 5) or self.errors % 50 == 0:
                    self.log("error in the worker loop (%d in a row), going on: %s\n%s" % (self.errors, e, traceback.format_exc()))
                time.sleep(min(60.0, 2.0 * self.errors))
                continue
            time.sleep(0.2 if self.wake else min(2.0, float(self.cfg["poll_s"])))

    def step(self):
        """One turn of the loop; True when the worker is done."""
        poll = float(self.cfg["poll_s"])
        order = ["run", "drain", "now"]
        self.scan()
        want = self.control()
        if want == "leave":
            self.leave = True
        if self.leave:
            self.log("leaving: %d job(s) keep running and are adopted by the next start" % len(self.local))
            return True
        if want and self.mode in order and order.index(want) > order.index(self.mode):
            self.mode = want
            self.log({"drain": "draining: no new jobs, exit when the running ones end", "now": "stopping the jobs now"}[want])
            self.wake = True
        if self.mode == "now":
            for loc in self.local.values():
                if not loc.discard and not loc.giveback and loc.status == "running":
                    loc.giveback = "worker stopped"
                    (loc.folder / "giveback").write_text("worker stopped")  # on disk: a restarted worker still hands the job back
                self.ask_stop(loc)
        if self.mode == "retired":
            for loc in self.local.values():
                self.ask_stop(loc)
        for loc in [l for l in self.local.values() if l.discard and l.status != "running"]:
            self.archive(loc)
        if self.mode != "run" and not self.local:
            self.sync(final_state="stopped")  # (a retired record is left as it is)
            self.log("worker stopped")
            return True
        backoff = min(300.0, poll * (1 + self.unreachable))
        if self.wake or time.monotonic() - self.tried >= backoff:
            self.wake = False
            self.tried = time.monotonic()
            self.sync()
        return False


class NotNow(Exception):
    """A job cannot start for a reason that is this worker's, not the job's (its fetch remote is down, a mapped directory is gone): hand the job back."""

    def __init__(self, msg, kind):
        super().__init__(msg)
        self.kind = kind


def request_stop(name, how):
    """`fleet worker stop`: a control file in the worker's folder (works on every OS, no signals)."""
    d = fleet_home() / "workers" / name
    if not d.is_dir():
        raise QueueError("no worker folder %s" % d)
    (d / {"drain": "DRAIN", "now": "STOPNOW", "leave": "LEAVE"}[how]).write_text(how)
