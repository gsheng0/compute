"""The queue's records and rules, as plain functions over the files of the queue branch (design sections 3 and 4). No git and no processes here."""
from __future__ import annotations

import re
import secrets
import time
from pathlib import Path

from .store import DEFAULTS, QueueError, read_json, write_json

TERMINAL = ("done", "failed", "canceled")
TIMING_KEYS = ("beat_s", "stale_s", "cold_wait_s", "writer_stale_s")
LOG_LINES, LOG_BYTES = 200, 32 * 1024

SPEC_DEFAULTS = {
    "name": "job", "by": "", "cmd": None, "ref": None, "dir": None, "cwd": "",
    "repo": None,            # the git repository ref / ref_branch belong to (a URL every worker can fetch from, or a path it maps in its config)
    "ref_branch": None,      # instead of ref: the head of this branch at the moment the job starts (work that commits and pushes as it goes)
    "cpu": 1, "ram_gb": 1, "gpu": 0, "needs": [], "priority": 0, "after": [],
    "cpu_min": None,         # the job takes between cpu_min and cpu CPUs, whatever the machine has free (None: exactly cpu)
    "env": {}, "check": None, "lease": False,
    "timeout_min": None, "max_attempts": 2, "stop_file": None, "stop_grace_s": 30, "movable": None,
    # [{"name": "run/n9c", "path": "runs/n9c_20261201" | None, "mode": "rw" | "ro", "version": N | None (ro), "only": [patterns] | None (ro),
    #   "create": bool (rw: the job may start a state that does not exist yet)}]
    "states": [],
}
HISTORY = 30


class BadJob(ValueError):
    pass


def _slug(s):
    return re.sub(r"[^a-z0-9._-]+", "-", str(s).lower()).strip("-")[:40] or "job"


def _rel(path, what):
    p = str(path or "").replace("\\", "/")
    if p.startswith("/") or re.match(r"^[A-Za-z]:", p) or ".." in p.split("/"):
        raise BadJob("%s must be a path inside the job's directory, not %r" % (what, path))
    return p


def new_job(spec, now=None, queued=None):
    """Validates a submitted spec and returns the full job record (state `queued`)."""
    queued = queued if queued is not None else now
    now = int(now or time.time())
    unknown = set(spec) - set(SPEC_DEFAULTS)
    if unknown:
        raise BadJob("unknown job field(s): %s" % ", ".join(sorted(unknown)))
    j = dict(SPEC_DEFAULTS)
    j.update(spec)
    cmd = j["cmd"]
    if isinstance(cmd, list):
        if not cmd or not all(isinstance(a, str) for a in cmd):
            raise BadJob("cmd as a list needs at least one string")
    elif not (isinstance(cmd, str) and cmd.strip()):
        raise BadJob("a job needs a command")
    if j["ref"] is not None and not re.fullmatch(r"[0-9a-f]{40}", str(j["ref"])):
        raise BadJob("ref must be a full 40-hex commit id, not %r" % (j["ref"],))
    b = j["ref_branch"]
    if b is not None and not (isinstance(b, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", b, re.ASCII) and ".." not in b and "//" not in b
                              and not b.endswith(("/", ".", ".lock")) and "/." not in b):
        raise BadJob("ref_branch must be a branch name")
    if j["ref"] and j["ref_branch"]:
        raise BadJob("a job runs at a fixed commit (ref) or at a branch's head when it starts (ref_branch), not both")
    if (j["ref"] or j["ref_branch"]) and j["dir"]:
        raise BadJob("a job runs at a ref (a fresh checkout) or in a dir (an existing directory), not both")
    if (j["ref"] or j["ref_branch"]) and not (isinstance(j["repo"], str) and j["repo"].strip()):
        raise BadJob("a job at a ref needs its repository (repo: the git URL the workers fetch it from)")
    if j["repo"] is not None and not (j["ref"] or j["ref_branch"]):
        raise BadJob("repo goes with ref or ref_branch")
    j["cwd"] = _rel(j["cwd"], "cwd")
    if j["stop_file"] is not None:
        j["stop_file"] = _rel(j["stop_file"], "stop_file")
    for k, lo in (("cpu", 1), ("gpu", 0), ("max_attempts", 1), ("stop_grace_s", 0)):
        if not isinstance(j[k], int) or isinstance(j[k], bool) or j[k] < lo:
            raise BadJob("%s must be an integer >= %d" % (k, lo))
    if j["cpu_min"] is None:
        j["cpu_min"] = j["cpu"]
    if not isinstance(j["cpu_min"], int) or isinstance(j["cpu_min"], bool) or not 1 <= j["cpu_min"] <= j["cpu"]:
        raise BadJob("cpu_min must be an integer between 1 and cpu")
    if not isinstance(j["ram_gb"], (int, float)) or isinstance(j["ram_gb"], bool) or j["ram_gb"] < 0:
        raise BadJob("ram_gb must be a number >= 0")
    if not isinstance(j["priority"], int) or isinstance(j["priority"], bool):
        raise BadJob("priority must be an integer")
    if j["timeout_min"] is not None and not (isinstance(j["timeout_min"], (int, float)) and j["timeout_min"] > 0):
        raise BadJob("timeout_min must be a positive number or null")
    for k in ("needs", "after"):
        if not isinstance(j[k], list) or not all(isinstance(x, str) and x for x in j[k]):
            raise BadJob("%s must be a list of strings" % k)
        j[k] = sorted(set(j[k]))
    if not isinstance(j["env"], dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in j["env"].items()):
        raise BadJob("env must map names to strings")
    if j["check"] is not None and not (isinstance(j["check"], str) and j["check"].strip()):
        raise BadJob("check must be a command string")
    j["lease"] = bool(j["lease"])
    if not isinstance(j["states"], list):
        raise BadJob("states must be a list")
    seen, clean = set(), []
    for s in j["states"]:
        if not isinstance(s, dict) or set(s) - {"name", "path", "mode", "version", "only", "create"}:
            raise BadJob("a state is {name, path, mode, version, only, create}")
        if not isinstance(s.get("name"), str) or not STATE_NAME.fullmatch(s["name"]):
            raise BadJob("state name %r: lower-case letters, digits, . _ - and / between parts (run/n9c, loop/orderfog)" % (s.get("name"),))
        if s["name"] in seen:
            raise BadJob("state %s is named twice" % s["name"])
        seen.add(s["name"])
        mode = s.get("mode", "rw")
        if mode not in ("rw", "ro"):
            raise BadJob("state mode is rw or ro")
        version = s.get("version")
        if version is not None and (mode != "ro" or not isinstance(version, int) or isinstance(version, bool) or version < 1):
            raise BadJob("only a read-only state takes a version (a positive integer)")
        only = s.get("only")
        if only is not None and (mode != "ro" or not isinstance(only, list) or not only or not all(isinstance(x, str) and x for x in only)):
            raise BadJob("only a read-only state takes `only` (a list of path patterns)")
        clean.append({"name": s["name"], "path": _rel(s["path"], "a state's path").rstrip("/") if s.get("path") else None, "mode": mode, "version": version,
                      "only": sorted(only) if only else None, "create": bool(s.get("create")) and mode == "rw"})
    j["states"] = clean
    # A job that names its states (or needs only a commit) can run anywhere; one that runs in a machine's own directory cannot.
    j["movable"] = (not j["dir"] and bool(j["ref"] or j["ref_branch"] or j["states"])) if j["movable"] is None else bool(j["movable"])
    j["name"] = _slug(j["name"])
    j["id"] = "%s-%s-%s" % (time.strftime("%Y%m%d-%H%M%S", time.gmtime(now)), secrets.token_hex(2), j["name"])
    j.update(STATE_DEFAULTS)
    j.update({"created": now, "queued": round(queued if queued is not None else time.time(), 3)})  # sub-second, so jobs submitted in one second keep their order
    return j


STATE_DEFAULTS = {"state": "queued", "attempt": 0, "worker": None, "claim": None, "pin": None, "cancel": False, "exit": None, "reason": None,
                  "started": None, "ended": None, "state_in": {},
                  "cpu_granted": None,                              # the CPUs the worker gave it (between cpu_min and cpu)
                  "handbacks": 0,                                   # times a worker handed it back unstarted (its store or remote was away)
                  "work": None, "work_seq": None, "work_done": False}  # the standing work this job is a chunk of; its `until` came true
STATE_NAME = re.compile(r"[a-z0-9][a-z0-9._-]*(/[a-z0-9][a-z0-9._-]*)*")
_NUM = (int, float)
_TYPES = {"cpu": _NUM, "ram_gb": _NUM, "gpu": _NUM, "priority": _NUM, "queued": _NUM, "created": _NUM, "attempt": int, "max_attempts": int,
          "needs": list, "after": list, "env": dict, "cmd": (str, list), "name": str, "cwd": str, "stop_grace_s": _NUM,
          "states": list, "state_in": dict}


def usable_job(j, stem):
    """A job record this code can work with, or None. Missing optional fields are filled with their defaults (an older or newer client wrote it); a
    record that is not a job at all is left alone and listed by `fleet status`, instead of crashing every worker that reads it."""
    if not isinstance(j, dict) or j.get("id") != stem or j.get("state") not in ("queued", "running") + TERMINAL:
        return None
    full = dict(SPEC_DEFAULTS)
    full.update(STATE_DEFAULTS)
    full.update(j)
    full.setdefault("created", 0)
    full.setdefault("queued", full["created"])
    if full["movable"] is None:
        full["movable"] = bool(full["ref"])
    if not isinstance(full["cpu_min"], int) or isinstance(full["cpu_min"], bool):
        full["cpu_min"] = full["cpu"]
    if not all(isinstance(s, dict) and isinstance(s.get("name"), str) and s.get("mode") in ("rw", "ro") for s in full["states"]):
        return None
    for k, t in _TYPES.items():
        if not isinstance(full[k], t) or isinstance(full[k], bool):
            return None
    if not all(isinstance(x, str) for x in full["needs"] + full["after"]):
        return None
    return full


# -------------------------------------------------------------------------------------------------- the queue's files

class State:
    """All jobs and workers of one checkout of the queue branch. Mutate the dicts, then save()."""

    def __init__(self, root):
        self.root = Path(root)
        self.cfg = dict(DEFAULTS)
        self.cfg.update(read_json(self.root / "fleet.json", {}) or {})
        if not isinstance(self.cfg.get("version"), int) or self.cfg["version"] > DEFAULTS["version"]:
            raise QueueError("this queue is format version %r, this fleet reads up to %d: update the fleet tool (git pull in its clone)" % (self.cfg.get("version"), DEFAULTS["version"]))
        self.bad = []
        for k in TIMING_KEYS:  # a setting nobody can work with is ignored (and reported), not allowed to stop every worker
            v = self.cfg.get(k)
            if not isinstance(v, (int, float)) or isinstance(v, bool) or v <= 0:
                self.bad.append("fleet.json %s=%r (using %s)" % (k, v, DEFAULTS[k]))
                self.cfg[k] = DEFAULTS[k]
        if self.cfg.get("store") is not None and not isinstance(self.cfg["store"], str):
            self.cfg["store"] = None
        self.jobs, self.workers = {}, {}   # (self.bad: files that are not a record: left alone, listed by `fleet status`)
        for p in sorted((self.root / "jobs").glob("*.json")):
            j = usable_job(read_json(p), p.stem)
            if j is not None:
                self.jobs[j["id"]] = j
            else:
                self.bad.append("jobs/" + p.name)
        for p in sorted((self.root / "workers").glob("*.json")):
            w = read_json(p)
            if isinstance(w, dict) and w.get("name") == p.stem and isinstance(w.get("capacity", {}), dict) and isinstance(w.get("free", {}), dict) \
                    and isinstance(w.get("labels", []), list) and isinstance(w.get("dirs", []), list):
                self.workers[w["name"]] = w
            else:
                self.bad.append("workers/" + p.name)
        self.states = {}   # name -> head record
        for p in sorted((self.root / "states").glob("*.json")):
            h = read_json(p)
            if isinstance(h, dict) and isinstance(h.get("name"), str) and h["name"].replace("/", "__") == p.stem and isinstance(h.get("history", []), list):
                h.setdefault("history", [])
                h.setdefault("exclude", [])
                h.setdefault("needs", [])       # labels a machine must have to work on this state (gpu:cuda, os:windows)
                h.setdefault("frozen", False)   # no more versions (a game version)
                h.setdefault("version", 0)
                h.setdefault("manifest", None)
                self.states[h["name"]] = h
            else:
                self.bad.append("states/" + p.name)
        self._had_states = set(self.states)
        self.works = {}    # name -> a standing work (works/<name>.json)
        for p in sorted((self.root / "works").glob("*.json")):
            w = read_json(p)
            if isinstance(w, dict) and w.get("name") == p.stem and isinstance(w.get("template"), dict):
                full = dict(WORK_DEFAULTS)
                full.update(w)
                if isinstance(full["live"], list) and all(isinstance(full[k], int) and not isinstance(full[k], bool) for k in ("seq", "done", "fails", "parallel", "max_failures")):
                    self.works[w["name"]] = full
                    continue
            self.bad.append("works/" + p.name)
        self._had_works = set(self.works)
        self.gc = read_json(self.root / "gc.json")   # set while `fleet state gc` deletes blobs: no job with states starts meanwhile
        self._loaded = (set(self.jobs), set(self.workers))
        self._logs = {}

    def save(self):
        if self.gc:
            write_json(self.root / "gc.json", self.gc)
        else:
            (self.root / "gc.json").unlink(missing_ok=True)
        for name, w in self.works.items():
            write_json(self.root / "works" / (name + ".json"), w)
        for name in self._had_works - set(self.works):
            (self.root / "works" / (name + ".json")).unlink(missing_ok=True)
        self._had_works = set(self.works)
        for job in self.jobs.values():
            job.pop("_state_needs", None)
            job.pop("_grant", None)
        for name, head in self.states.items():
            write_json(self.root / "states" / (name.replace("/", "__") + ".json"), head)
        for name in self._had_states - set(self.states):
            (self.root / "states" / (name.replace("/", "__") + ".json")).unlink(missing_ok=True)
        self._had_states = set(self.states)
        for kind, recs, had in (("jobs", self.jobs, self._loaded[0]), ("workers", self.workers, self._loaded[1])):
            for key, rec in recs.items():
                write_json(self.root / kind / (key + ".json"), rec)
            for key in had - set(recs):
                (self.root / kind / (key + ".json")).unlink(missing_ok=True)
                if kind == "jobs":
                    (self.root / "results" / (key + ".log")).unlink(missing_ok=True)
        for job_id, text in self._logs.items():
            p = self.root / "results" / (job_id + ".log")
            p.parent.mkdir(parents=True, exist_ok=True)
            with open(p, "w", encoding="utf-8", newline="\n") as f:
                f.write(text)
        self._loaded = (set(self.jobs), set(self.workers))
        self._logs = {}

    def set_log(self, job_id, text):
        self._logs[job_id] = text

    def log(self, job_id):
        try:
            return (self.root / "results" / (job_id + ".log")).read_text(encoding="utf-8", errors="replace")
        except FileNotFoundError:
            return ""

    def find(self, key):
        """A job by id, unique id prefix, or unique name (the newest of that name)."""
        if key in self.jobs:
            return self.jobs[key]
        hits = [j for i, j in self.jobs.items() if i.startswith(key)]
        if not hits:
            hits = sorted((j for j in self.jobs.values() if j["name"] == key), key=lambda j: j["created"])[-1:]
        if len(hits) != 1:
            raise KeyError("%s job matches %r" % ("no" if not hits else "more than one", key))
        return hits[0]


def tail(text):
    lines = text[-LOG_BYTES:].splitlines()[-LOG_LINES:]
    return "\n".join(lines) + ("\n" if lines else "")


# -------------------------------------------------------------------------------------------------- order and placement

def order_key(j):
    return (-j["priority"], j["queued"], j["id"])


def dep_status(job, jobs):
    """("ok" | "wait" | "failed", the job id that decides it)."""
    waiting = None
    for d in job["after"]:
        dj = jobs.get(d)
        if dj is None:
            return "failed", d + " (gone)"
        if dj["state"] in ("failed", "canceled"):
            return "failed", "%s (%s)" % (d, dj["state"])
        if dj["state"] != "done":
            waiting = waiting or "%s (%s)" % (d, dj["state"])
    return ("wait", waiting) if waiting else ("ok", None)


def cannot_host(job, w):
    """Why this worker can never run the job as both are now, or None. Capacity in use does not count here."""
    if w.get("state") == "retired":
        return "%s is retired" % w["name"]
    if job["pin"] and job["pin"] != w["name"]:
        return "pinned to %s" % job["pin"]
    missing = [l for l in job["needs"] if l not in w.get("labels", [])]
    if missing:
        return "%s lacks label %s" % (w["name"], ", ".join(missing))
    if job["dir"] and job["dir"] not in w.get("dirs", []):
        return "%s does not map dir %s" % (w["name"], job["dir"])
    if (job["ref"] or job["ref_branch"]) and not w.get("refs"):
        return "%s has no clone for ref jobs" % w["name"]
    if job["lease"] and not w.get("lease"):
        return "%s has no lease_cmd" % w["name"]
    if job["states"] and not w.get("store"):
        return "%s has no blob store configured" % w["name"]
    missing = [l for l in job.get("_state_needs", []) if l not in w.get("labels", [])]
    if missing:
        return "%s lacks label %s (asked for by a state)" % (w["name"], ", ".join(missing))
    cap = w.get("capacity", {})
    for k, need in (("cpu", job["cpu_min"]), ("ram_gb", job["ram_gb"]), ("gpu", job["gpu"])):
        if need > cap.get(k, 0):
            return "needs %s %s, %s has %s in all" % (k, _num(need), w["name"], _num(cap.get(k, 0)))
    return None


def does_not_fit(job, free):
    for k, need in (("cpu", job["cpu_min"]), ("ram_gb", job["ram_gb"]), ("gpu", job["gpu"])):
        if need > free.get(k, 0):
            return "needs %s %s, %s free" % (k, _num(need), _num(free.get(k, 0)))
    return None


def _num(x):
    return ("%g" % x) if isinstance(x, float) else str(x)


def repo_key(url):
    """One name for a repository however its URL is spelt (https, ssh, with or without .git): 'github.com/owner/name'; a local path stays a path."""
    u = str(url).strip()
    if u.lower().startswith("file://"):
        u = u[7:]
    if u.startswith(("/", ".", "~")) or re.match(r"^[A-Za-z]:[\\/]", u):
        return u.rstrip("/")  # a path on this machine
    m = re.match(r"^(?:[A-Za-z][A-Za-z0-9+.-]*://)?(?:[^@/]+@)?([^/:]+)(?::\d+(?=/))?[:/](.+?)(?:\.git)?/?$", u)
    return (m.group(1) + "/" + m.group(2)).lower() if m else u.rstrip("/")


def writers(state):
    """state name -> the running job that is writing it. One job at a time writes a state; the lock is simply "such a job is running"."""
    return {s["name"]: j["id"] for j in state.jobs.values() if j["state"] == "running" for s in j["states"] if s["mode"] == "rw"}


def state_inputs(job, state):
    """({name: manifest the job would start from (None: a new state)}, None) or (None, why the job cannot start yet)."""
    out = {}
    if job["states"] and state.gc:
        return None, "the blob store is being cleaned (`fleet state gc` by %s)" % state.gc.get("by")
    for s in job["states"]:
        head = state.states.get(s["name"])
        if s["mode"] == "rw":
            if head and head.get("frozen"):
                return None, "state %s is frozen: it takes no new versions" % s["name"]
            if not (head and head["manifest"]) and not s["create"]:
                return None, "state %s does not exist (a job that starts a new state says --new-state; check the name)" % s["name"]
            out[s["name"]] = head["manifest"] if head else None
        elif s["version"] is not None:
            hit = [h for h in (head or {}).get("history", []) if h.get("version") == s["version"]]
            if not hit:
                return None, "state %s has no version %d%s" % (s["name"], s["version"], "" if head else " (it does not exist yet)")
            out[s["name"]] = hit[-1]["manifest"]
        elif not head or not head["manifest"]:
            return None, "state %s has no version yet" % s["name"]
        else:
            out[s["name"]] = head["manifest"]
    return out, None


def with_state_needs(job, state):
    """The job, knowing the labels its states ask for (`fleet state set NAME --needs gpu:cuda`): work on a state stays on machines of its kind."""
    job["_state_needs"] = sorted({l for s in job["states"] for l in (state.states.get(s["name"]) or {}).get("needs", [])})
    return job


def claimable(state, me, free, ref_slots=0, mem_free_gb=None, reserve_gb=0, warm=None, cold_ok=None):
    """The queued jobs worker `me` (its record) can start now, in order; `free` is its unreserved capacity by its own accounting, `mem_free_gb` the measured
    free physical RAM (None = unknown), `ref_slots` the pool checkouts it has free, `warm(name, manifest)` whether this machine already holds that
    version of a state, `cold_ok(job)` whether this machine has waited long enough to take a job whose state it would have to download (so the work
    stays where it is warm while that machine is free)."""
    free = dict(free)
    out = []
    busy = writers(state)
    for job in sorted((j for j in state.jobs.values() if j["state"] == "queued"), key=order_key):
        if dep_status(job, state.jobs)[0] != "ok" or cannot_host(with_state_needs(job, state), me) or does_not_fit(job, free):
            continue
        if job["states"]:
            if any(s["mode"] == "rw" and s["name"] in busy for s in job["states"]):
                continue
            inputs, why = state_inputs(job, state)
            if inputs is None:
                continue
            cold = [n for n, m in inputs.items() if m and not (warm and warm(n, m))]
            if cold and not (cold_ok is None or cold_ok(job)):
                continue
        if (job["ref"] or job["ref_branch"]) and ref_slots <= 0:
            continue
        if mem_free_gb is not None and job["ram_gb"] + reserve_gb > mem_free_gb:
            continue
        job["_grant"] = int(min(job["cpu"], free.get("cpu", 0)))  # as many CPUs as are free, up to what it can use
        free["cpu"] = free.get("cpu", 0) - job["_grant"]
        for k in ("ram_gb", "gpu"):
            free[k] = free.get(k, 0) - job[k]
        if mem_free_gb is not None:
            mem_free_gb -= job["ram_gb"]
        if job["ref"] or job["ref_branch"]:
            ref_slots -= 1
        for s in job["states"]:
            if s["mode"] == "rw":
                busy[s["name"]] = job["id"]
        out.append(job)
    return out


# -------------------------------------------------------------------------------------------------- state changes

def new_head(name):
    return {"name": name, "version": 0, "manifest": None, "exclude": [], "needs": [], "frozen": False, "history": []}


def publish(state, job, name, manifest, info, now, note=None):
    """A new version of a state, written by `job` (the caller has checked that the job is the state's writer and holds its claim)."""
    head = state.states.setdefault(name, new_head(name))
    if head["manifest"] == manifest:
        return head
    head.update({"version": head["version"] + 1, "manifest": manifest, "files": info.get("files"), "bytes": info.get("bytes"), "updated": int(now),
                 "by": job["id"] if job else None})
    entry = {"version": head["version"], "manifest": manifest, "job": job["id"] if job else None, "at": int(now), "files": info.get("files"),
             "bytes": info.get("bytes")}
    if note:
        entry["note"] = note
    head["history"] = (head["history"] + [entry])[-HISTORY:]
    return head


def claim(job, worker, token, now, inputs=None):
    job.update({"state": "running", "worker": worker, "claim": token, "attempt": job["attempt"] + 1, "started": int(now), "ended": None, "exit": None,
                "reason": None, "state_in": dict(inputs or {}), "cpu_granted": job.pop("_grant", None) or job["cpu"]})
    if not job["movable"]:
        job["pin"] = worker


def finish(job, code, reason, now):
    """The runner's result: done on exit 0 (and a passed check), canceled when a cancel stopped it, else failed. A job that ended well before a cancel
    reached it is done."""
    job.update({"exit": code, "ended": int(now), "claim": None})
    if code == 0 and not reason:
        job.update({"state": "done", "reason": None})
    elif job["cancel"]:
        job.update({"state": "canceled", "reason": reason or "canceled"})
    else:
        job.update({"state": "failed", "reason": reason or "exit %s" % code})


def release_lost(job, now, why):
    """A running job whose process is gone without a result: back to the queue while it has attempts left."""
    worker = job["worker"]
    job.update({"claim": None, "exit": None})
    if job["cancel"]:
        job.update({"state": "canceled", "reason": "canceled", "ended": int(now)})
    elif job["attempt"] < job["max_attempts"]:
        job.update({"state": "queued", "worker": None, "reason": "requeued: %s (%s)" % (why, worker), "started": None})
        if job["ref_branch"]:
            job["ref"] = None  # it starts again from wherever its branch is then
    else:
        job.update({"state": "failed", "reason": "lost: %s (%s), no attempts left" % (why, worker), "ended": int(now)})


MAX_HANDBACKS = 20


def give_back(job, now, why="worker stopped", count=True):
    """A job its worker could not run or was told to stop, through no fault of the job (`worker stop --now`, the store or the remote away): queued
    again, the attempt not counted. A job that keeps being handed back fails in the end, with the reason, so that someone sees it; waiting for
    a first clone to finish (`count=False`) is not counted towards that."""
    job.update({"state": "queued", "worker": None, "claim": None, "exit": None, "started": None, "attempt": max(0, job["attempt"] - 1),
                "reason": "requeued: %s" % why, "handbacks": job.get("handbacks", 0) + (1 if count else 0)})
    if job["ref_branch"]:
        job["ref"] = None
    if job["handbacks"] > MAX_HANDBACKS:
        job.update({"state": "failed", "reason": "handed back %d times, last: %s" % (job["handbacks"], why), "ended": int(now)})


def fail_dependents(state, now):
    changed = True
    while changed:
        changed = False
        for job in state.jobs.values():
            if job["state"] == "queued" and job["after"]:
                st, which = dep_status(job, state.jobs)
                if st == "failed":
                    job.update({"state": "failed", "reason": "dependency %s" % which, "ended": int(now)})
                    changed = True


def reap(state, lost, now, lost_long=None):
    """Running jobs of workers that are gone. `lost` = names of workers this observer has not seen beat for stale_s. Movable jobs go back to the queue; a
    non-movable job stays with its worker (its state is there) unless the worker was retired or its record removed. A job that is writing a state is
    given longer (`lost_long`, writer_stale_s): its machine may only be offline, still working, and rerunning it elsewhere would throw that work away."""
    lost_long = lost if lost_long is None else lost_long
    for job in state.jobs.values():
        if job["state"] != "running":
            continue
        w = state.workers.get(job["worker"])
        gone = w is None or w.get("state") == "retired"
        writes = any(s["mode"] == "rw" for s in job["states"])
        if job["movable"] and (gone or job["worker"] in (lost_long if writes else lost)):
            release_lost(job, now, "worker retired" if gone else "worker not seen")
        elif gone:
            job.update({"state": "canceled" if job["cancel"] else "failed", "reason": "worker retired", "ended": int(now), "claim": None})


def retire(state, name, now):
    w = state.workers.get(name)
    if w is None:
        raise KeyError("no worker %r" % name)
    w.update({"state": "retired", "desired": "drain", "running": []})
    reap(state, set(), now)
    for job in state.jobs.values():
        if job["state"] == "queued" and job["pin"] == name:
            job.update({"state": "failed", "reason": "worker retired (the job was pinned to %s)" % name, "ended": int(now)})
    fail_dependents(state, now)


def cancel(state, job, now):
    if job["state"] == "queued":
        job.update({"state": "canceled", "reason": "canceled", "ended": int(now), "cancel": True})
    elif job["state"] == "running":
        job["cancel"] = True  # its worker stops it and reports
        reap(state, set(), now)  # ... unless that worker is gone for good
    fail_dependents(state, now)


def retry(state, job, now, unpin=False):
    if job["state"] not in TERMINAL:
        raise ValueError("%s is %s: only a finished job can be retried" % (job["id"], job["state"]))
    w = state.works.get(job.get("work"))
    if w is not None and job["id"] not in w["live"]:
        if len(w["live"]) >= w["parallel"] or w["finished"]:
            raise ValueError("%s is a job of the work %s, which %s: use `fleet work resume %s` (or add the work again)" % (
                job["id"], w["name"], "is finished" if w["finished"] else "already has its next job", w["name"]))
        w["live"].append(job["id"])  # it is the work's job again: no second one is made beside it
    revive = [job]
    while revive:
        j = revive.pop()
        j.update({"state": "queued", "attempt": 0, "worker": None, "claim": None, "cancel": False, "exit": None, "reason": None, "queued": round(now, 3),
                  "started": None, "ended": None, "handbacks": 0, "work_done": False})
        if j["ref_branch"]:
            j["ref"] = None  # from wherever its branch is now
        revive += [d for d in state.jobs.values() if d["state"] == "failed" and str(d["reason"]).startswith("dependency") and j["id"] in d["after"]]
    if unpin:
        job["pin"] = None


def gc(state, days, now):
    """Removes finished jobs older than `days` that no unfinished job depends on. Returns the removed ids."""
    needed = {d for j in state.jobs.values() if j["state"] not in TERMINAL for d in j["after"]}
    old = [i for i, j in state.jobs.items() if j["state"] in TERMINAL and i not in needed and (j["ended"] or j["created"]) < now - days * 86400]
    for i in old:
        del state.jobs[i]
    return old


# -------------------------------------------------------------------------------------------------- standing works

WORK_DEFAULTS = {"by": "", "created": 0, "enabled": True, "paused": None, "finished": False, "parallel": 1, "max_jobs": None, "max_failures": 2,
                 "until": None, "min_gap_s": 60, "retry_after_s": 1800, "retries": 0, "keep_jobs": 50, "seq": 0, "done": 0, "fails": 0, "live": [],
                 "last": None, "fed": 0, "recent": []}


def new_work(name, template, by="", parallel=1, max_jobs=None, max_failures=2, until=None, now=None, min_gap_s=60, retry_after_s=1800):
    """A standing work: a job template the fleet keeps turning into jobs (chunks), one after the other, for as long as it is active. `template` is a
    job spec; `{seq}` in its command, name and env becomes the chunk's number."""
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]*", name or ""):
        raise BadJob("work name %r: lower-case letters, digits, . _ -" % (name,))
    if not isinstance(parallel, int) or parallel < 1 or (max_jobs is not None and (not isinstance(max_jobs, int) or max_jobs < 1)) or not isinstance(max_failures, int) or max_failures < 1:
        raise BadJob("parallel, max_jobs and max_failures are positive integers")
    if not isinstance(min_gap_s, (int, float)) or isinstance(min_gap_s, bool) or min_gap_s < 0:
        raise BadJob("the gap between a work's jobs is a number of seconds >= 0")
    template = dict(template)
    if template.get("movable") is None and not template.get("dir"):
        template["movable"] = True  # a work's chunk is rerun elsewhere when its machine is lost: a work must not hang on one machine
    new_job(work_spec({"template": template, "name": name}, 1))  # the template must make a valid job
    if parallel > 1 and any(s.get("mode", "rw") == "rw" for s in template.get("states", [])):
        raise BadJob("a work that writes a state runs one job at a time (parallel 1)")
    if parallel > 1 and template.get("ref_branch"):
        raise BadJob("a work that follows a branch runs one job at a time (its jobs push to that branch)")
    w = dict(WORK_DEFAULTS)
    w.update({"name": name, "by": by, "created": int(now or time.time()), "parallel": parallel, "max_jobs": max_jobs, "max_failures": max_failures,
              "until": until, "min_gap_s": min_gap_s, "retry_after_s": retry_after_s, "template": template, "live": [], "recent": []})
    return w


def work_spec(work, seq):
    def sub(v):
        return v.replace("{seq}", str(seq)) if isinstance(v, str) else [sub(x) for x in v] if isinstance(v, list) else v
    spec = dict(work["template"])
    spec["cmd"] = sub(spec.get("cmd"))
    spec["env"] = {k: sub(v) for k, v in (spec.get("env") or {}).items()}
    spec["name"] = sub(spec.get("name") or work["name"])
    return spec


def feed(state, now):
    """Keeps every active work supplied with its next job: this is what uses idle machines without anyone submitting. Any worker (and the client) calls
    it inside a queue transaction. A work pauses itself, with the reason, when its jobs fail max_failures times in a row or one is cancelled; it is
    finished when a job's `until` came true or max_jobs were made. A work that cannot be handled at all is paused with the error: one bad record must
    never stop the workers. Returns the notes of what it did."""
    notes = []
    for w in state.works.values():
        try:
            _feed_one(state, w, now, notes)
        except Exception as e:
            if not w.get("paused"):
                w["paused"] = "cannot make its job: %s: %s" % (type(e).__name__, e)
                notes.append("work %s paused: %s" % (w.get("name"), w["paused"]))
    return notes


def _feed_one(state, w, now, notes):
    for job_id in list(w["live"]):
        j = state.jobs.get(job_id)
        if j is not None and j["state"] not in TERMINAL:
            continue
        w["live"].remove(job_id)
        if j is None:
            continue
        w["last"] = {"id": j["id"], "state": j["state"], "reason": j["reason"], "worker": j["worker"], "ended": j["ended"]}
        if j["state"] == "done":
            w["fails"] = 0
            w["retries"] = 0
            w["done"] += 1
            w["recent"].append(j["id"])
            if j.get("work_done"):
                w["finished"] = True
                notes.append("work %s is finished (%s)" % (w["name"], j["id"]))
        elif j["state"] == "failed" and j.get("reason") == "exit 75":
            # exit 75 (EX_TEMPFAIL): "nothing can be done now, come back later" (a usage limit, an outage). Not a failure: the next job waits.
            w["retries"] = w.get("retries", 0) + 1
            w["fed"] = now + (w.get("retry_after_s") or 1800) - (w.get("min_gap_s") or 0)
            notes.append("work %s: its job asked to be tried again later (%d in a row); the next one in %d min" % (
                w["name"], w["retries"], (w.get("retry_after_s") or 1800) // 60))
            continue
        elif j["state"] == "failed":
            w["fails"] += 1
            if w["fails"] >= w["max_failures"] and not w["paused"]:
                w["paused"] = "%d job(s) in a row failed (last: %s: %s)" % (w["fails"], j["id"], j["reason"])
                notes.append("work %s paused: %s" % (w["name"], w["paused"]))
        elif not w["paused"]:
            w["paused"] = "its job %s was cancelled" % j["id"]
            notes.append("work %s paused: %s" % (w["name"], w["paused"]))
    # the records of a work's old successful jobs are dropped as it goes (the last keep_jobs stay): a work can run for months
    needed = {d for j in state.jobs.values() if j["state"] not in TERMINAL for d in j["after"]}
    while len(w["recent"]) > max(1, int(w.get("keep_jobs") or 50)):
        old = w["recent"].pop(0)
        if old in state.jobs and state.jobs[old]["state"] == "done" and old not in needed:
            del state.jobs[old]
    if not w["enabled"] or w["paused"] or w["finished"]:
        return
    # the brake: a work whose jobs end at once must not fill the queue (and its git history) with thousands of records a night
    if now - (w.get("fed") or 0) < (w.get("min_gap_s") or 0):
        return
    while len(w["live"]) < w["parallel"]:
        if w["max_jobs"] and w["seq"] >= w["max_jobs"]:
            if not w["live"]:
                w["finished"] = True
            break
        job = new_job(work_spec(w, w["seq"] + 1), now, queued=now)
        w["seq"] += 1
        job.update({"work": w["name"], "work_seq": w["seq"], "by": w.get("by") or ""})
        state.jobs[job["id"]] = job
        w["live"].append(job["id"])
        w["fed"] = now
        notes.append("work %s: queued %s" % (w["name"], job["id"]))


def idle(state, now):
    """{worker: free capacity} for live workers that have free CPUs and no queued job they could start: compute nobody is using."""
    out = {}
    queued = [j for j in state.jobs.values() if j["state"] == "queued" and dep_status(j, state.jobs)[0] == "ok"]
    for w in state.workers.values():
        if not seems_live(w, state.cfg, now) or w.get("state") != "live" or w.get("desired") == "drain":
            continue
        free = w.get("free", {})
        if free.get("cpu", 0) < 1:
            continue
        if not any(cannot_host(with_state_needs(j, state), w) is None and does_not_fit(j, free) is None for j in queued):
            out[w["name"]] = free
    return out


# -------------------------------------------------------------------------------------------------- for people

def ago(sec):
    sec = int(max(0, sec))
    if sec < 90:
        return "%ds" % sec
    if sec < 5400:
        return "%dm" % (sec // 60)
    return "%.1fh" % (sec / 3600.0) if sec < 172800 else "%dd" % (sec // 86400)


def seems_live(w, cfg, now):
    """Display only (wall clocks of two machines): a worker that is not stopped and was seen within stale_s."""
    return w.get("state") in ("live", "draining") and now - (w.get("seen") or 0) <= cfg["stale_s"]


def why_waiting(job, state, now):
    """One line for `fleet status`: why a queued job is not running yet."""
    st, which = dep_status(job, state.jobs)
    if st != "ok":
        return "after %s" % which
    if job["states"]:
        busy = writers(state)
        held = ["%s (written by %s)" % (s["name"], busy[s["name"]]) for s in job["states"] if s["mode"] == "rw" and s["name"] in busy]
        if held:
            return "waits for state " + ", ".join(held)
        inputs, why = state_inputs(job, state)
        if inputs is None:
            return why
    workers = [w for w in state.workers.values() if w.get("state") != "retired"]
    if not workers:
        return "no workers"
    with_state_needs(job, state)
    hosts = [w for w in workers if cannot_host(job, w) is None]
    if not hosts:
        if job["pin"]:
            return "pinned to %s, which cannot take it now" % job["pin"]
        return "no worker can take it: " + "; ".join(sorted({cannot_host(job, w) for w in workers})[:3])
    live = [w for w in hosts if seems_live(w, state.cfg, now)]
    if not live:
        return "; ".join("%s %s, last seen %s ago" % (w["name"], w.get("state"), ago(now - (w.get("seen") or 0))) for w in hosts[:3])
    draining = [w for w in live if w.get("state") == "draining" or w.get("desired") == "drain"]
    if len(draining) == len(live):
        return "%s draining" % ", ".join(w["name"] for w in live)
    reasons = [("%s: %s" % (w["name"], does_not_fit(job, w.get("free", {})))) for w in live if does_not_fit(job, w.get("free", {}))]
    if reasons:
        return "; ".join(reasons[:3])
    if job["states"]:
        inputs = state_inputs(job, state)[0] or {}
        wait = state.cfg.get("cold_wait_s", 90) - (now - job["queued"])
        cold = [w["name"] for w in live if any(m and (w.get("warm") or {}).get(n) != m[:12] for n, m in inputs.items())]
        if wait > 0 and len(cold) == len(live):
            return "no free machine holds its state: %s fetches it in about %ds" % (", ".join(cold[:3]), wait)
    return "next (a worker will take it on its next poll)"
