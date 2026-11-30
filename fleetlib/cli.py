"""fleet: the command line for thinking agents, George and the workers (design section 7). `fleet --help` lists the commands."""
from __future__ import annotations

import argparse
import getpass
import hashlib
import json
import os
import sys
import tempfile
import time
from pathlib import Path

from . import blobs, model, states, worker as workermod
from .store import DEFAULT_BRANCH, Queue, QueueError, QueueUnreachable, _git, parse_queue, read_json

EX_FAILED, EX_CANCELED, EX_USAGE, EX_UNAVAILABLE, EX_TIMEOUT = 1, 2, 64, 69, 75


def queue_spec(arg=None, cfg=None):
    """Where the queue is: --queue, the worker config, FLEET_QUEUE, ~/.fleet/config.json, else the branch fleet-queue of the repository this
    tool was cloned from (so a machine that has cloned the tool needs no setting at all)."""
    spec = arg or (cfg or {}).get("queue") or os.environ.get("FLEET_QUEUE") or (read_json(workermod.fleet_home() / "config.json") or {}).get("queue")
    if spec:
        return spec
    here = Path(__file__).resolve().parent.parent
    rc, out, _ = _git(["remote", "get-url", "origin"], cwd=str(here), check=False) if (here / ".git").exists() else (1, "", "")
    if rc != 0 or not out.strip():
        raise QueueError("no queue configured: pass --queue URL[#branch] or set FLEET_QUEUE (this tool is not in a git clone with an origin remote)")
    return out.strip() + "#" + DEFAULT_BRANCH


def open_queue(args):
    url, branch = parse_queue(queue_spec(args.queue))
    key = hashlib.sha1(("%s#%s" % (url, branch)).encode()).hexdigest()[:12]
    return Queue(url, branch, workermod.fleet_home() / "client" / key, ident=os.environ.get("FLEET_BY") or getpass.getuser())


def store_spec(a):
    """Where the blob store is, as this machine reaches it: --store, FLEET_STORE, ~/.fleet/config.json."""
    spec = getattr(a, "store", None) or os.environ.get("FLEET_STORE") or (read_json(workermod.fleet_home() / "config.json") or {}).get("store")
    if not spec and a.command != "init":
        spec = open_queue(a).read(lambda root: model.State(root).cfg).get("store")  # the store every machine uses unless it says otherwise
    return spec


def _state_arg(text, mode, create=False):
    """NAME[:PATH] for --state, NAME[@VERSION][:PATH][#PATTERN,...] for --use."""
    text, _, only = text.partition("#")
    name, _, path = text.partition(":")
    version = None
    if "@" in name:
        name, _, v = name.partition("@")
        if mode != "ro" or not v.isdigit():
            raise QueueError("%r: only --use takes a version, NAME@N" % text)
        version = int(v)
    if only and mode != "ro":
        raise QueueError("%r: only --use takes #PATTERN" % text)
    return {"name": name, "path": path or None, "mode": mode, "version": version, "only": [p for p in only.split(",") if p] or None, "create": create}


def _repo(a):
    """The repository a --ref / --follow job belongs to: --repo, else the origin of the clone the command is run in."""
    if a.repo:
        return a.repo
    rc, out, _ = _git(["remote", "get-url", "origin"], check=False)
    if rc != 0 or not out.strip():
        raise QueueError("which repository? run this inside its clone (its origin is used) or pass --repo URL")
    return out.strip()


def _resolve_ref(ref, check=True):
    rc, out, err = _git(["rev-parse", "--verify", "-q", ref + "^{commit}"], check=False)
    if rc != 0:
        raise QueueError("cannot resolve ref %r here (run submit inside the game repository)" % ref)
    sha = out.strip()
    if check and not _git(["branch", "-r", "--contains", sha], check=False)[1].strip():
        raise QueueError("commit %s is on no remote branch: push it first, the workers fetch it (--no-ref-check to skip this test)" % sha[:12])
    return sha


def _kv(items, what):
    out = {}
    for it in items or []:
        if "=" not in it:
            raise QueueError("%s wants K=V, not %r" % (what, it))
        k, v = it.split("=", 1)
        out[k] = v
    return out


def _csv(s):
    return [x for x in (s or "").split(",") if x]


# -------------------------------------------------------------------------------------------------- commands

def cmd_init(a):
    q = open_queue(a)
    store = getattr(a, "init_store", None) or a.store
    q.init({"store": store} if store else None)
    print("created the queue: %s#%s%s" % (q.url, q.branch, ("; every machine uses the store %s unless it says otherwise" % store) if store else ""))
    return 0


def cmd_config(a):
    """The queue's own settings (fleet.json): what every machine shares."""
    q = open_queue(a)
    if a.key is None:
        cfg = q.read(lambda root: model.State(root).cfg)
        for k in sorted(cfg):
            print("%-16s %s" % (k, cfg[k]))
        return 0
    if a.value is None:
        raise QueueError("fleet config KEY VALUE")
    if a.key in model.TIMING_KEYS:
        try:
            value = float(a.value)
            value = int(value) if value == int(value) else value
        except ValueError:
            value = None
        if value is None or value <= 0:
            raise QueueError("%s takes a number of seconds, not %r" % (a.key, a.value))
    elif a.key == "store":
        value = None if a.value in ("none", "null", "") else a.value
        if value is not None:
            blobs.open_store(value)  # a spec this code understands
    else:
        raise QueueError("no setting %r: the settings are store, %s" % (a.key, ", ".join(model.TIMING_KEYS)))

    def fn(root):
        cfg = read_json(root / "fleet.json", {}) or {}
        cfg[a.key] = value
        (root / "fleet.json").write_text(json.dumps(cfg, indent=1, sort_keys=True) + "\n")
    q.txn(fn, "config %s" % a.key)
    print("%s = %s" % (a.key, value))
    return 0


def cmd_work(a):
    q = open_queue(a)
    now = time.time()
    if a.action == "list":
        st = q.read(model.State)
        _print_works(st, now)
        if not st.works:
            print("no standing works (fleet work add NAME [job options] -- CMD)")
        return 0
    if not a.work:
        raise QueueError("fleet work %s NAME" % a.action)
    if a.action == "show":
        st = q.read(model.State)
        if a.work not in st.works:
            raise QueueError("no work %s" % a.work)
        print(json.dumps(st.works[a.work], indent=1, sort_keys=True))
        return 0
    if a.action == "add":
        work = model.new_work(a.work, _spec(a, default_name=a.work), by=os.environ.get("FLEET_BY") or getpass.getuser(), parallel=a.parallel,
                              max_jobs=a.max_jobs, max_failures=a.max_failures, until=a.until, min_gap_s=a.gap, retry_after_s=a.retry_after)

        def change(st, now):
            if a.work in st.works:
                raise ValueError("there is a work %s already (fleet work remove %s first)" % (a.work, a.work))
            st.works[a.work] = json.loads(json.dumps(work))  # a copy: this function runs again when the transaction loses a race
            st.works[a.work]["template"]["after"] = sorted(st.find(k)["id"] for k in work["template"]["after"])  # KeyError for an unknown job
            return ["work %s added" % a.work] + model.feed(st, now)
        return _edit(a, "work add %s" % a.work, change)

    def change(st, now):
        w = st.works.get(a.work)
        if w is None:
            raise KeyError("no work %s" % a.work)
        if a.action == "pause":
            w["paused"] = "paused by %s" % (os.environ.get("FLEET_BY") or getpass.getuser())
            return ["work %s paused (its running job goes on; no new one is made)" % a.work]
        if a.action == "resume":
            if w["finished"]:
                raise ValueError("work %s is finished (%d jobs); to run it again: fleet work remove %s, then add it" % (a.work, w["done"], a.work))
            w.update({"paused": None, "fails": 0, "enabled": True, "fed": 0})
            return ["work %s resumed" % a.work] + model.feed(st, now)
        del st.works[a.work]
        return ["work %s removed (its jobs stay: %s)" % (a.work, ", ".join(w["live"]) or "none live")]
    return _edit(a, "work %s %s" % (a.action, a.work), change)


def _print_works(st, now):
    for w in sorted(st.works.values(), key=lambda w: w["name"]):
        waits = (w.get("fed") or 0) + (w.get("min_gap_s") or 0) - now
        status = "finished" if w["finished"] else ("PAUSED: " + w["paused"]) if w["paused"] else "active"
        if status == "active" and not w["live"] and waits > 90:
            status = "waiting: its job asked to be tried again later (%d in a row); the next one in %d min" % (w.get("retries", 0), waits // 60 + 1)
        live = ", ".join("%s (%s)" % (i, st.jobs[i]["state"] + ((" on " + st.jobs[i]["worker"]) if st.jobs[i]["state"] == "running" else "")) for i in w["live"] if i in st.jobs)
        print("  %-22s %-9s job %d, %d done  %s%s" % (w["name"], status.split(":")[0], w["seq"], w["done"], live, ("  " + status) if ":" in status else ""))


def _spec(a, default_name=None):
    """The job spec the options and the command describe."""
    if not a.cmd:
        raise QueueError("give the command after a `--`: fleet %s [options] -- CMD ARGS..." % a.command)
    cmd = a.cmd[0] if len(a.cmd) == 1 else list(a.cmd)
    import re
    if not re.fullmatch(r"[0-9]+(-[0-9]+)?", str(a.cpu)):
        raise QueueError("--cpu takes N or N-M, not %r" % a.cpu)
    lo, _, hi = str(a.cpu).partition("-")
    return {"name": a.name or default_name or Path((a.cmd[0].split() or ["job"])[0]).name, "by": os.environ.get("FLEET_BY") or getpass.getuser(), "cmd": cmd,
            "ref": _resolve_ref(a.ref, not a.no_ref_check) if a.ref else None, "ref_branch": a.follow, "repo": _repo(a) if (a.ref or a.follow) else None,
            "dir": a.dir, "cwd": a.cwd or "",
            "cpu": int(hi or lo), "cpu_min": int(lo), "ram_gb": a.ram, "gpu": a.gpu, "needs": _csv(a.needs), "priority": a.priority, "after": _csv(a.after),
            "env": _kv(a.env, "--env"), "check": a.check, "lease": a.lease, "timeout_min": a.timeout, "max_attempts": a.attempts,
            "stop_file": a.stop_file, "stop_grace_s": a.stop_grace, "movable": True if a.movable else (False if a.pinned else None),
            "states": [_state_arg(t, "rw") for t in a.state or []] + [_state_arg(t, "rw", True) for t in a.new_state or []]
                      + [_state_arg(t, "ro") for t in a.use or []]}


def cmd_submit(a):
    job = model.new_job(_spec(a))
    q = open_queue(a)

    def fn(root):
        st = model.State(root)
        job["after"] = sorted(st.find(k)["id"] for k in job["after"])  # KeyError for an unknown id
        st.jobs[job["id"]] = job
        st.save()
    try:
        q.txn(fn, "submit %s" % job["id"])
    except KeyError as e:
        raise QueueError("--after: %s" % e.args[0])
    print(job["id"])
    if a.wait:
        return _wait(q, [job["id"]], None, True)
    return 0


def _job_line(j, st, now):
    cpu = j.get("cpu_granted") if j["state"] != "queued" and j.get("cpu_granted") else ("%s-%s" % (j["cpu_min"], j["cpu"]) if j["cpu_min"] != j["cpu"] else j["cpu"])
    res = "cpu %s ram %s%s" % (cpu, model._num(j["ram_gb"]), " gpu %s" % j["gpu"] if j["gpu"] else "")
    where = ("ref " + j["ref"][:10]) if j["ref"] else ("branch " + j["ref_branch"]) if j["ref_branch"] else ("dir " + j["dir"]) if j["dir"] else "-"
    if j["state"] == "queued":
        note = model.why_waiting(j, st, now)
    elif j["state"] == "running":
        w = st.workers.get(j["worker"], {})
        note = "on %s for %s" % (j["worker"], model.ago(now - (j["started"] or now)))
        if not model.seems_live(w, st.cfg, now):
            note += " (worker not seen for %s)" % model.ago(now - (w.get("seen") or 0))
        if j["cancel"]:
            note += " (cancel requested)"
    else:
        note = "%s%s, %s ago" % (("on %s" % j["worker"]) if j["worker"] else "", (" " + j["reason"]) if j["reason"] else "", model.ago(now - (j["ended"] or now)))
    return "%-44s %-8s p%-2d %-22s %-14s %s" % (j["id"], j["state"], j["priority"], res, where, note.strip())


def _status_data(st, now):
    live = {n: w for n, w in st.workers.items() if model.seems_live(w, st.cfg, now)}
    return {"workers": list(st.workers.values()),
            "jobs": sorted((j for j in st.jobs.values() if j["state"] not in model.TERMINAL), key=model.order_key),
            "idle": model.idle(st, now), "works": list(st.works.values()), "states": list(st.states.values()),
            "waiting": {j["id"]: model.why_waiting(j, st, now) for j in st.jobs.values() if j["state"] == "queued"}}


def cmd_status(a):
    st = open_queue(a).read(model.State)
    now = time.time()
    if a.json:
        print(json.dumps(_status_data(st, now), indent=1, sort_keys=True))
        return 0
    _print_workers(st, now, False)
    if st.works:
        print("\nWORKS (kept running by the fleet)")
        _print_works(st, now)
    jobs = sorted((j for j in st.jobs.values() if j["state"] not in model.TERMINAL), key=lambda j: (j["state"] != "running",) + model.order_key(j))
    done = sorted((j for j in st.jobs.values() if j["state"] in model.TERMINAL), key=lambda j: j["ended"] or 0)[-5:]
    print("\nJOBS: %d running, %d queued" % (sum(j["state"] == "running" for j in jobs), sum(j["state"] == "queued" for j in jobs)))
    for j in jobs:
        print("  " + _job_line(j, st, now))
    if done:
        print("recently finished:")
        for j in done:
            print("  " + _job_line(j, st, now))
    spare = model.idle(st, now)
    if spare:
        print("\nIDLE: " + "; ".join("%s has %s CPU%s free and no queued job it can take" % (n, model._num(f.get("cpu", 0)), (", %s GPU" % f["gpu"]) if f.get("gpu") else "")
                                     for n, f in sorted(spare.items())) + "  (a standing work would use it: fleet work add ...)")
    for name in st.bad:
        print("WARNING: %s in the queue is not a valid record (ignored)" % name)
    return 0


def _print_workers(st, now, show_all):
    print("WORKERS")
    for w in sorted(st.workers.values(), key=lambda w: w["name"]):
        if w.get("state") == "retired" and not show_all:
            continue
        cap, free = w.get("capacity", {}), w.get("free", {})
        state = w.get("state")
        if state in ("live", "draining") and not model.seems_live(w, st.cfg, now):
            state = "unseen"
        elif state == "live" and w.get("desired") == "drain":
            state = "draining"
        print("  %-14s %-9s seen %-5s cpu %s/%s  ram %s/%s  gpu %s/%s  jobs %d" % (
            w["name"], state, model.ago(now - (w.get("seen") or 0)), model._num(free.get("cpu", 0)), cap.get("cpu", 0), model._num(free.get("ram_gb", 0)),
            model._num(cap.get("ram_gb", 0)), free.get("gpu", 0), cap.get("gpu", 0), len(w.get("running", []))))
        if show_all:
            print("      labels: %s" % " ".join(w.get("labels", [])))
            print("      dirs: %s   ref jobs: %s   lease jobs: %s" % (" ".join(w.get("dirs", [])) or "-", "yes" if w.get("refs") else "no", "yes" if w.get("lease") else "no"))


def cmd_workers(a):
    st = open_queue(a).read(model.State)
    _print_workers(st, time.time(), True)
    return 0


def cmd_list(a):
    st = open_queue(a).read(model.State)
    now = time.time()
    jobs = sorted(st.jobs.values(), key=lambda j: j["created"])
    if a.state:
        jobs = [j for j in jobs if j["state"] == a.state]
    elif not a.all:
        jobs = [j for j in jobs if j["state"] not in model.TERMINAL] + [j for j in jobs if j["state"] in model.TERMINAL][-10:]
    if a.json:
        print(json.dumps(jobs, indent=1, sort_keys=True))
    else:
        for j in jobs:
            print(_job_line(j, st, now))
    return 0


def cmd_show(a):
    st = open_queue(a).read(model.State)
    print(json.dumps(st.find(a.id), indent=1, sort_keys=True))
    return 0


def _local_log(job_id):
    """The full log, when the job runs or ran on a worker of this machine."""
    found = []
    for base in (workermod.fleet_home() / "workers").glob("*"):
        found += list((base / "jobs").glob(job_id + ".*/log.txt")) + list((base / "logs").glob(job_id + ".log"))
    return max(found, key=lambda p: p.stat().st_mtime) if found else None


def cmd_log(a):
    def look(root):
        st = model.State(root)
        j = st.find(a.id)
        return j, st.log(j["id"])
    j, text = open_queue(a).read(look)
    p = _local_log(j["id"])
    if p is not None:
        local = p.read_text(encoding="utf-8", errors="replace")
        sys.stdout.write(local if a.full else model.tail(local))
    elif j["state"] == "running":
        print("(%s is running on %s; its log is on that machine until it ends)" % (j["id"], j["worker"]))
    else:
        sys.stdout.write(text)
    return 0


def _wait(q, ids, timeout_min, show_log):
    t0 = time.monotonic()
    last = {}
    def look(root):
        st = model.State(root)
        return st, {i: st.log(st.find(i)["id"]) for i in ids}
    down = 0
    while True:
        try:
            st, logs = q.read(look)
        except QueueUnreachable as e:  # an outage is not the job's result: keep waiting
            down += 1
            if down == 1:
                print("%s queue unreachable, still waiting: %s" % (time.strftime("%H:%M:%S"), e), flush=True)
            if timeout_min is not None and time.monotonic() - t0 > timeout_min * 60:
                return EX_TIMEOUT
            time.sleep(min(60.0, a_interval() * down))
            continue
        down = 0
        jobs = [st.find(i) for i in ids]
        for j in jobs:
            if last.get(j["id"]) != j["state"]:
                last[j["id"]] = j["state"]
                print("%s %s: %s%s" % (time.strftime("%H:%M:%S"), j["id"], j["state"],
                                       (" on " + j["worker"]) if j["state"] == "running" else (" (%s)" % j["reason"]) if j["reason"] else ""), flush=True)
        if all(j["state"] in model.TERMINAL for j in jobs):
            for j in jobs:
                if show_log or j["state"] != "done":
                    sys.stdout.write("--- %s (%s, exit %s) ---\n%s" % (j["id"], j["state"], j["exit"], logs.get(j["id"], "")))
            states = {j["state"] for j in jobs}
            return EX_FAILED if "failed" in states else EX_CANCELED if "canceled" in states else 0
        if timeout_min is not None and time.monotonic() - t0 > timeout_min * 60:
            print("timeout: still waiting for %s" % ", ".join(j["id"] for j in jobs if j["state"] not in model.TERMINAL))
            return EX_TIMEOUT
        time.sleep(a_interval())


def a_interval():
    return float(os.environ.get("FLEET_WAIT_INTERVAL") or 15)


def cmd_wait(a):
    q = open_queue(a)
    ids = q.read(lambda root: [model.State(root).find(i)["id"] for i in a.ids])
    return _wait(q, ids, a.timeout, a.log)


def _edit(a, message, change):
    """One transaction that applies change(state, now) and prints what it returns."""
    q = open_queue(a)
    out = []

    def fn(root):
        st = model.State(root)
        out[:] = change(st, time.time()) or []
        st.save()
    try:
        q.txn(fn, message)
    except (KeyError, ValueError) as e:
        raise QueueError(str(e.args[0]))
    for line in out:
        print(line)
    return 0


def cmd_cancel(a):
    def change(st, now):
        lines = []
        for key in a.ids:
            j = st.find(key)
            model.cancel(st, j, now)
            lines.append("%s: %s" % (j["id"], "canceled" if j["state"] == "canceled" else "cancel requested (running on %s)" % j["worker"] if j["state"] == "running" else j["state"]))
        return lines
    return _edit(a, "cancel", change)


def cmd_retry(a):
    def change(st, now):
        j = st.find(a.id)
        model.retry(st, j, now, a.unpin)
        return ["%s: queued again%s" % (j["id"], (", pinned to %s" % j["pin"]) if j["pin"] else "")]
    return _edit(a, "retry", change)


def _set_desired(a, value):
    def change(st, now):
        w = st.workers.get(a.worker)
        if w is None:
            raise KeyError("no worker %r" % a.worker)
        if w.get("state") == "retired":
            if value == "run":
                w["state"] = "stopped"  # un-retire: the worker may be started again
            else:
                raise ValueError("%s is retired" % a.worker)
        w["desired"] = value
        return ["%s: %s" % (a.worker, "takes no new jobs (its running jobs go on)" if value == "drain" else "takes jobs again")]
    return _edit(a, "%s %s" % (value, a.worker), change)


def cmd_drain(a):
    return _set_desired(a, "drain")


def cmd_resume(a):
    return _set_desired(a, "run")


def cmd_retire(a):
    def change(st, now):
        before = {i: j["state"] for i, j in st.jobs.items()}
        model.retire(st, a.worker, now)
        lines = ["%s: retired (a worker started under this name exits; `fleet resume %s` undoes it)" % (a.worker, a.worker)]
        lines += ["  %s: %s -> %s%s" % (i, before[i], j["state"], (" (%s)" % j["reason"]) if j["reason"] else "") for i, j in st.jobs.items() if before[i] != j["state"]]
        return lines
    return _edit(a, "retire %s" % a.worker, change)


def cmd_gc(a):
    def change(st, now):
        return ["removed %d finished job(s) older than %s days" % (len(model.gc(st, a.days, now)), model._num(a.days))]
    rc = _edit(a, "gc", change)
    if a.squash:
        open_queue(a).squash()
        print("squashed the queue's history to one commit")
    return rc


# -------------------------------------------------------------------------------------------------- states

def _mb(n):
    return "-" if n is None else "%.1f MB" % (n / 1e6) if n < 1e9 else "%.2f GB" % (n / 1e9)


def cmd_store(a):
    spec = store_spec(a)
    blobs.open_store(spec).init()
    print("made %s a fleet blob store" % spec)
    return 0


def cmd_state(a):
    q = open_queue(a)
    now = time.time()
    if a.action == "list":
        st = q.read(model.State)
        busy = model.writers(st)
        for name, h in sorted(st.states.items()):
            warm = sorted(w["name"] for w in st.workers.values() if (w.get("warm") or {}).get(name) == (h["manifest"] or "")[:12] and model.seems_live(w, st.cfg, now))
            print("%-28s v%-4d %-10s %6s files  %-8s %s%s" % (name, h["version"], _mb(h.get("bytes")), h.get("files", "-"), model.ago(now - (h.get("updated") or now)) + " ago",
                                                             ("written by %s  " % busy[name]) if name in busy else "", ("warm on " + ", ".join(warm)) if warm else ""))
        if not st.states:
            print("no states yet (a job's --state NAME:PATH makes one; `fleet state put NAME DIR` imports a directory)")
        return 0
    if a.action == "gc":
        return _state_gc(a, q, blobs.open_store(store_spec(a)))
    if not a.name:
        raise QueueError("fleet state %s NAME ..." % a.action)
    if "@" in a.name and a.action != "get":
        raise QueueError("only `state get` takes NAME@VERSION")
    name = states.check_name(a.name.partition("@")[0])
    if a.action == "show":
        st = q.read(model.State)
        h = st.states.get(name)
        if not h:
            raise QueueError("no state %s" % name)
        print("%s: version %d, %s, %s files%s" % (name, h["version"], _mb(h.get("bytes")), h.get("files", "-"), ("; excludes " + " ".join(h["exclude"])) if h["exclude"] else ""))
        for e in h["history"]:
            print("  v%-4d %s  %-10s %6s files  %s%s" % (e["version"], time.strftime("%Y-%m-%d %H:%M", time.localtime(e["at"])), _mb(e.get("bytes")), e.get("files", "-"),
                                                       e.get("job") or "-", ("  (" + e["note"] + ")") if e.get("note") else ""))
        return 0
    if a.action == "set":
        def change(st, now):
            h = st.states.setdefault(name, model.new_head(name))
            if a.exclude is not None:
                h["exclude"] = sorted(set(p for p in a.exclude if p))
            if a.needs is not None:
                h["needs"] = sorted(set(_csv(a.needs)))
            if a.frozen or a.unfrozen:
                h["frozen"] = bool(a.frozen)
            return ["%s: excludes %s; needs %s%s" % (name, " ".join(h["exclude"]) or "(none)", " ".join(h["needs"]) or "(none)", "; frozen" if h["frozen"] else "")]
        return _edit(a, "state set %s" % name, change)
    if a.action == "rollback":
        def change(st, now):
            h = st.states.get(name)
            hit = [e for e in (h or {}).get("history", []) if e["version"] == a.version]
            if not hit:
                raise KeyError("state %s has no version %s in its history" % (name, a.version))
            if name in model.writers(st):
                raise ValueError("state %s is being written by %s: cancel that job first" % (name, model.writers(st)[name]))
            model.publish(st, None, name, hit[-1]["manifest"], hit[-1], now, note="rollback to version %d by %s" % (a.version, os.environ.get("FLEET_BY") or getpass.getuser()))
            return ["%s: version %d is the content of version %d again" % (name, h["version"], a.version)]
        return _edit(a, "state rollback %s" % name, change)
    store = blobs.open_store(store_spec(a))
    if a.action == "put":
        src = Path(a.dir).resolve()
        if not src.is_dir():
            raise QueueError("no directory %s" % src)
        st = q.read(model.State)
        exclude = sorted(set(a.exclude if a.exclude is not None else (st.states.get(name) or {}).get("exclude", [])))
        _may_put(st, name)
        saved = {}
        with tempfile.TemporaryDirectory(prefix="fleet-put-") as t:
            cache = states.Cache(name) if a.link else states.Cache(name, home=t)
            if a.link:
                cache.link_existing(src)
            for attempt in range(4):  # a gc that ran during the upload may have removed what was skipped as "already there": upload again
                saved["epoch"] = store.epoch()
                manifest, info = cache.snapshot(store, exclude=exclude, tree=src, log=print)
                if store.epoch() == saved["epoch"]:
                    break
            else:
                raise QueueError("the store kept being cleaned during the upload; try again")

        def change(st, now):
            _may_put(st, name)
            if store.epoch() != saved["epoch"]:
                raise QueueError("the store was cleaned while %s was being put; run the put again" % name)
            h = model.publish(st, None, name, manifest, info, now, note="put by %s" % (os.environ.get("FLEET_BY") or getpass.getuser()))
            h["exclude"] = exclude
            if a.needs is not None:
                h["needs"] = sorted(set(_csv(a.needs)))
            if a.frozen:
                h["frozen"] = True
            return ["%s: version %d, %s, %d files (%d uploaded)%s" % (name, h["version"], _mb(info["bytes"]), info["files"], info["uploaded"],
                                                                  "; %s is this machine's copy of it" % src if a.link else "")]
        return _edit(a, "state put %s" % name, change)
    if a.action == "get":
        st = q.read(model.State)
        h = st.states.get(name)
        if not h or not h["manifest"]:
            raise QueueError("no state %s" % name)
        manifest = h["manifest"]
        if "@" in a.name:
            hit = [e for e in h["history"] if str(e["version"]) == a.name.partition("@")[2]]
            if not hit:
                raise QueueError("state %s has no version %s in its history" % (name, a.name.partition("@")[2]))
            manifest = hit[-1]["manifest"]
        dst = Path(a.dir)
        if dst.exists() and (not dst.is_dir() or any(dst.iterdir())):
            raise QueueError("%s is not an empty directory" % dst)
        with tempfile.TemporaryDirectory(prefix="fleet-get-") as t:
            info = states.Cache(name, home=t)._materialise(store, manifest, dst, None, h["exclude"])
        print("%s: %d files, %s in %s" % (a.name, info["files"], _mb(info["bytes"]), dst))
        return 0
    if a.action == "verify":
        return _state_verify(a, q, store, name)
    raise QueueError("unknown state action %s" % a.action)


def _state_verify(a, q, store, name):
    """Downloads every blob of the current version and checks its hash. --repair: a blob that is missing or wrong is uploaded again from this
    machine's copy of the state, when that copy has the right content."""
    st = q.read(model.State)
    h = st.states.get(name)
    if not h or not h["manifest"]:
        raise QueueError("no state %s" % name)
    cache = states.Cache(name)
    idx = cache.load()
    tree = Path(idx["at"]) if idx.get("at") else cache.rw_tree()
    local = {e[2]: tree / rel for rel, e in idx["files"].items()}
    bad, fixed = [], []
    with tempfile.TemporaryDirectory(prefix="fleet-verify-") as t:
        want = states.read_manifest(store, h["manifest"], t)
        for rel, f in sorted(want["files"].items()):
            tmp = Path(t) / "blob"
            try:
                store.pull([(blobs.blob_key(f[1]), str(tmp))])
                ok = states.sha256_file(tmp) == f[1]
            except blobs.StoreUnavailable:
                raise
            except blobs.StoreError:
                ok = False
            if ok:
                continue
            src = local.get(f[1])
            if a.repair and src is not None and src.is_file() and states.sha256_file(src) == f[1]:
                store.push([(blobs.blob_key(f[1]), str(src))], force=True)
                fixed.append(rel)
            else:
                bad.append(rel)
    print("%s v%d: %d file(s) checked, %d repaired, %d bad%s" % (name, h["version"], len(want["files"]), len(fixed), len(bad),
                                                                 (" (first: %s; run with --repair on a machine that has this version)" % bad[0]) if bad else ""))
    return 1 if bad else 0


def _may_put(st, name):
    if name in model.writers(st):
        raise QueueError("state %s is being written by %s" % (name, model.writers(st)[name]))
    if (st.states.get(name) or {}).get("frozen"):
        raise QueueError("state %s is frozen: it takes no new versions (`fleet state set %s --unfrozen`)" % (name, name))
    if st.gc:
        raise QueueError("the blob store is being cleaned (`fleet state gc` by %s); try again when it is done" % st.gc.get("by"))


def _state_gc(a, q, store):
    """Deletes blobs that no kept version refers to. It runs alone: the first transaction needs no running job with states, cuts the histories (so no
    job can ask for a version about to go) and sets a flag that keeps state jobs and `state put` from starting; then blobs older than --days that no
    kept version refers to are deleted; then the flag is cleared. `--unlock` clears the flag of a gc that died."""
    who = "%s@%s" % (os.environ.get("FLEET_BY") or getpass.getuser(), time.strftime("%H:%M"))
    if a.keep < 1:
        raise QueueError("--keep is at least 1")

    def unlock(root):
        st = model.State(root)
        st.gc = None
        st.save()
    if a.unlock:
        q.txn(unlock, "state gc: unlock")
        print("gc flag cleared")
        return 0

    def begin(root):
        st = model.State(root)
        busy = sorted(j["id"] for j in st.jobs.values() if j["state"] == "running" and j["states"])
        if busy:
            raise QueueError("jobs with states are running (%s): gc runs when none is" % ", ".join(busy[:3]))
        if st.gc:
            raise QueueError("a gc is already running (%s); if it died: fleet state gc --unlock" % st.gc.get("by"))
        for h in st.states.values():
            h["history"] = h["history"][-a.keep:]
        st.gc = {"by": who, "at": int(time.time())}
        st.save()
    if a.dry_run:
        return _gc_sweep(a, q, store)
    q.txn(begin, "state gc: begin, keep %d versions" % a.keep)
    try:
        store.new_epoch()  # every machine forgets what it believed to be in the store, and checks again
        return _gc_sweep(a, q, store)
    finally:
        q.txn(unlock, "state gc: end")


def _gc_sweep(a, q, store):
    st = q.read(model.State)
    keep = {e["manifest"] for h in st.states.values() for e in h["history"][-a.keep:]} | {h["manifest"] for h in st.states.values() if h["manifest"]}
    keep |= {m for j in st.jobs.values() if j["state"] not in model.TERMINAL for m in j["state_in"].values() if m}
    live = set(keep)
    with tempfile.TemporaryDirectory(prefix="fleet-gc-") as t:
        for m in sorted(keep):
            # a kept manifest that cannot be read stops the gc: without it nobody knows which blobs it needs
            live |= {f[1] for f in states.read_manifest(store, m, t)["files"].values()}
    cutoff = time.time() - a.days * 86400
    old = [(k, size) for k, mtime, size in store.list() if k.rsplit("/", 1)[-1] not in live and mtime < cutoff]
    if not a.dry_run:
        store.delete([k for k, _ in old])
    print("%s %d blob(s), %s; %d version(s) of %d state(s) kept" % ("would delete" if a.dry_run else "deleted", len(old), _mb(sum(s for _, s in old)), len(keep), len(st.states)))
    return 0


def cmd_selftest(a):
    from . import selftest
    return selftest.main()


def cmd_worker(a):
    if a.action == "config":
        print(json.dumps(workermod.default_config(a.name), indent=1))
        return 0
    cfg = workermod.load_config(a.config)
    if a.action == "stop":
        workermod.request_stop(cfg["name"], "now" if a.now else "leave" if a.leave else "drain")
        print("asked worker %s to %s" % (cfg["name"], "stop its jobs and exit" if a.now else "exit and leave its jobs running" if a.leave else "finish its jobs and exit"))
        return 0
    return workermod.Worker(cfg, queue_spec(a.queue, cfg)).run()


# -------------------------------------------------------------------------------------------------- parser

def parser():
    p = argparse.ArgumentParser(prog="fleet", description="One job queue for all machines: agents submit, workers run. Guide: README.md")
    p.add_argument("--store", help="the blob store for states as this machine reaches it: dir:PATH or rclone:REMOTE:PATH (default: FLEET_STORE, the config file)")
    p.add_argument("--queue", help="the queue's git URL[#branch] (default: FLEET_QUEUE, ~/.fleet/config.json, else origin#%s)" % DEFAULT_BRANCH)
    sub = p.add_subparsers(dest="command", required=True)

    def add(name, fn, help):
        sp = sub.add_parser(name, help=help)
        sp.set_defaults(fn=fn)
        return sp

    add("init", cmd_init, "create the queue branch (once)").add_argument("--store", dest="init_store", metavar="SPEC", help="the blob store every machine uses unless it says otherwise")
    def job_options(s):
        s.add_argument("--name")
        s.add_argument("--ref", help="run in a fresh checkout of this commit or branch (must be pushed)")
        s.add_argument("--follow", metavar="BRANCH", help="run in a fresh checkout of this branch's head at the moment the job starts (work that commits and pushes)")
        s.add_argument("--repo", metavar="URL", help="the repository of --ref / --follow (default: the origin of the clone this is run in)")
        s.add_argument("--no-ref-check", action="store_true", help="do not test that the commit is on a remote branch")
        s.add_argument("--dir", help="run in the existing directory the worker maps to this name")
        s.add_argument("--cwd", help="subdirectory of the checkout or dir")
        s.add_argument("--cpu", default="1", metavar="N[-M]", help="CPUs: exactly N, or between N and M, as many as the machine has free ({cpu} and $FLEET_CPU carry the number)")
        s.add_argument("--ram", type=float, default=1, help="GB")
        s.add_argument("--gpu", type=int, default=0)
        s.add_argument("--needs", help="labels the worker must have, comma-separated (os:linux, gpu:cuda, has:codex, ...)")
        s.add_argument("--priority", type=int, default=0)
        s.add_argument("--after", help="job ids that must be done first, comma-separated")
        s.add_argument("--env", action="append", metavar="K=V", help="{cpu} in V becomes the job's CPU count")
        s.add_argument("--check", help="a command that must also exit 0 after CMD for the job to count as done")
        s.add_argument("--lease", action="store_true", help="run under the autoresearch machine lease")
        s.add_argument("--timeout", type=float, metavar="MIN")
        s.add_argument("--attempts", type=int, default=2, help="starts allowed when a worker or machine is lost (default 2)")
        s.add_argument("--stop-file", help="file to create for a clean stop, relative to the checkout or dir (a run's STOP)")
        s.add_argument("--stop-grace", type=int, default=30, metavar="S")
        s.add_argument("--movable", action="store_true", help="another machine may rerun it when its worker is lost (default for --ref jobs)")
        s.add_argument("--pinned", action="store_true", help="it stays with the worker that first ran it (default for --dir jobs)")
        s.add_argument("--state", action="append", metavar="NAME[:PATH]", help="a state the job works on: put at PATH before it, saved as a new version after (one writer at a time)")
        s.add_argument("--new-state", action="append", metavar="NAME[:PATH]", help="like --state, and the job may start a state that does not exist yet")
        s.add_argument("--use", action="append", metavar="NAME[@VERSION][:PATH][#PATTERN,...]", help="a state the job only reads (#PATTERN: just those files)")

    s = add("submit", cmd_submit, "queue a job: fleet submit [options] -- CMD ARGS...   (one quoted argument = a shell command line)")
    job_options(s)
    s.add_argument("--wait", action="store_true", help="wait for the job and exit with its result")
    s = add("work", cmd_work, "standing works the fleet keeps running, chunk after chunk, on whatever is idle: add NAME [job options] -- CMD, list, show, pause, resume, remove")
    s.add_argument("action", choices=("add", "list", "show", "pause", "resume", "remove"))
    s.add_argument("work", nargs="?")
    job_options(s)
    s.add_argument("--parallel", type=int, default=1, help="add: how many of its jobs may be queued or running at once (1 for work on a state)")
    s.add_argument("--max-jobs", type=int, help="add: finished after this many jobs")
    s.add_argument("--max-failures", type=int, default=2, help="add: paused after this many failed jobs in a row (default 2)")
    s.add_argument("--until", metavar="CMD", help="add: run after every job that succeeded, in its directory; exit 0 = the work is finished")
    s.add_argument("--retry-after", type=float, default=1800, metavar="S", help="add: how long the work waits after a job that exits 75 (\"not now: a usage limit, an outage\"); such a job is not a failure")
    s.add_argument("--gap", type=float, default=60, metavar="S", help="add: at least this many seconds between the starts of its jobs (default 60: a brake for jobs that end at once)")
    s = add("config", cmd_config, "the queue's settings for every machine: `fleet config` shows them, `fleet config KEY VALUE` sets one (store, stale_s, cold_wait_s, ...)")
    s.add_argument("key", nargs="?")
    s.add_argument("value", nargs="?")
    s = add("status", cmd_status, "workers and the queue, with why each queued job waits")
    s.add_argument("--json", action="store_true")
    s = add("list", cmd_list, "jobs")
    s.add_argument("--state", choices=("queued", "running", "done", "failed", "canceled"))
    s.add_argument("--all", action="store_true")
    s.add_argument("--json", action="store_true")
    add("show", cmd_show, "one job's record").add_argument("id")
    s = add("log", cmd_log, "the end of a job's output (the whole log with --full on the machine that ran it)")
    s.add_argument("id")
    s.add_argument("--full", action="store_true")
    s = add("wait", cmd_wait, "wait for jobs; exit 0 done, 1 failed, 2 canceled, 75 timeout (69: the queue could not be reached at all)")
    s.add_argument("ids", nargs="+")
    s.add_argument("--timeout", type=float, metavar="MIN")
    s.add_argument("--log", action="store_true", help="print the output of jobs that succeeded too")
    add("cancel", cmd_cancel, "cancel queued or running jobs").add_argument("ids", nargs="+")
    s = add("retry", cmd_retry, "queue a finished job again (and the jobs that failed because of it)")
    s.add_argument("id")
    s.add_argument("--unpin", action="store_true", help="let another worker take a job that was pinned")
    add("workers", cmd_workers, "workers with their labels")
    add("drain", cmd_drain, "give a worker no new jobs").add_argument("worker")
    add("resume", cmd_resume, "undo drain or retire").add_argument("worker")
    add("retire", cmd_retire, "a machine leaves for good: requeue its movable jobs, fail its pinned ones").add_argument("worker")
    s = add("gc", cmd_gc, "remove old finished jobs")
    s.add_argument("--days", type=float, default=14)
    s.add_argument("--squash", action="store_true", help="also replace the queue's git history by one commit")
    s = add("store", cmd_store, "`fleet store init`: make the configured folder or rclone remote a blob store (once)")
    s.add_argument("action", choices=("init",))
    s = add("state", cmd_state, "the named states jobs work on: list, show NAME, put NAME DIR, get NAME[@V] DIR, set NAME --exclude, rollback NAME V, gc")
    s.add_argument("action", choices=("list", "show", "put", "get", "set", "rollback", "verify", "gc"))
    s.add_argument("--repair", action="store_true", help="verify: upload missing or damaged content again from this machine's copy")
    s.add_argument("name", nargs="?")
    s.add_argument("dir", nargs="?", help="put: the directory to import; get: where to; rollback: the version")
    s.add_argument("--link", action="store_true", help="put: the directory becomes this machine's copy of the state, in place")
    s.add_argument("--exclude", action="append", metavar="PATTERN", help="put, set: paths never stored (rollouts/*, *.lock, pilot.pid)")
    s.add_argument("--needs", help="put, set: labels a machine must have to work on this state (gpu:cuda,os:windows)")
    s.add_argument("--frozen", action="store_true", help="put, set: the state takes no more versions (a game version)")
    s.add_argument("--unfrozen", action="store_true")
    s.add_argument("--unlock", action="store_true", help="gc: clear the flag of a gc that died")
    s.add_argument("--keep", type=int, default=3, help="gc: versions kept per state")
    s.add_argument("--days", type=float, default=2, help="gc: never delete a blob newer than this")
    s.add_argument("--dry-run", action="store_true")
    add("selftest", cmd_selftest, "check the OS-dependent parts on this machine (locks, the runner, process-tree stop, memory readings)")
    s = add("worker", cmd_worker, "run, stop or configure this machine's worker")
    s.add_argument("action", choices=("run", "stop", "config"))
    s.add_argument("--config", help="default ~/.fleet/worker.json")
    s.add_argument("--name", help="with config: the worker's name")
    s.add_argument("--now", action="store_true", help="with stop: stop the jobs and hand them back to the queue")
    s.add_argument("--leave", action="store_true", help="with stop: exit at once, jobs keep running and are adopted by the next start")
    return p


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    cmd = None
    if "--" in argv:  # everything after the first `--` is the job's command, untouched; options never follow it
        i = argv.index("--")
        argv, cmd = argv[:i], argv[i + 1:]
    a = parser().parse_args(argv)
    a.cmd = cmd
    if a.command == "state" and a.action == "rollback":
        if not (a.dir or "").isdigit():
            print("fleet: state rollback NAME VERSION", file=sys.stderr)
            return EX_USAGE
        a.version = int(a.dir)
    if a.command == "state" and a.action in ("put", "get") and not a.dir:
        print("fleet: state %s NAME DIR" % a.action, file=sys.stderr)
        return EX_USAGE
    if cmd is not None and not (a.command == "submit" or (a.command == "work" and a.action == "add")):
        print("fleet: only `submit` and `work add` take a command after `--`", file=sys.stderr)
        return EX_USAGE
    try:
        return a.fn(a) or 0
    except BrokenPipeError:  # `fleet status | head`: the reader left
        try:
            sys.stdout.close()
        except OSError:
            pass
        return 0
    except model.BadJob as e:
        print("fleet: bad job: %s" % e, file=sys.stderr)
        return EX_USAGE
    except KeyError as e:
        print("fleet: %s" % e.args[0], file=sys.stderr)
        return EX_USAGE
    except QueueUnreachable as e:
        print("fleet: queue unreachable: %s" % e, file=sys.stderr)
        return EX_UNAVAILABLE
    except blobs.StoreUnavailable as e:
        print("fleet: blob store unavailable: %s" % e, file=sys.stderr)
        return EX_UNAVAILABLE
    except (blobs.StoreError, states.StateError) as e:
        print("fleet: %s" % e, file=sys.stderr)
        return EX_USAGE
    except QueueError as e:
        print("fleet: %s" % e, file=sys.stderr)
        return EX_USAGE


if __name__ == "__main__":
    sys.exit(main())
