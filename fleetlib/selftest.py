"""`fleet selftest`: checks, on this machine, the parts that depend on the operating system: memory readings, OS locks, the runner (exit codes, the
check, timeout, clean stop through a stop file, the kill of a whole process tree) and a queue round trip on a temporary repository. Run it once on every
new kind of machine (the Windows and macOS code paths were written without one to test on). The unit tests use the same functions."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from . import blobs, states, sysinfo
from .store import Queue, _git, read_json, try_lock

RUNJOB = Path(__file__).resolve().parent / "runjob.py"
PY = sys.executable

WAIT_FOR_STOP = "import os,time\nwhile not os.path.exists('STOP'): time.sleep(0.1)\nprint('clean stop')"
# A parent that starts a child in a session/group of its own (as bench.py does with its arena JVMs), then waits.
TREE = ("import subprocess,sys,time,os\n"
        "kw={'creationflags':subprocess.CREATE_NEW_PROCESS_GROUP} if os.name=='nt' else {'start_new_session':True}\n"
        "c=subprocess.Popen([sys.executable,'-c','import time;time.sleep(300)'],**kw)\n"
        "open('child.pid','w').write(str(c.pid))\ntime.sleep(300)")


def pid_alive(pid):
    if sysinfo.WINDOWS:
        out = subprocess.run(["tasklist", "/FI", "PID eq %d" % pid, "/NH"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL).stdout.decode("utf-8", "replace")
        return str(pid) in out
    return sysinfo._alive(pid)


def start_runner(jobdir, argv, cwd=None, **spec):
    jobdir = Path(jobdir)
    jobdir.mkdir(parents=True, exist_ok=True)
    cwd = Path(cwd or jobdir / "work")
    cwd.mkdir(parents=True, exist_ok=True)
    run = {"argv": argv, "cwd": str(cwd), "env": {}, "check": None, "timeout_s": None, "stop_file": None, "stop_grace_s": 1}
    run.update(spec)
    (jobdir / "run.json").write_text(json.dumps(run))
    with open(jobdir / "runner.log", "ab") as rl:
        return sysinfo.popen_detached([PY, str(RUNJOB), str(jobdir)], cwd=str(jobdir), stdin=subprocess.DEVNULL, stdout=rl, stderr=subprocess.STDOUT)


def run_runner(jobdir, argv, stop_after=None, wait=90, **spec):
    """Runs one job under a runner; returns (exit.json or None, the log text)."""
    jobdir = Path(jobdir)
    p = start_runner(jobdir, argv, **spec)
    if stop_after is not None:
        time.sleep(stop_after)
        (jobdir / "stop").write_text("stop")
    p.wait(timeout=wait)
    log = (jobdir / "log.txt").read_text(errors="replace") if (jobdir / "log.txt").exists() else ""
    return read_json(jobdir / "exit.json"), log


def _wait_for(path, seconds=20):
    t0 = time.monotonic()
    while not Path(path).exists() and time.monotonic() - t0 < seconds:
        time.sleep(0.1)
    return Path(path).exists()


# Each check returns None when it passes, or a string saying what was wrong.

def check_memory(tmp):
    total, free = sysinfo.mem_total_gb(), sysinfo.mem_free_gb()
    if not total or free is None or not (0 < free <= total):
        return "total %r GB, free %r GB" % (total, free)
    print("      %d CPUs, %.1f GB RAM, %.1f GB free" % (sysinfo.cpu_count(), total, free))


def check_lock(tmp):
    path = tmp / "a.lock"
    held = try_lock(path)
    code = "import sys; sys.path.insert(0, %r); from fleetlib.store import try_lock; sys.exit(0 if try_lock(%r) is None else 1)" % (str(RUNJOB.parent.parent), str(path))
    if subprocess.call([PY, "-c", code]) != 0:
        return "a second process took a lock that is held"
    held.close()
    if subprocess.call([PY, "-c", code]) != 1:
        return "the lock was not released when its file was closed"


def check_exit_codes(tmp):
    ex, log = run_runner(tmp / "ok", [PY, "-c", "print('hello')"])
    if not ex or ex["code"] != 0 or ex["reason"] or "hello" not in log:
        return "exit 0 job: %r, log %r" % (ex, log)
    ex, log = run_runner(tmp / "bad", [PY, "-c", "import sys; sys.exit(3)"])
    if not ex or ex["code"] != 3:
        return "exit 3 job: %r" % (ex,)
    ex, log = run_runner(tmp / "nocmd", [str(tmp / "no-such-program")])
    if not ex or ex["code"] == 0 or "cannot start" not in str(ex["reason"]):
        return "missing program: %r" % (ex,)


def check_check(tmp):
    ex, log = run_runner(tmp / "c1", [PY, "-c", "print('ran')"], check=[PY, "-c", "import sys; sys.exit(2)"])
    if not ex or ex["code"] == 0 or "check failed" not in str(ex["reason"]):
        return "a failing check: %r" % (ex,)
    ex, log = run_runner(tmp / "c2", [PY, "-c", "print('ran')"], check=[PY, "-c", "print('checked')"])
    if not ex or ex["code"] != 0 or ex["reason"] or "checked" not in log:
        return "a passing check: %r" % (ex,)


def check_timeout(tmp):
    t0 = time.monotonic()
    ex, log = run_runner(tmp / "t", [PY, "-c", "import time; time.sleep(120)"], timeout_s=1)
    if not ex or ex["reason"] != "timeout" or time.monotonic() - t0 > 60:
        return "timeout: %r after %.0f s" % (ex, time.monotonic() - t0)


def check_clean_stop(tmp):
    work = tmp / "s" / "work"
    ex, log = run_runner(tmp / "s", [PY, "-c", WAIT_FOR_STOP], stop_after=1.5, stop_file=str(work / "STOP"), stop_grace_s=20)
    if not ex or ex["reason"] != "stopped" or ex["code"] != 0 or "clean stop" not in log:
        return "stop file: %r, log %r" % (ex, log)


def check_tree_kill(tmp):
    d = tmp / "k"
    p = start_runner(d, [PY, "-c", TREE])
    if not _wait_for(d / "work" / "child.pid"):
        return "the job did not start"
    time.sleep(0.3)
    child = int((d / "work" / "child.pid").read_text())
    if try_lock(d / "runner.lock") is not None:
        return "the runner's lock could be taken while it runs"
    (d / "stop").write_text("stop")
    p.wait(timeout=90)
    time.sleep(0.5)
    ex = read_json(d / "exit.json")
    if not ex or ex["reason"] != "stopped":
        return "hard stop: %r" % (ex,)
    if pid_alive(child):
        return "a descendant in its own session/group survived the stop (pid %d)" % child
    held = try_lock(d / "runner.lock")
    if held is None:
        return "the runner's lock is still held after it exited"
    held.close()


def check_queue(tmp):
    remote = tmp / "q.git"
    _git(["init", "-q", "--bare", str(remote)])
    a, b = Queue(str(remote), "fleet-queue", tmp / "a"), Queue(str(remote), "fleet-queue", tmp / "b")
    a.init()

    def write(name):
        def fn(root):
            (root / "jobs" / name).write_text("x\n")
        return fn
    a.txn(write("one"), "one")
    b.txn(write("two"), "two")
    names = a.read(lambda root: sorted(p.name for p in (root / "jobs").iterdir()))
    if names != [".keep", "one", "two"]:
        return "two writers: %r" % (names,)


def check_states(tmp):
    """A state saved on one 'machine' and continued on another: the move of the tree to a job's path and back, the read-only link (on Windows a
    junction), modification times, the executable bit."""
    store = blobs.open_store("dir:%s" % (tmp / "store"))
    store.init()
    a, b = states.Cache("selftest/x", home=tmp / "a"), states.Cache("selftest/x", home=tmp / "b")
    job = tmp / "job a" / "runs" / "x"                      # (a space in the path, as on Windows)
    tree, _ = a.prepare_rw(store, None, mount=job)
    if tree != job or states.is_link(job) or not job.is_dir():
        return "the writable state is not a real directory at the job's path"
    (job / "sub").mkdir()
    (job / "sub" / "ckpt.bin").write_bytes(os.urandom(100000))
    (job / "note.txt").write_text("v1")
    (job / "pilot.pid").write_text("1")
    m1, info = a.snapshot(store, tree=job)
    a.release_rw(job)
    if job.exists() or info["files"] != 2:
        return "after the save the tree did not go back to the cache (%s), or the pid file was stored (%s files)" % (job.exists(), info["files"])
    job_b = tmp / "job b" / "runs" / "x"
    tree, note = b.prepare_rw(store, m1, mount=job_b, published=[m1])
    if (job_b / "note.txt").read_text() != "v1" or (job_b / "sub" / "ckpt.bin").stat().st_size != 100000 or (job_b / "pilot.pid").exists():
        return "the other machine did not get the state: %s" % note
    (job_b / "note.txt").write_text("v2")
    m2, _ = b.snapshot(store, tree=job_b)
    b.release_rw(job_b)
    ro, _ = a.prepare_ro(store, m1)
    link = tmp / "job c" / "seen"
    states.link_at(link, ro)
    if (link / "note.txt").read_text() != "v1" or not states.is_link(link):
        return "the read-only link does not show version 1"
    states.link_at(link, a.prepare_ro(store, m2)[0])
    if (link / "note.txt").read_text() != "v2" or (ro / "note.txt").read_text() != "v1":
        return "re-pointing the read-only link went wrong"
    tree, note = a.prepare_rw(store, m2, mount=job, published=[m1, m2])
    if (job / "note.txt").read_text() != "v2" or "fetched 1" not in note:
        return "back on the first machine: %s" % note


CHECKS = [("memory and CPU readings", check_memory), ("OS locks", check_lock), ("runner: exit codes", check_exit_codes), ("runner: check command", check_check),
          ("runner: timeout", check_timeout), ("runner: clean stop through a stop file", check_clean_stop),
          ("runner: stop kills the whole process tree", check_tree_kill), ("queue: two writers on a temporary repository", check_queue),
          ("states: save, continue on another machine, real directory and read-only link", check_states)]


def main():
    failed = 0
    print("fleet selftest on %s (%s)" % (sys.platform, ", ".join(sysinfo.auto_labels())))
    for name, fn in CHECKS:
        with tempfile.TemporaryDirectory(prefix="fleet-selftest-", ignore_cleanup_errors=True) as tmp:
            try:
                problem = fn(Path(tmp))
            except Exception as e:  # a crash is a failed check
                problem = "%s: %s" % (type(e).__name__, e)
        print("%s  %s%s" % ("FAIL" if problem else "ok  ", name, (": " + problem) if problem else ""), flush=True)
        failed += bool(problem)
    print("selftest: %s" % ("%d check(s) FAILED" % failed if failed else "all checks passed"))
    return 1 if failed else 0
