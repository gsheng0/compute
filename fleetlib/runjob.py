"""The runner: one detached process per job. The worker starts it and then only reads the job's folder, so a worker can be restarted without touching jobs.

    python runjob.py JOBDIR

JOBDIR/run.json (written by the worker): {"argv": [...], "cwd": "...", "env": {...}, "check": [...]|null, "timeout_s": N|null,
                                          "stop_file": "abs path"|null, "stop_grace_s": N}
The runner writes:
    log.txt      the command's stdout and stderr (and the check's)
    runner.lock  an OS lock held while the runner lives: the worker tests it to know the runner is alive (no clocks, no pids)
    exit.json    {"code": N, "reason": null|"timeout"|"stopped"|"check failed (exit N)"|"cannot start: ...", "ended": epoch}, written last, atomically
The worker asks for a stop by creating JOBDIR/stop. A stop and a timeout end the job the same way: the runner creates the job's stop_file (a clean stop
the job understands) and waits stop_grace_s, then ends the process tree; without a stop_file it asks the tree to end and kills it after stop_grace_s.

A runner that is terminated itself (TERM, a shutdown) ends the job's tree and writes no exit.json: the worker then reports the job lost, and a job with
attempts left is queued again (a training run resumes after a reboot).
"""
from __future__ import annotations

import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

if __package__:
    from . import blobs, states, sysinfo
    from .store import try_lock
else:  # run as a script by the worker
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from fleetlib import blobs, states, sysinfo
    from fleetlib.store import try_lock

CHECK_TIMEOUT_S = 900
STORE_RETRY_S = 30


class StateSet:
    """The states of one job on this machine (docs/state.md section 3): fetch them before the job, save the writable ones when it has
    ended. The runner only moves content; the worker publishes the manifests it reports (state_out.json) as versions in the queue."""

    def __init__(self, jobdir, spec, say):
        self.jobdir, self.say = jobdir, say
        self.entries = spec.get("states") or []
        self.store = blobs.open_store(spec.get("store")) if self.entries else None
        self.caches = {e["name"]: states.Cache(e["name"], home=spec.get("state_home")) for e in self.entries}
        self.trees = {}
        self.placed = []
        self.held = []  # OS locks: one runner at a time works on a state's writable copy on this machine

    def prepare(self, env):
        for e in self.entries:
            cache = self.caches[e["name"]]
            if e["mode"] == "rw":
                cache.dir.mkdir(parents=True, exist_ok=True)
                lock = try_lock(cache.dir / "writer.lock")
                if lock is None:  # an earlier job's runner (one that lost its claim, say) is still finishing with this copy
                    raise StateBusy("another job's runner on this machine is still using state %s" % e["name"])
                self.held.append(lock)
                tree, note = cache.prepare_rw(self.store, e.get("manifest"), mount=e.get("mount"), exclude=e.get("exclude") or (),
                                              published=e.get("published") or (), log=self.say, version=e.get("version"))
                self.placed.append(e["name"])
            else:
                tree, note = cache.prepare_ro(self.store, e["manifest"], exclude=e.get("exclude") or (), only=e.get("only"))
                if e.get("mount"):
                    states.link_at(e["mount"], tree)
            self.trees[e["name"]] = tree
            env["FLEET_STATE_" + re.sub(r"[^A-Za-z0-9]", "_", e["name"]).upper()] = str(tree)
            self.say("state %s (%s): %s%s" % (e["name"], "read-write" if e["mode"] == "rw" else "read-only", note, (" at " + e["mount"]) if e.get("mount") else ""))

    def save(self):
        """Snapshots every writable state and reports the manifests. Raises StoreUnavailable / StateError."""
        out = {}
        for e in self.entries:
            if e["mode"] == "rw":
                manifest, info = self.caches[e["name"]].snapshot(self.store, exclude=e.get("exclude") or (), tree=self.trees[e["name"]], log=self.say)
                out[e["name"]] = {"manifest": manifest, "files": info["files"], "bytes": info["bytes"], "at": int(time.time())}
                self.say("state %s saved: %d file(s), %.1f MB, %d uploaded" % (e["name"], info["files"], info["bytes"] / 1e6, info["uploaded"]))
        tmp = self.jobdir / "state_out.json.tmp"
        tmp.write_text(json.dumps({"seq": 1, "states": out}))
        os.replace(tmp, self.jobdir / "state_out.json")

    def finish(self, stop_requested):
        """Saves what the job left, then gives the trees back to the cache. While the store is away the runner keeps trying, so the job stays
        'running' and nobody starts from a stale version; it gives up only when a stop was asked for. Returns None, or why the state is not saved
        (it is then in this machine's cache, ahead of the store)."""
        problem = None
        if any(e["mode"] == "rw" for e in self.entries):
            tries = 0
            while True:
                tries += 1
                try:
                    self.save()
                    break
                except blobs.StoreUnavailable as e:
                    if tries == 1:
                        self.say("the store is not reachable, the state is not saved yet (retrying every %d s): %s" % (STORE_RETRY_S, e))
                    if stop_requested() and tries >= 3:
                        problem = "state not saved (it is in this machine's cache): %s" % e
                        break
                    time.sleep(STORE_RETRY_S if tries > 1 else 2)
                except (blobs.StoreError, states.StateError, OSError) as e:
                    if tries >= 3:
                        problem = "state not saved (it is in this machine's cache): %s" % e
                        break
                    time.sleep(2)
        self.release()
        return problem

    def release(self):
        for name in self.placed:
            try:
                self.caches[name].release_rw(self.trees.get(name), log=self.say)
            except Exception as e:  # it stays where the job had it; the next job on this state brings it back
                self.say("state %s stays at %s for now: %s" % (name, self.trees.get(name), e))
        self.placed = []
        for lock in self.held:
            lock.close()
        self.held = []


class StateBusy(Exception):
    pass


def _write_exit(jobdir, code, reason, until=False):
    tmp = jobdir / "exit.json.tmp"
    tmp.write_text(json.dumps({"code": code, "reason": reason, "ended": int(time.time()), "until": bool(until)}))
    os.replace(tmp, jobdir / "exit.json")


def _touch(p):
    try:
        with open(p, "a"):
            os.utime(p, None)
    except OSError:
        pass


def main(argv=None):
    jobdir = Path((argv or sys.argv[1:])[0]).resolve()
    lock = None
    for _ in range(100):  # the worker may be testing the lock at this instant
        lock = try_lock(jobdir / "runner.lock")
        if lock is not None:
            break
        time.sleep(0.1)
    if lock is None:
        return 3  # another runner owns this folder
    spec = json.loads((jobdir / "run.json").read_text())
    (jobdir / "runner.pid").write_text(str(os.getpid()))
    sysinfo.become_subreaper()
    env = dict(os.environ)
    env.update(spec.get("env") or {})
    cwd = spec["cwd"]
    terminated = []
    if not sysinfo.WINDOWS:
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
    for s in (signal.SIGTERM, signal.SIGINT):
        signal.signal(s, lambda *_: terminated.append(1))

    try:
        log = open(jobdir / "log.txt", "ab", buffering=0)
    except OSError as e:
        _write_exit(jobdir, 1, "cannot open the job's log: %s" % e)
        return 1

    def say(text):
        try:
            log.write(("fleet: %s\n" % text).encode())
        except OSError:
            pass  # a full disk must not stop the runner from stopping the job

    def run(args, timeout_s, stoppable):
        """-> (exit code, reason). reason: None, "timeout", "stopped", "terminated" or "cannot start: ..."."""
        try:
            proc = sysinfo.popen_group(args, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
        except OSError as e:
            say("cannot start %r in %s: %s" % (args if isinstance(args, str) else args[0], cwd, e))
            return 127, "cannot start: %s" % e
        try:
            t0 = time.monotonic()
            ending, kill_at = None, None  # why the job is being stopped ("stopped" on request, "timeout"), and when a clean stop runs out
            grace = float(spec.get("stop_grace_s") or 0)
            while True:
                try:
                    return proc.wait(timeout=0.5), ending
                except subprocess.TimeoutExpired:
                    pass
                now = time.monotonic()
                if terminated:
                    sysinfo.stop_tree(proc, grace=10)
                    return proc.wait(), "terminated"
                if ending is None:
                    if timeout_s and now - t0 > timeout_s:
                        ending = "timeout"
                    elif stoppable and (jobdir / "stop").exists():
                        ending = "stopped"
                    if ending:
                        say("%s, stopping the job" % ("stop requested" if ending == "stopped" else "timeout"))
                        if stoppable and spec.get("stop_file"):
                            _touch(spec["stop_file"])  # the clean stop the job understands; the hard one follows after the grace period
                            kill_at = now + grace
                        else:
                            sysinfo.stop_tree(proc, grace=max(grace, 1.0))
                            return proc.wait(), ending
                elif now >= kill_at:
                    sysinfo.stop_tree(proc)
                    return proc.wait(), ending
        except BaseException:
            sysinfo.stop_tree(proc, grace=5)  # never leave the job running without its runner
            raise

    sset = None
    until = False
    try:
        sset = StateSet(jobdir, spec, say)
        sset.prepare(env)
    except StateBusy as e:  # not the job's fault either: handed back, and tried again shortly
        say(str(e))
        sset and sset.release()
        log.close()
        _write_exit(jobdir, 1, "state busy: %s" % e)
        return 0
    except blobs.StoreUnavailable as e:  # not the job's fault: the worker hands it back
        say("cannot fetch the job's states: %s" % e)
        sset and sset.release()
        log.close()
        _write_exit(jobdir, 1, "state unavailable: %s" % str(e)[:300])
        return 0
    except Exception as e:
        say("cannot prepare the job's states: %s" % e)
        sset and sset.release()
        log.close()
        _write_exit(jobdir, 1, "cannot prepare state: %s" % str(e)[:300])
        return 0
    try:
        code, reason = run(spec["argv"], spec.get("timeout_s"), True)
        if reason == "terminated":
            return 143
        if code == 0 and reason is None and spec.get("check"):
            say("running the check")
            ccode, creason = run(spec["check"], CHECK_TIMEOUT_S, False)
            if creason == "terminated":
                return 143
            if ccode != 0 or creason:
                code, reason = (ccode or 1), "check failed (%s)" % (creason or "exit %s" % ccode)
        if code == 0 and reason is None and spec.get("until"):  # a standing work asks after every chunk: is the work finished?
            ucode, ureason = run(spec["until"], CHECK_TIMEOUT_S, False)
            if ureason == "terminated":
                return 143
            if ureason or ucode in (126, 127):  # the question could not be asked: that is a failure, not "not finished" for ever
                code, reason = 1, "the work's `until` command failed (%s)" % (ureason or "exit %s" % ucode)
            else:
                until = ucode == 0
                say("the work is %s" % ("finished" if until else "not finished yet"))
    except Exception as e:  # the job's tree was stopped above; say why, so the job fails instead of being rerun as lost
        code, reason = 1, "runner error: %s: %s" % (type(e).__name__, e)
    try:  # whatever way the job ended, what it left is saved
        unsaved = sset.finish(lambda: (jobdir / "stop").exists() or bool(terminated))
        if unsaved:
            say(unsaved)
            if code == 0 and not reason:
                code, reason = 1, unsaved
    except Exception as e:
        say("state not saved: %s" % e)
        if code == 0 and not reason:
            code, reason = 1, "state not saved: %s" % e
    try:
        log.close()
    except OSError:
        pass
    _write_exit(jobdir, code, reason, until)
    return 0


if __name__ == "__main__":
    sys.exit(main())
