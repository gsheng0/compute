"""The queue as a git branch: every change is one transaction (fetch, reset to the remote head, edit files, commit, push; start again when the push lost a race).

The local clone holds no state of its own: it is reset to the remote head at the start of every transaction, so a lost race, a crash in the middle or a
history rewrite on the remote (`gc --squash`) all end the same way, with the next transaction starting from what the remote has. A clone that git can no
longer use (a stale index.lock after a kill) is deleted and made again.
"""
from __future__ import annotations

import json
import os
import random
import shutil
import stat
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path

GIT_TIMEOUT = 120
DEFAULT_BRANCH = "fleet-queue"
DEFAULTS = {"version": 1, "beat_s": 120, "stale_s": 900, "cold_wait_s": 90, "writer_stale_s": 3600}
WINDOWS = os.name == "nt"
# Set on every git call, so nothing depends on the clone's config surviving a crash or on the user's global config.
GIT_CONFIG = ["-c", "user.name=fleet", "-c", "user.email=fleet@localhost", "-c", "core.autocrlf=false", "-c", "commit.gpgsign=false",
              "-c", "core.hooksPath=" + os.devnull, "-c", "gc.auto=200", "-c", "advice.detachedHead=false"]
# A caller inside a git hook or a linked worktree exports these; with them git would act on the caller's repository instead of the clone in cwd.
GIT_ENV_DROP = ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR", "GIT_OBJECT_DIRECTORY", "GIT_PREFIX", "GIT_NAMESPACE",
                "GIT_ALTERNATE_OBJECT_DIRECTORIES")


class QueueError(Exception):
    """The queue cannot be used as asked (not initialised, bad remote, no push rights)."""


class QueueUnreachable(QueueError):
    """The remote did not answer (network): the caller may retry later."""


def git_env():
    env = {k: v for k, v in os.environ.items() if k not in GIT_ENV_DROP}
    env.update({"GIT_TERMINAL_PROMPT": "0", "GCM_INTERACTIVE": "never", "LC_ALL": "C", "LANGUAGE": "C"})  # never prompt; English messages
    return env


def _git(args, cwd=None, check=True, timeout=GIT_TIMEOUT):
    """Runs git in its own process group (a Ctrl-C in the caller's terminal does not kill it half way) and kills its whole tree on a timeout."""
    kw = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if WINDOWS else {"start_new_session": True}
    p = subprocess.Popen(["git"] + GIT_CONFIG + list(args), cwd=cwd, env=git_env(), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, **kw)
    try:
        out, err = p.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        if WINDOWS:
            subprocess.call(["taskkill", "/PID", str(p.pid), "/T", "/F"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        else:
            try:
                os.killpg(p.pid, 9)
            except OSError:
                pass
        try:
            p.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            pass
        raise QueueUnreachable("git %s timed out after %ds" % (args[0], timeout))
    out, err = out.decode("utf-8", "replace"), err.decode("utf-8", "replace")
    if check and p.returncode != 0:
        raise QueueError("git %s failed (%d): %s" % (" ".join(args[:3]), p.returncode, (err or out).strip()[-500:]))
    return p.returncode, out, err


def parse_queue(spec):
    """'URL#branch' or 'URL' -> (url, branch)."""
    if "#" in spec:
        url, branch = spec.rsplit("#", 1)
        return url, branch or DEFAULT_BRANCH
    return spec, DEFAULT_BRANCH


# -------------------------------------------------------------------------------------------------- OS locks

def try_lock(path):
    """Takes an OS lock on the file (created if missing) without waiting; returns the open file (keep it: closing it, or the process dying, releases the
    lock) or None when another process holds it. No stale-lock logic is needed: the kernel releases the lock of a dead process."""
    f = open(path, "a+b")
    try:
        if WINDOWS:
            import msvcrt
            f.seek(0)
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.close()
        return None
    return f


@contextmanager
def locked(path, wait=1800):
    """Waits for the OS lock on the file (one process at a time per local clone: several agents on a machine share the client's clone)."""
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    t0 = time.monotonic()
    while True:
        f = try_lock(path)
        if f is not None:
            break
        if time.monotonic() - t0 > wait:
            raise QueueError("cannot take the lock %s (held for %d s)" % (path, wait))
        time.sleep(0.05 + random.random() * 0.1)
    try:
        yield
    finally:
        f.close()


def rmtree(path):
    def onerror(func, p, exc):  # git's pack files are read-only, which stops rmtree on Windows
        try:
            os.chmod(p, stat.S_IWRITE)
            func(p)
        except OSError:
            pass
    shutil.rmtree(path, onerror=onerror)


# -------------------------------------------------------------------------------------------------- the queue

class Queue:
    """A local clone of the queue branch plus the transaction loop."""

    def __init__(self, url, branch=DEFAULT_BRANCH, clone_dir=None, ident="fleet"):
        self.url = url
        self.branch = branch
        self.dir = Path(clone_dir)
        self.ident = ident
        self.head = None
        self.pushes = 0   # counters, for tests and the worker's log
        self.retries = 0

    # ---------------------------------------------------------------------------------------------- clone

    def _marker(self):
        """A file beside the clone that says fleet made it and for which queue. It is outside the clone, so it survives whatever happens to .git; a
        directory without it is never deleted or reset."""
        return Path(str(self.dir) + ".fleet")

    def _ensure_clone(self, fresh=False):
        if self.dir.exists() and any(self.dir.iterdir()):
            made_for = self._marker().read_text().strip() if self._marker().exists() else None
            if made_for is None:
                raise QueueError("%s exists and fleet did not create it: refusing to use it as the queue's clone" % self.dir)
            if made_for == self.url and (self.dir / ".git").exists() and not fresh:
                return
            rmtree(self.dir)  # another queue's clone, or one git can no longer use: it holds nothing of its own
        self.dir.mkdir(parents=True, exist_ok=True)
        self._marker().write_text(self.url + "\n")
        _git(["init", "-q"], cwd=self.dir)
        _git(["remote", "add", "origin", self.url], cwd=self.dir)

    def _lock(self):
        return locked(str(self.dir) + ".lock")

    def _fetch(self):
        """Fetches the branch and resets the working tree to it; returns the head commit. Only this branch is fetched, so the clone stays small even when the
        queue lives in the game's (large) repository."""
        rc, out, err = _git(["fetch", "-q", "--no-tags", "origin", "+refs/heads/%s:refs/remotes/origin/%s" % (self.branch, self.branch)], cwd=self.dir, check=False)
        if rc != 0:
            low = err.lower()
            if "couldn't find remote ref" in low or "could not find remote ref" in low:
                raise QueueError("the queue branch %s does not exist at %s: run `fleet init` once" % (self.branch, self.url))
            # The remote, or this clone? If the remote answers a plain question, the fault is local: make the clone again.
            if _git(["ls-remote", "--heads", self.url, self.branch], cwd=self.dir.parent, check=False)[0] == 0:
                raise _Broken(err.strip()[-300:])
            raise QueueUnreachable("cannot fetch the queue (%s): %s" % (self.url, err.strip()[-300:]))
        try:
            _git(["checkout", "-q", "-f", "-B", "queue", "refs/remotes/origin/" + self.branch], cwd=self.dir)
            _git(["clean", "-qfdx"], cwd=self.dir)
            self.head = _git(["rev-parse", "HEAD"], cwd=self.dir)[1].strip()
        except QueueUnreachable:
            raise
        except QueueError as e:
            raise _Broken(str(e))
        return self.head

    def _healing(self, body):
        """Runs body() under the clone's lock; a clone that local git commands fail on is deleted, made again, and body() runs once more."""
        with self._lock():
            for attempt in (0, 1):
                self._ensure_clone(fresh=attempt == 1)
                try:
                    return body()
                except _Broken as e:
                    if attempt == 1:
                        raise QueueError("the queue's local clone %s cannot be used: %s" % (self.dir, e))

    # ---------------------------------------------------------------------------------------------- use

    def init(self, settings=None):
        """Creates the queue branch (an orphan commit holding fleet.json). Fails when it already exists."""
        with self._lock():
            self._ensure_clone(fresh=True)
            rc, out, err = _git(["ls-remote", "--heads", "origin", self.branch], cwd=self.dir, check=False)
            if rc != 0:
                raise QueueUnreachable("cannot reach %s: %s" % (self.url, err.strip()[-300:]))
            if out.strip():
                raise QueueError("the queue branch %s already exists at %s" % (self.branch, self.url))
            _git(["checkout", "-q", "--orphan", "queue-init"], cwd=self.dir)
            cfg = dict(DEFAULTS)
            cfg.update(settings or {})
            write_json(self.dir / "fleet.json", cfg)
            with open(self.dir / ".gitattributes", "w", newline="\n") as f:
                f.write("* -text\n")  # never translate line endings: Windows and Unix workers share these files
            for d in ("jobs", "workers", "results", "states", "works"):
                (self.dir / d).mkdir(exist_ok=True)
                (self.dir / d / ".keep").write_text("")
            _git(["add", "-A"], cwd=self.dir)
            _git(["commit", "-q", "-m", "fleet: init"], cwd=self.dir)
            rc, out, err = _git(["push", "-q", "origin", "HEAD:refs/heads/" + self.branch], cwd=self.dir, check=False)
            if rc != 0:
                raise QueueError("cannot push the new queue branch to %s: %s" % (self.url, err.strip()[-300:]))

    def read(self, fn):
        """Fetches and returns fn(root) on the fresh tree. fn must read everything it needs: the tree is reset by the next call."""
        def body():
            self._fetch()
            return fn(self.dir)
        return self._healing(body)

    def txn(self, fn, message, max_tries=40):
        """Runs fn(root) on the fresh tree, commits what it changed and pushes; when another writer got there first, starts again. Returns fn's result of the
        try that was pushed (or of the last try when it changed nothing). fn must be a function of the tree alone, and safe to run again after a push whose
        outcome is unknown (a timeout): it can run several times."""
        def body():
            for attempt in range(max_tries):
                base = self._fetch()
                res = fn(self.dir)
                try:
                    _git(["add", "-A"], cwd=self.dir)
                    rc, _, err = _git(["diff", "--cached", "--quiet"], cwd=self.dir, check=False)
                    if rc == 0:
                        return res  # nothing to write
                    if rc != 1:
                        raise QueueError(err)
                    _git(["commit", "-q", "-m", "%s: %s" % (self.ident, message)], cwd=self.dir)
                except QueueUnreachable:
                    raise
                except QueueError as e:
                    raise _Broken(str(e))
                rc, out, err = _git(["push", "-q", "origin", "HEAD:refs/heads/" + self.branch], cwd=self.dir, check=False)
                if rc == 0:
                    self.pushes += 1
                    self.head = _git(["rev-parse", "HEAD"], cwd=self.dir)[1].strip()
                    return res
                # Lost a race, or not allowed to push? The words of the error differ by server and hook; whether the remote head moved does not.
                rc2, out2, _ = _git(["ls-remote", "--heads", "origin", self.branch], cwd=self.dir, check=False)
                if rc2 != 0:
                    raise QueueUnreachable("cannot push the queue: %s" % err.strip()[-300:])
                if out2.split()[:1] == [base]:
                    raise QueueError("the push to %s#%s was refused (no push rights?): %s" % (self.url, self.branch, err.strip()[-300:]))
                self.retries += 1
                time.sleep(min(5.0, 0.1 * (attempt + 1)) * random.random())
            raise QueueUnreachable("the queue changed under %d tries in a row" % max_tries)
        return self._healing(body)

    def squash(self):
        """Replaces the branch's history by one commit with the same tree (keeps clones small). Only when nobody wrote meanwhile (--force-with-lease on the
        commit that was read); concurrent transactions just retry."""
        def body():
            old = self._fetch()
            tree = _git(["rev-parse", "HEAD^{tree}"], cwd=self.dir)[1].strip()
            new = _git(["commit-tree", tree, "-m", "fleet: squashed history"], cwd=self.dir)[1].strip()
            rc, out, err = _git(["push", "-q", "--force-with-lease=refs/heads/%s:%s" % (self.branch, old), "origin", "%s:refs/heads/%s" % (new, self.branch)], cwd=self.dir, check=False)
            if rc != 0:
                raise QueueUnreachable("the queue changed during the squash, try again: %s" % err.strip()[-300:])
        self._healing(body)
        with self._lock():
            self._ensure_clone(fresh=True)  # the old history is still in this clone's objects: start a fresh one


class _Broken(Exception):
    """A local git command failed on the clone: delete the clone and try once more."""


# -------------------------------------------------------------------------------------------------- files

def read_json(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        return default


def write_json(path, obj):
    """Stable text (sorted keys, LF) so an unchanged record is an unchanged file and no commit. Returns whether the file changed."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(obj, indent=1, sort_keys=True) + "\n"
    try:
        if path.read_text(encoding="utf-8") == text:
            return False
    except (FileNotFoundError, ValueError):
        pass
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    return True
