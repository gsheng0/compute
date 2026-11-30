"""The blob store: where the content of states lives (docs/state.md section 2). Write-once files named by their SHA-256.

A store is reached per machine through a spec:
    dir:/path/to/folder          a folder every machine mounts (a NAS or file server; not a cloud-sync folder, which is not consistent between machines)
    rclone:REMOTE:PATH           any rclone remote (S3, R2, B2, SFTP, ...); needs `rclone` on PATH and the remote configured on this machine

The folder (or remote path) must have been made a store once with `fleet store init`: it then holds a marker file. A path without the marker is
refused, so an unmounted share is never mistaken for an empty store (and filled on the local disk instead).

All operations are batches and idempotent: push skips what is already there with the same size, pull never trusts what it gets (the caller verifies
hashes).
"""
from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

MARKER = "FLEET_STORE"
EPOCH = "FLEET_EPOCH"   # changed by every `fleet state gc`: what a machine remembers as "already in the store" is only good within one epoch
RCLONE_TIMEOUT = 6 * 3600


class StoreError(Exception):
    """The store answered, and the answer is a problem (a blob is missing, the path is not a store)."""


class StoreUnavailable(StoreError):
    """The store cannot be reached now (unmounted, offline, rclone failing): retry later."""


def blob_key(sha):
    return "blobs/%s/%s" % (sha[:2], sha)


def open_store(spec):
    if not spec:
        raise StoreError("no blob store configured: set FLEET_STORE (or `store` in the worker / client config) to dir:PATH or rclone:REMOTE:PATH")
    kind, _, rest = spec.partition(":")
    if kind == "dir" and rest:
        return DirStore(os.path.expanduser(rest))
    if kind == "rclone" and rest:
        return RcloneStore(rest)
    raise StoreError("store spec %r: use dir:PATH or rclone:REMOTE:PATH" % spec)


class DirStore:
    def __init__(self, root):
        self.root = Path(root)
        self.spec = "dir:%s" % root

    def init(self):
        self.root.mkdir(parents=True, exist_ok=True)
        (self.root / "blobs").mkdir(exist_ok=True)
        (self.root / EPOCH).write_text("%d\n" % time.time_ns())  # a store that is made again is a new store: nobody's memory of the old one counts
        (self.root / MARKER).write_text("fleet blob store\n")

    def check(self):
        """Before every batch (a share can go away at any time): the marker must be there. Without it an unmounted share would look like an empty
        store, and be filled on the local disk."""
        try:
            ok = (self.root / MARKER).is_file()
        except OSError as e:
            raise StoreUnavailable("store %s: %s" % (self.root, e))
        if not ok:
            raise StoreUnavailable("%s is not a fleet store (no %s file): is the share mounted? (`fleet store init` makes a new store)" % (self.root, MARKER))

    def epoch(self):
        self.check()
        try:
            return (self.root / EPOCH).read_text().strip()
        except OSError as e:
            raise StoreUnavailable("store %s: %s" % (self.root, e))

    def new_epoch(self):
        self.check()
        (self.root / EPOCH).write_text("%d\n" % time.time_ns())

    def push(self, items, force=False):
        """items: [(key, local path)]. A blob that is there with the same size is skipped unless `force` (a repair)."""
        self.check()
        try:
            for key, src in items:
                dst = self.root / key
                size = os.path.getsize(src)
                try:
                    if dst.stat().st_size == size and not force:
                        continue
                except FileNotFoundError:
                    pass
                dst.parent.mkdir(exist_ok=True)  # only blobs/xx: nothing above it is ever created here
                tmp = dst.with_name(dst.name + ".tmp-%d-%d" % (os.getpid(), time.monotonic_ns()))
                try:
                    shutil.copyfile(src, tmp)
                    if tmp.stat().st_size != size:
                        raise StoreUnavailable("short write of %s in the store" % key)
                    os.replace(tmp, dst)  # the blob appears whole or not at all
                finally:
                    tmp.unlink(missing_ok=True)
        except StoreError:
            raise
        except OSError as e:
            raise StoreUnavailable("store %s: %s" % (self.root, e))

    def pull(self, items):
        """items: [(key, destination path)]. Each destination is written whole (temp + rename)."""
        self.check()
        for key, dst in items:
            src = self.root / key
            dst = Path(dst)
            dst.parent.mkdir(parents=True, exist_ok=True)  # (an error on this side is the caller's disk, not the store)
            tmp = dst.with_name(dst.name + ".fleet-part")
            try:
                fsrc = open(src, "rb")
            except FileNotFoundError:
                self.check()
                raise StoreError("blob %s is not in the store %s" % (key, self.root))
            except OSError as e:
                raise StoreUnavailable("store %s: %s" % (self.root, e))
            with fsrc, open(tmp, "wb") as fdst:
                while True:
                    try:
                        chunk = fsrc.read(1 << 20)
                    except OSError as e:
                        raise StoreUnavailable("store %s: %s" % (self.root, e))
                    if not chunk:
                        break
                    fdst.write(chunk)
            os.replace(tmp, dst)

    def list(self):
        """[(key, mtime, size)] of every blob."""
        self.check()
        out = []
        try:
            for d in sorted((self.root / "blobs").glob("*")):
                for p in d.iterdir():
                    if ".tmp-" in p.name:
                        continue
                    s = p.stat()
                    out.append(("blobs/%s/%s" % (d.name, p.name), s.st_mtime, s.st_size))
        except OSError as e:
            raise StoreUnavailable("store %s: %s" % (self.root, e))
        return out

    def delete(self, keys):
        self.check()
        for key in keys:
            (self.root / key).unlink(missing_ok=True)


class RcloneStore:
    """Any rclone remote. Batches go through one `rclone copy --files-from-raw`, so thousands of small files are one call."""

    def __init__(self, remote):
        self.remote = remote.rstrip("/")
        self.spec = "rclone:%s" % remote
        self._epoch = None

    def _run(self, args, timeout=RCLONE_TIMEOUT):
        try:
            p = subprocess.run(["rclone"] + args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
        except FileNotFoundError:
            raise StoreUnavailable("rclone is not installed on this machine (the store is %s)" % self.spec)
        except subprocess.TimeoutExpired:
            raise StoreUnavailable("rclone %s timed out" % args[0])
        return p.returncode, p.stdout.decode("utf-8", "replace"), p.stderr.decode("utf-8", "replace")

    def _put_text(self, name, text):
        with tempfile.TemporaryDirectory() as t:
            (Path(t) / name).write_text(text)
            rc, _, err = self._run(["copyto", str(Path(t) / name), self.remote + "/" + name], timeout=300)
        if rc != 0:
            raise StoreUnavailable("cannot write to %s: %s" % (self.remote, err.strip()[-300:]))

    def init(self):
        self._put_text(EPOCH, "%d\n" % time.time_ns())
        self._put_text(MARKER, "fleet blob store\n")

    def check(self):
        """One listing answers both questions: is the remote there, and is it a store (see DirStore.check). It also reads nothing else."""
        rc, out, err = self._run(["lsf", "--files-only", "--include", "/" + MARKER, self.remote + "/"], timeout=300)
        if rc != 0:
            raise StoreUnavailable("cannot reach %s: %s" % (self.remote, err.strip()[-300:]))
        if MARKER not in out.split():
            raise StoreUnavailable("%s is not a fleet store (no %s file); `fleet store init` makes a new store" % (self.remote, MARKER))

    def epoch(self):
        self.check()
        rc, out, err = self._run(["cat", self.remote + "/" + EPOCH], timeout=300)
        if rc != 0:
            raise StoreUnavailable("cannot read %s/%s: %s" % (self.remote, EPOCH, err.strip()[-300:]))
        return out.strip()

    def new_epoch(self):
        self.check()
        self._put_text(EPOCH, "%d\n" % time.time_ns())

    def push(self, items, force=False):
        self.check()
        if not items:
            return
        with tempfile.TemporaryDirectory(prefix="fleet-push-", dir=getattr(self, "stage_dir", None)) as t:  # on the cache's volume: hard links, not copies
            stage = Path(t) / "stage"
            names = []
            for key, src in items:
                dst = stage / key
                dst.parent.mkdir(parents=True, exist_ok=True)
                try:
                    os.link(src, dst)  # no second copy on disk where the filesystem allows it
                except OSError:
                    shutil.copyfile(src, dst)
                names.append(key)
            listing = Path(t) / "files.txt"
            listing.write_text("\n".join(names) + "\n")
            # --size-only: a blob that is there with the right size is skipped; a partial one left by an interrupted upload is sent again.
            rc, _, err = self._run(["copy", str(stage), self.remote, "--files-from-raw", str(listing), "--ignore-times" if force else "--size-only",
                                    "--transfers", "8", "--retries", "3"])
        if rc != 0:
            raise StoreUnavailable("upload to %s failed: %s" % (self.remote, err.strip()[-400:]))

    def pull(self, items):
        self.check()
        if not items:
            return
        with tempfile.TemporaryDirectory(prefix="fleet-pull-", dir=str(Path(items[0][1]).parent) if Path(items[0][1]).parent.is_dir() else None) as t:
            listing = Path(t) / "files.txt"
            listing.write_text("\n".join(sorted({k for k, _ in items})) + "\n")
            got = Path(t) / "got"
            rc, _, err = self._run(["copy", self.remote, str(got), "--files-from-raw", str(listing), "--transfers", "8", "--retries", "3"])
            if rc != 0:
                raise StoreUnavailable("download from %s failed: %s" % (self.remote, err.strip()[-400:]))
            for key, dst in items:
                src = got / key
                if not src.exists():
                    raise StoreError("blob %s is not in the store %s" % (key, self.remote))
                dst = Path(dst)
                dst.parent.mkdir(parents=True, exist_ok=True)
                tmp = dst.with_name(dst.name + ".fleet-part")
                shutil.copyfile(src, tmp)
                os.replace(tmp, dst)

    def list(self):
        self.check()
        # --use-server-modtime: on object stores the upload time (rclone otherwise reports the source file's time, which says nothing about age)
        rc, out, err = self._run(["lsf", "-R", "--files-only", "--format", "tsp", "--separator", "\t", "--use-server-modtime", self.remote + "/blobs"])
        if rc != 0:
            if "directory not found" in err.lower():
                return []
            raise StoreUnavailable("cannot list %s: %s" % (self.remote, err.strip()[-300:]))
        res = []
        for line in out.splitlines():
            parts = line.split("\t")
            if len(parts) == 3:
                try:
                    when = time.mktime(time.strptime(parts[0], "%Y-%m-%d %H:%M:%S"))
                except ValueError:
                    when = time.time()  # unknown age = new: never collected
                res.append(("blobs/" + parts[2], when, int(parts[1] or 0)))
        return res

    def delete(self, keys):
        self.check()
        keys = list(keys)
        if not keys:
            return
        with tempfile.TemporaryDirectory(prefix="fleet-del-") as t:
            listing = Path(t) / "files.txt"
            listing.write_text("\n".join(keys) + "\n")
            rc, _, err = self._run(["delete", self.remote, "--files-from-raw", str(listing)])
        if rc != 0:
            raise StoreUnavailable("delete in %s failed: %s" % (self.remote, err.strip()[-300:]))
