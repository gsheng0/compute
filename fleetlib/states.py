"""A state on this machine (docs/state.md): its local cache, a snapshot (directory tree -> manifest + blobs in the store) and the
reverse, materialise (manifest -> directory tree).

    ~/.fleet/states/<name>/rw/              the writable copy while no job has it (or `link`, a file naming an existing directory used in place)
    ~/.fleet/states/<name>/rw.index.json    what the tree was when last looked at (per file: size, mtime, hash), the manifests it has equalled,
                                                       and `at`: where the tree is while a job works on it
    ~/.fleet/states/<name>/ro-<key>/        read-only copies at fixed versions, each with its own index

A manifest is {"v": 1, "files": {path: [size, sha256, executable, mtime_ns]}, "dirs": [...]} as canonical JSON, stored in the blob store under its own hash.

A job gets a writable state as a real directory at the path it asked for: the tree is moved there before the job and moved back after it is saved (a
rename on one volume). States are saved when a job has ended, never while it runs, so a snapshot is exactly what the job left.

A tree with changes that are not in the store is never overwritten or cleaned: it is kept and used when it continues the wanted version, otherwise moved
aside.
"""
from __future__ import annotations

import errno
import fnmatch
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import time
from pathlib import Path

from .blobs import StoreError, blob_key
from .store import locked, read_json, rmtree

NAME_RE = re.compile(r"(?!.*__)[a-z0-9][a-z0-9._-]*(/[a-z0-9][a-z0-9._-]*)*")  # no "__": it stands for "/" in file names
WINDOWS = os.name == "nt"
PART = ".fleet-part"
RACY_NS = 2_000_000_000   # a file modified this close to the scan is hashed again next time (coarse or lagging mtimes: FAT, SMB, WSL)
ANCESTORS = 40
# Never part of a state: what belongs to one process on one machine. A state adds its own patterns (`fleet state set NAME --exclude ...`).
DEFAULT_EXCLUDE = ["*.tmp", "*.pid", "*.lock", "*.lock/*", "__pycache__/*", "*/__pycache__/*", ".DS_Store", "*/.DS_Store"]


class StateError(Exception):
    pass


def check_name(name):
    if not NAME_RE.fullmatch(name or ""):
        raise StateError("state name %r: use lower-case letters, digits, . _ - and / between parts (run/n9c, loop/orderfog, game/v25)" % (name,))
    return name


def safe(name):
    return name.replace("/", "__")


def fleet_home():
    return Path(os.environ.get("FLEET_HOME") or "~/.fleet").expanduser()


def sha256_file(path, chunk=1 << 20):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def manifest_blob(files, dirs):
    data = json.dumps({"v": 1, "files": files, "dirs": sorted(dirs)}, sort_keys=True, separators=(",", ":")).encode()
    return data, hashlib.sha256(data).hexdigest()


def matches(rel, patterns):
    """fnmatch on the path relative to the state's root ('*' also crosses '/'): 'rollouts/*', '*.lock', 'pilot.pid'. A pattern also covers what is below it."""
    return any(fnmatch.fnmatchcase(rel, p) or fnmatch.fnmatchcase(rel, p.rstrip("/") + "/*") for p in patterns)


def excluded(rel, patterns):
    return rel.endswith(PART) or matches(rel, patterns)


def is_link(path):
    """A symlink, or on Windows a directory junction."""
    if os.path.islink(path):
        return True
    if WINDOWS:
        try:
            st = os.lstat(path)
            # a junction or a symlink, not every reparse point (cloud-drive placeholders are reparse points too, and are real content)
            return bool(st.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT) and getattr(st, "st_reparse_tag", 0) in (0xA0000003, 0xA000000C)
        except (OSError, AttributeError):
            return False
    return False


def unlink_link(path):
    if WINDOWS:
        os.rmdir(path)  # removes the junction, not what it points to
    else:
        os.unlink(path)


def link_at(mount, target):
    """Makes `mount` (a path inside the job's directory) show the directory `target`: a symlink, on Windows a junction (no admin rights needed)."""
    mount, target = Path(mount), Path(target)
    if is_link(mount):
        unlink_link(mount)
    elif mount.exists():
        if os.path.realpath(mount) == os.path.realpath(target):
            return
        try:
            mount.rmdir()  # an empty directory in the way is fine
        except OSError:
            raise StateError("%s exists and is not empty: a state cannot be put there" % mount)
    mount.parent.mkdir(parents=True, exist_ok=True)
    if WINDOWS:
        rc = subprocess.call('mklink /J "%s" "%s"' % (mount, target), shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if rc != 0:
            raise StateError("cannot make the junction %s -> %s" % (mount, target))
    else:
        os.symlink(str(target), str(mount), target_is_directory=True)


def move_tree(src, dst):
    """Moves a directory so that, whatever interrupts it, one complete copy exists at `src` or at `dst` and never a partial one under either name:
    a rename; across volumes a copy to `dst.fleet-part`, a rename of that, then the removal of `src`. Any other failure (a file held open on
    Windows) is raised with `src` untouched."""
    src, dst = Path(src), Path(dst)
    dst.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.rename(src, dst)
        return
    except OSError as e:
        if e.errno != errno.EXDEV:
            raise
    part = dst.with_name(dst.name + PART)
    if part.exists():
        rmtree(part)
    shutil.copytree(src, part, symlinks=True)
    os.rename(part, dst)
    rmtree(src)


# -------------------------------------------------------------------------------------------------- looking at a tree

class Scan:
    def __init__(self):
        self.files = {}     # rel -> [size, sha, executable, mtime_ns]
        self.dirs = []
        self.idx = {}       # rel -> [size, mtime_ns, sha]   (mtime -1 = do not trust this entry next time)
        self.unreadable = []
        self.links = 0


def scan(tree, exclude, old_idx, only=None):
    """Walks the tree. Unchanged files (same size and mtime as in old_idx) keep their recorded hash; the others are hashed. A file that cannot be read
    whole after three tries (it keeps changing, it is locked) is listed in `unreadable`."""
    tree = Path(tree)
    res = Scan()
    start_ns = time.time_ns()
    for root, dirnames, filenames in os.walk(tree):
        rel_root = Path(root).relative_to(tree).as_posix()
        rel_root = "" if rel_root == "." else rel_root + "/"
        keep = []
        for d in sorted(dirnames):
            rel = rel_root + d
            if is_link(os.path.join(root, d)):
                res.links += 1
            elif not excluded(rel, exclude):
                keep.append(d)
                if only is None:
                    res.dirs.append(rel)
        dirnames[:] = keep
        for name in sorted(filenames):
            rel = rel_root + name
            path = os.path.join(root, name)
            if excluded(rel, exclude) or (only is not None and not matches(rel, only)):
                continue
            try:
                st = os.lstat(path)
            except OSError:
                continue  # gone since the listing
            if stat.S_ISLNK(st.st_mode):
                res.links += 1
                continue
            if not stat.S_ISREG(st.st_mode):
                continue
            old = old_idx.get(rel)
            if old and old[0] == st.st_size and old[1] == st.st_mtime_ns:
                sha = old[2]
            else:
                sha = None
                for _ in range(3):
                    try:
                        got = sha256_file(path)
                        after = os.lstat(path)
                    except OSError:
                        got, after = None, None
                    if got and after.st_size == st.st_size and after.st_mtime_ns == st.st_mtime_ns:
                        sha = got
                        break
                    if after is not None:
                        st = after
                    time.sleep(0.2)
                if sha is None:
                    res.unreadable.append(rel)
                    continue
            res.files[rel] = [st.st_size, sha, bool(st.st_mode & 0o111) and not WINDOWS, st.st_mtime_ns]
            res.idx[rel] = [st.st_size, st.st_mtime_ns if st.st_mtime_ns < start_ns - RACY_NS else -1, sha]
    return res


# -------------------------------------------------------------------------------------------------- the cache of one state

class Cache:
    def __init__(self, name, home=None):
        self.name = check_name(name)
        self.dir = Path(home or fleet_home()) / "states" / safe(name)

    def lock(self):
        self.dir.mkdir(parents=True, exist_ok=True)
        return locked(self.dir / "lock")

    def linked(self):
        try:
            return Path((self.dir / "link").read_text().strip())
        except OSError:
            return None

    def rw_tree(self):
        return self.linked() or self.dir / "rw"

    def index_path(self, key=None):
        return self.dir / ("ro-%s.index.json" % key if key else "rw.index.json")

    def load(self, key=None):
        idx = read_json(self.index_path(key)) or {}
        idx.setdefault("files", {})
        idx.setdefault("manifest", None)      # the manifest the tree last equalled; that manifest and its blobs are in the store
        idx.setdefault("ancestors", [])       # the manifests it has equalled before, newest last
        idx.setdefault("stored", {})          # "store spec|epoch" -> hashes known to be in that store
        idx.setdefault("at", None)            # where the tree is while a job works on it
        return idx

    def save(self, idx, key=None):
        self.dir.mkdir(parents=True, exist_ok=True)
        p = self.index_path(key)
        tmp = p.with_name("%s.%d.tmp" % (p.name, os.getpid()))
        tmp.write_text(json.dumps(idx, sort_keys=True))
        for attempt in range(20):
            try:
                os.replace(tmp, p)
                return
            except PermissionError:  # Windows: another process is reading the index this instant
                if attempt == 19:
                    raise
                time.sleep(0.1)

    def warm(self, manifest):
        """Does this machine hold this version (by its index; cheap, for placement)?"""
        idx = self.load()
        return manifest is not None and (idx["manifest"] == manifest or manifest in idx["ancestors"])

    # ------------------------------------------------------------------------------------------ tree -> store

    def snapshot(self, store, exclude=(), tree=None, log=None):
        """Uploads the tree as it is (nothing may be writing it); returns (manifest hash, {"files", "bytes", "uploaded"}). Raises StateError when a file
        cannot be read whole or changes during the upload: a state is never saved from a moving tree."""
        tree = Path(tree or self.rw_tree())
        if not tree.is_dir():
            raise StateError("the tree of state %s is not at %s: nothing is saved" % (self.name, tree))
        store.stage_dir = str(self.dir)
        exclude = list(DEFAULT_EXCLUDE) + list(exclude)
        idx = self.load()
        known_key = "%s|%s" % (store.spec, store.epoch())
        known = set(idx["stored"].get(known_key, []))
        sc = scan(tree, exclude, idx["files"])
        if sc.unreadable:
            raise StateError("%d file(s) of %s cannot be read or keep changing (first: %s): is something still writing there?" % (
                len(sc.unreadable), self.name, sc.unreadable[0]))
        data, manifest = manifest_blob(sc.files, sc.dirs)
        push, seen = [], set()
        for rel, (size, sha, _, _) in sorted(sc.files.items()):
            if sha not in known and sha not in seen:
                seen.add(sha)
                push.append((blob_key(sha), str(tree / rel)))
        self.dir.mkdir(parents=True, exist_ok=True)
        mfile = self.dir / ("manifest-%d%s" % (os.getpid(), PART))
        try:
            mfile.write_bytes(data)

            def still():  # what was uploaded is what was hashed only if nothing changed meanwhile
                for rel, f in sc.files.items():
                    try:
                        st = os.lstat(tree / rel)
                    except OSError:
                        st = None
                    if st is None or st.st_size != f[0] or st.st_mtime_ns != f[3]:
                        raise StateError("%s changed while the state was being saved: is something still writing there?" % rel)
            try:
                store.push(push)
            except StoreError:
                still()  # an upload that failed because its source moved is the tree's fault, not the store's
                raise
            still()
            store.push([(blob_key(manifest), str(mfile))])  # last: a manifest in the store always has all its blobs
        finally:
            mfile.unlink(missing_ok=True)
        with self.lock():
            idx = self.load()
            idx["files"] = sc.idx
            if idx["manifest"] != manifest:
                if idx["manifest"]:
                    idx["ancestors"] = (idx["ancestors"] + [idx["manifest"]])[-ANCESTORS:]
                idx["manifest"] = manifest
            idx.pop("materialising", None)
            idx["stored"] = {known_key: sorted(known | seen | {manifest})}
            self.save(idx)
        if log and sc.links:
            log("state %s: %d symlink(s) are not stored" % (self.name, sc.links))
        return manifest, {"files": len(sc.files), "bytes": sum(f[0] for f in sc.files.values()), "uploaded": len(push)}

    # ------------------------------------------------------------------------------------------ store -> tree

    def _materialise(self, store, manifest, tree, key, exclude, reuse=(), only=None):
        """Makes `tree` equal to the manifest (files matching the excludes are left alone; with `only`, just the files matching those patterns).
        `reuse`: (tree, index files) pairs to copy matching files from instead of downloading."""
        tree = Path(tree)
        exclude = list(DEFAULT_EXCLUDE) + list(exclude)
        tree.mkdir(parents=True, exist_ok=True)
        idx = self.load(key)
        want = read_manifest(store, manifest, self.dir)
        files = {rel: f for rel, f in want["files"].items() if only is None or matches(rel, only)}
        have = scan(tree, exclude, idx["files"])
        need = [rel for rel, f in sorted(files.items()) if have.files.get(rel, [None, None])[1] != f[1]]
        idx["materialising"] = manifest  # from here on the tree is neither the old version nor the new one (set only now: until this line nothing changed)
        self.save(idx, key)
        for rel in sorted(set(have.files) - set(files)):  # first what must go, so a path that changes between file and directory is free
            (tree / rel).unlink(missing_ok=True)
        for rel in need:
            p = tree / rel
            if p.is_dir() and not is_link(p):
                rmtree(p)
            for parent in list(p.relative_to(tree).parents)[:-1]:
                if (tree / parent).is_file():
                    (tree / parent).unlink()
        local = {}
        for other_tree, other_files in reuse:
            for rel, (size, mtime, sha) in other_files.items():
                local.setdefault(sha, Path(other_tree) / rel)
        for rel in list(need):  # the same content elsewhere on this disk: copy, then check
            src = local.get(files[rel][1])
            if src is not None:
                try:
                    dst = tree / rel
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    tmp = dst.with_name(dst.name + PART)
                    shutil.copyfile(src, tmp)
                    if sha256_file(tmp) == files[rel][1]:
                        os.replace(tmp, dst)
                        need.remove(rel)
                    else:
                        tmp.unlink(missing_ok=True)
                except OSError:
                    pass
        fetched = len(need)
        for attempt in (1, 2):
            store.pull([(blob_key(files[rel][1]), str(tree / rel)) for rel in need])
            bad = [rel for rel in need if sha256_file(tree / rel) != files[rel][1]]
            if not bad:
                break
            for rel in bad:
                (tree / rel).unlink(missing_ok=True)
            if attempt == 2:
                raise StoreError("%d file(s) of state %s do not match their hash in the store (first: %s)" % (len(bad), self.name, bad[0]))
            need = bad
        if only is None:
            for d in want.get("dirs", []):
                (tree / d).mkdir(parents=True, exist_ok=True)
            for d in sorted(set(have.dirs) - set(want.get("dirs", [])), reverse=True):
                try:
                    (tree / d).rmdir()
                except OSError:
                    pass  # not empty: it holds excluded files
        files_idx = {}
        for rel, f in files.items():
            p = tree / rel
            if f[2] and not WINDOWS:
                p.chmod(p.stat().st_mode | 0o111)
            if len(f) > 3 and f[3]:
                os.utime(p, ns=(f[3], f[3]))  # tools of this project decide by modification times
            st = p.stat()
            files_idx[rel] = [st.st_size, st.st_mtime_ns, f[1]]
        idx = self.load(key)
        idx["files"] = files_idx
        if idx["manifest"] and idx["manifest"] != manifest:
            idx["ancestors"] = (idx["ancestors"] + [idx["manifest"]])[-ANCESTORS:]
        idx["manifest"] = manifest
        idx.pop("materialising", None)
        known_key = "%s|%s" % (store.spec, store.epoch())  # what was just fetched and verified is known to be in the store
        idx["stored"] = {known_key: sorted(set(idx["stored"].get(known_key, [])) | {f[1] for f in files.values()} | {manifest})}
        self.save(idx, key)
        return {"files": len(files), "bytes": sum(f[0] for f in files.values()), "fetched": fetched}

    def _unsaved(self, tree, exclude, idx, only=None):
        """Does the tree hold anything that differs from what the index recorded (work that is not in the store)?"""
        if not Path(tree).is_dir():
            return False
        sc = scan(tree, list(DEFAULT_EXCLUDE) + list(exclude), idx["files"], only=only)
        return {rel: f[1] for rel, f in sc.files.items()} != {rel: e[2] for rel, e in idx["files"].items()} or bool(sc.unreadable)

    def come_home(self, log=None):
        """A job that was cut short (a reboot) left the tree where it worked on it: bring it back. Call under the lock."""
        idx = self.load()
        at = idx.get("at")
        if not at or self.linked():
            return
        home = self.dir / "rw"
        if Path(at).is_dir() and not is_link(at):
            if home.is_dir() and any(home.iterdir()):
                self._aside(home, "a second copy found beside the one a job left at %s" % at, keep_index=True)
            if home.is_dir():
                home.rmdir()
            move_tree(at, home)  # raises with the tree still at `at` (and `at` still recorded) when it cannot be moved now
            if log:
                log("state %s: brought back the copy a job left at %s" % (self.name, at))
        idx = self.load()
        idx["at"] = None
        self.save(idx)

    def prepare_rw(self, store, want, mount=None, exclude=(), published=(), log=None, version=None):
        """The writable tree for a job that starts from manifest `want` (None: a new state), placed at `mount` when given. Returns (tree, note).

        What is on this disk wins when it is the wanted version plus unsaved work (a job here was cut short: its progress is kept). What is on this disk
        and saved is replaced by the wanted version. Unsaved work that does not continue the wanted version is moved aside, never deleted."""
        log = log or (lambda m: None)
        with self.lock():
            self.come_home(log)
            tree = self.rw_tree()
            note = self._decide(store, want, tree, exclude, published, log, version)
            idx = self.load()
            idx["base_version"] = version  # the head version this copy now stands on
            self.save(idx)
            if mount is None or os.path.realpath(mount) == os.path.realpath(tree):
                return tree, note
            mount = Path(mount)
            if self.linked():
                link_at(mount, tree)  # an existing directory used in place stays where it is
                return mount, note
            if is_link(mount):
                unlink_link(mount)
            elif mount.exists():
                try:
                    mount.rmdir()
                except OSError:
                    raise StateError("%s exists and is not empty: the state %s cannot be put there" % (mount, self.name))
            idx = self.load()
            idx["at"] = str(mount)
            self.save(idx)  # before the move: wherever a crash leaves the tree, it is found again
            move_tree(tree, mount)
            return mount, note

    def _decide(self, store, want, tree, exclude, published, log, version=None):
        idx = self.load()
        has = tree.is_dir() and any(tree.iterdir())
        if not has:
            tree.mkdir(parents=True, exist_ok=True)
            if want:
                info = self._materialise(store, want, tree, None, exclude)
                return "fetched %d file(s), %.1f MB" % (info["fetched"], info["bytes"] / 1e6)
            return "new state"
        if idx.get("materialising"):
            if want:
                info = self._materialise(store, want, tree, None, exclude)
                return "finished an interrupted fetch (%d file(s))" % info["fetched"]
            self._aside(tree, "an interrupted fetch")
            return "new state"
        unsaved = self._unsaved(tree, exclude, idx)
        mine = idx["manifest"]
        if want and mine == want and not unsaved:
            return "warm"
        # Ahead of the store: nobody has moved the state since the last job on this machine started (the same head version), and this copy holds
        # more than the store does: unsaved work, or a save that was uploaded but never became a version. Then the work continues from here.
        # With `version` unknown (an older caller) the head's content must at least be the one this copy started from.
        same_head = (version is not None and idx.get("base_version") == version) or (version is None and want in idx["ancestors"] + [mine])
        if want and same_head and (unsaved or mine != want):
            return "continuing from this machine's copy, which is ahead of the stored version"
        if unsaved or not mine or mine not in published:
            # work that exists nowhere else, or a saved line that never became a version: the state moved on without it. Kept, not continued.
            self._aside(tree, "work that does not continue version %s" % (want[:12] if want else "none"))
            log("state %s: moved the local copy aside (%s)" % (self.name, self.dir))
        if want:
            info = self._materialise(store, want, tree, None, exclude)
            return "fetched %d file(s), %.1f MB" % (info["fetched"], info["bytes"] / 1e6)
        if tree.is_dir() and any(tree.iterdir()):
            self._aside(tree, "a copy of a state that has no version")
        tree.mkdir(parents=True, exist_ok=True)
        return "new state"

    def release_rw(self, mount, log=None):
        """After the job (and its save): the tree goes back to the cache, so the next job finds it warm wherever it runs on this machine. Only the
        tree this job was given: if the index says the tree is somewhere else by now, it is not this job's to move."""
        with self.lock():
            at = self.load().get("at")
            if at and mount is not None and os.path.realpath(at) == os.path.realpath(mount):
                self.come_home(None)

    def _aside(self, tree, why, keep_index=False):
        if self.linked():
            raise StateError("%s (linked as state %s) holds %s; save it with `fleet state put %s %s --link`, or remove %s" % (
                tree, self.name, why, self.name, tree, self.dir / "link"))
        dst = self.dir / ("orphan-%s" % time.strftime("%Y%m%d-%H%M%S"))
        n = 0
        while dst.exists():
            n += 1
            dst = self.dir / ("orphan-%s-%d" % (time.strftime("%Y%m%d-%H%M%S"), n))
        os.replace(tree, dst)
        if not keep_index:  # (keep_index: the index describes another copy, the one a job left elsewhere)
            idx = self.load()
            idx.update({"files": {}, "manifest": None, "ancestors": [], "base_version": None})
            self.save(idx)
        Path(tree).mkdir(parents=True, exist_ok=True)

    def prepare_ro(self, store, manifest, exclude=(), only=None):
        """A read-only copy at exactly this version (shared by every reader of it on this machine). `only`: just the files matching these patterns."""
        key = manifest[:16] + ("-" + hashlib.sha256("\n".join(sorted(only)).encode()).hexdigest()[:8] if only else "")
        with self.lock():
            tree = self.dir / ("ro-" + key)
            idx = self.load(key)
            if idx["manifest"] == manifest and not idx.get("materialising") and tree.is_dir() and not self._unsaved(tree, exclude, idx, only=only):
                os.utime(self.index_path(key), None)
                return tree, "warm"
            rw = self.load()
            reuse = [(rw["at"] or self.rw_tree(), rw["files"])]
            info = self._materialise(store, manifest, tree, key, exclude, reuse=reuse, only=only)
            self.prune_ro(keep=key)
            return tree, "fetched %d file(s), %.1f MB" % (info["fetched"], info["bytes"] / 1e6)

    def prune_ro(self, keep=None, days=7):
        """Forgets read-only copies not used for `days`."""
        for p in self.dir.glob("ro-*.index.json"):
            key = p.name[3:-len(".index.json")]
            if key != keep and time.time() - p.stat().st_mtime > days * 86400:
                tree = self.dir / ("ro-" + key)
                if tree.is_dir():
                    rmtree(tree)
                p.unlink(missing_ok=True)

    def link_existing(self, directory):
        """`fleet state put --link`: use an existing directory as this machine's writable copy, in place."""
        directory = Path(directory).resolve()
        self.dir.mkdir(parents=True, exist_ok=True)
        if ((self.dir / "rw").is_dir() and any((self.dir / "rw").iterdir())) or self.load().get("at"):
            raise StateError("this machine already has a copy of %s (in %s, or where a job left it)" % (self.name, self.dir / "rw"))
        (self.dir / "link").write_text(str(directory) + "\n")


def stranded_under(path, home=None):
    """The states whose tree is (by their index) inside `path`: what a job that did not end properly left there."""
    root = Path(home or fleet_home()) / "states"
    out = []
    try:
        dirs = sorted(root.iterdir())
    except OSError:
        return out
    path = os.path.realpath(path)
    for d in dirs:
        at = (read_json(d / "rw.index.json") or {}).get("at")
        if at and (os.path.realpath(at) + os.sep).startswith(path + os.sep) and os.path.isdir(at):
            out.append(d.name.replace("__", "/"))
    return out


def bring_home_under(path, home=None, log=None):
    """Before a directory is deleted, cleaned or reused (a job folder, a pool checkout): every state a job left inside it goes back to its cache.
    Returns the names that could NOT be brought back (a file held open, a full disk): the caller must then leave the directory alone."""
    left = []
    for name in stranded_under(path, home):
        c = Cache(name, home=home)
        try:
            with c.lock():
                c.come_home(log)
        except Exception as e:
            if log:
                log("state %s cannot be moved out of %s now (%s): the directory is kept" % (name, path, e))
        if name in stranded_under(path, home):
            left.append(name)
    return left


def read_manifest(store, manifest, tmpdir):
    Path(tmpdir).mkdir(parents=True, exist_ok=True)
    p = Path(tmpdir) / ("m-%s-%d%s" % (manifest[:16], os.getpid(), PART))
    try:
        store.pull([(blob_key(manifest), str(p))])
        data = p.read_bytes()
    finally:
        p.unlink(missing_ok=True)
    if hashlib.sha256(data).hexdigest() != manifest:
        raise StoreError("the manifest %s in the store does not match its hash" % manifest[:12])
    return json.loads(data)
