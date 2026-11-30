"""States on one machine: snapshot and materialise against a folder store and an rclone remote, and the rules that protect unsaved work."""
import os
import shutil
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from fleetlib import blobs, states  # noqa: E402
from fleetlib.blobs import StoreError, StoreUnavailable, open_store  # noqa: E402
from fleetlib.states import Cache, StateError  # noqa: E402


def tree_of(root):
    root = Path(root)
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file() and not p.is_symlink()}


class StatesCase(unittest.TestCase):
    STORE = "dir"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.t = Path(self.tmp.name)
        (self.t / "store").mkdir()
        self.spec = ("dir:%s" if self.STORE == "dir" else "rclone:%s") % (self.t / "store")
        if self.STORE == "rclone" and not shutil.which("rclone"):
            self.skipTest("no rclone here")
        open_store(self.spec).init()
        self.store = open_store(self.spec)

    def tearDown(self):
        self.tmp.cleanup()

    def machine(self, n, name="run/x"):
        return Cache(name, home=self.t / ("home%d" % n))

    def fill(self, tree, files):
        for rel, data in files.items():
            p = Path(tree) / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(data if isinstance(data, bytes) else data.encode())

    def test_a_state_moves_between_machines(self):
        a, b = self.machine(1), self.machine(2)
        tree_a, note = a.prepare_rw(self.store, None)
        self.assertEqual(note, "new state")
        self.fill(tree_a, {"ckpt/latest.pt": os.urandom(300_000), "config.yaml": "seed: 1\n", "metrics/it_1.json": "{}", "run.sh": "#!/bin/sh\n"})
        (tree_a / "run.sh").chmod(0o755)
        (tree_a / "empty").mkdir()
        m1, info = a.snapshot(self.store)
        self.assertEqual((info["files"], info["uploaded"]), (4, 4))
        old = time.time_ns() - 10 ** 12
        os.utime(tree_a / "config.yaml", ns=(old, old))
        m1, _ = a.snapshot(self.store)
        tree_b, note = b.prepare_rw(self.store, m1, published=[m1])
        self.assertIn("fetched 4", note)
        self.assertEqual(tree_of(tree_b), tree_of(tree_a))
        self.assertTrue(os.access(tree_b / "run.sh", os.X_OK))
        self.assertTrue((tree_b / "empty").is_dir())
        self.assertEqual((tree_b / "config.yaml").stat().st_mtime_ns, old)      # modification times travel: tools here decide by them
        # b goes on: one file changes, one is added, one is removed; only the changes travel back
        self.fill(tree_b, {"ckpt/latest.pt": os.urandom(300_000), "metrics/it_2.json": '{"it": 2}'})
        (tree_b / "metrics/it_1.json").unlink()
        m2, info = b.snapshot(self.store)
        self.assertEqual(info["uploaded"], 2)
        self.assertEqual(a.prepare_rw(self.store, m1, published=[m1, m2])[1], "warm")
        tree_a, note = a.prepare_rw(self.store, m2, published=[m1, m2])
        self.assertIn("fetched 2", note)
        self.assertEqual(tree_of(tree_a), tree_of(tree_b))
        self.assertTrue(a.warm(m2))
        self.assertEqual(b.prepare_rw(self.store, m2, published=[m1, m2])[1], "warm")

    def test_excluded_files_stay_put(self):
        a, b = self.machine(1), self.machine(2)
        tree, _ = a.prepare_rw(self.store, None)
        self.fill(tree, {"keep.txt": "k", "rollouts/it_1/shard.bin": "big", "pilot.pid": "123", "sub/x.lock": "l", "a/__pycache__/m.pyc": "c", "w.tmp": "t"})
        ex = ["rollouts/*"]                                           # pid files, locks, temp files and caches are never part of a state
        m, info = a.snapshot(self.store, exclude=ex)
        self.assertEqual(info["files"], 1)
        tb, _ = b.prepare_rw(self.store, m, exclude=ex, published=[m])
        self.assertEqual(sorted(tree_of(tb)), ["keep.txt"])
        self.fill(tb, {"rollouts/local.bin": "mine", "keep.txt": "k2"})
        m2, _ = b.snapshot(self.store, exclude=ex)
        ta, _ = a.prepare_rw(self.store, m2, exclude=ex, published=[m, m2])
        self.assertEqual(tree_of(ta)["keep.txt"], b"k2")
        self.assertIn("rollouts/it_1/shard.bin", tree_of(ta))   # a's own excluded files were not deleted

    def test_unsaved_work_is_kept_or_moved_aside_never_deleted(self):
        a, b = self.machine(1), self.machine(2)
        tree, _ = a.prepare_rw(self.store, None)
        self.fill(tree, {"f": "v1"})
        m1, _ = a.snapshot(self.store)
        self.fill(tree, {"f": "v1 plus ten minutes of work", "g": "new"})     # the job was cut short here: nothing uploaded
        tree, note = a.prepare_rw(self.store, m1, published=[m1])
        self.assertIn("ahead", note)
        self.assertEqual(tree_of(tree)["f"], b"v1 plus ten minutes of work")
        # an uploaded but never published snapshot (the worker died before it could publish) counts as ahead too
        m_unpub, _ = a.snapshot(self.store)
        self.assertIn("ahead", a.prepare_rw(self.store, m1, published=[m1])[1])
        # meanwhile another machine continued from m1 and published m2: a's line is a fork, so it is moved aside
        tb, _ = b.prepare_rw(self.store, m1, published=[m1])
        self.fill(tb, {"f": "b's work"})
        m2, _ = b.snapshot(self.store)
        self.fill(tree, {"h": "more unsaved"})
        tree, note = a.prepare_rw(self.store, m2, published=[m1, m2])
        self.assertIn("fetched", note)
        self.assertEqual(tree_of(tree), {"f": b"b's work"})
        orphans = list(a.dir.glob("orphan-*"))
        self.assertEqual(len(orphans), 1)
        self.assertEqual(tree_of(orphans[0])["h"], b"more unsaved")
        self.assertNotEqual(m_unpub, m2)

    def test_linked_directory_is_used_in_place_and_never_moved(self):
        real = self.t / "runs" / "dmbook2"
        self.fill(real, {"ckpt": "c1", "log": "l"})
        a = self.machine(1)
        a.link_existing(real)
        m1, _ = a.snapshot(self.store)
        self.assertEqual(a.prepare_rw(self.store, m1, published=[m1])[0], real.resolve())
        b = self.machine(2)
        tb, _ = b.prepare_rw(self.store, m1, published=[m1])
        self.fill(tb, {"ckpt": "c2"})
        m2, _ = b.snapshot(self.store)
        self.fill(real, {"ckpt": "local edit by hand"})
        with self.assertRaisesRegex(StateError, "fleet state put"):
            a.prepare_rw(self.store, m2, published=[m1, m2])
        self.assertEqual((real / "ckpt").read_text(), "local edit by hand")

    def test_read_only_copies_are_separate_and_reuse_local_files(self):
        a = self.machine(1)
        tree, _ = a.prepare_rw(self.store, None)
        self.fill(tree, {"weights.bin": os.urandom(50_000), "notes": "n"})
        m1, _ = a.snapshot(self.store)
        self.fill(tree, {"weights.bin": os.urandom(50_000)})
        m2, _ = a.snapshot(self.store)
        ro, note = a.prepare_ro(self.store, m1)
        self.assertNotEqual(tree_of(ro)["weights.bin"], tree_of(tree)["weights.bin"])   # the reader has version 1 while the writer is at 2
        self.assertEqual(tree_of(ro)["notes"], b"n")
        self.assertEqual(a.prepare_ro(self.store, m1)[1], "warm")
        (ro / "notes").write_text("a reader scribbled here")
        self.assertIn("fetched", a.prepare_ro(self.store, m1)[1])                       # repaired
        self.assertEqual(tree_of(ro)["notes"], b"n")

    def test_a_moving_tree_is_not_saved(self):
        a, b = self.machine(1), self.machine(2)
        tree, _ = a.prepare_rw(self.store, None)
        self.fill(tree, {"steady": "s", "log": "x" * 1000})
        stop = threading.Event()

        def writer():
            i = 0
            while not stop.is_set():
                i += 1
                with open(tree / "log", "ab") as f:
                    f.write(b"line %d\n" % i)
        th = threading.Thread(target=writer)
        th.start()
        try:
            with self.assertRaisesRegex(StateError, "still writing"):
                a.snapshot(self.store)
        finally:
            stop.set()
            th.join()
        m, info = a.snapshot(self.store)                              # once the writer is gone it is saved, whole
        tb, _ = b.prepare_rw(self.store, m, published=[m])
        self.assertEqual(tree_of(tb), tree_of(tree))

    def test_a_job_gets_a_real_directory_and_it_comes_back(self):
        a = self.machine(1)
        job = self.t / "checkout" / "autoresearch" / "orderfog" / "state"
        tree, note = a.prepare_rw(self.store, None, mount=job)
        self.assertEqual((tree, job.is_dir(), states.is_link(job)), (job, True, False))
        self.fill(job, {"best.json": "{}"})
        m1, _ = a.snapshot(self.store, tree=job)
        a.release_rw(job)
        self.assertFalse(job.exists())
        self.assertEqual(tree_of(a.rw_tree()), {"best.json": b"{}"})
        other = self.t / "checkout2" / "autoresearch" / "orderfog" / "state"   # the next job on this machine, in another checkout: warm
        tree, note = a.prepare_rw(self.store, m1, mount=other, published=[m1])
        self.assertEqual((note, tree_of(other)), ("warm", {"best.json": b"{}"}))
        self.fill(other, {"best.json": '{"better": 1}'})              # ... and the machine reboots here: nothing saved, nothing moved back
        third = self.t / "checkout3" / "state"
        tree, note = a.prepare_rw(self.store, m1, mount=third, published=[m1])
        self.assertIn("ahead", note)                                  # the work the cut-short job left is found and continued
        self.assertEqual(tree_of(third), {"best.json": b'{"better": 1}'})
        self.assertFalse(other.exists())
        states.bring_home_under(self.t / "checkout3", home=self.t / "home1")   # what a worker does before it cleans a checkout
        self.assertFalse(third.exists())
        self.assertEqual(tree_of(a.rw_tree()), {"best.json": b'{"better": 1}'})
        busy = self.t / "checkout4" / "state"
        self.fill(busy, {"someone": "else"})
        with self.assertRaisesRegex(StateError, "not empty"):
            a.prepare_rw(self.store, m1, mount=busy, published=[m1])
        self.assertEqual(tree_of(a.rw_tree()), {"best.json": b'{"better": 1}'})

    def test_read_only_subset(self):
        a, b = self.machine(1), self.machine(2)
        tree, _ = a.prepare_rw(self.store, None)
        self.fill(tree, {"ckpt/latest.pt": os.urandom(100_000), "weights/it_00090/w.bin": "w90", "weights/it_00120/w.bin": "w120", "weights/it_00120/meta.json": "{}"})
        m, _ = a.snapshot(self.store)
        ro, note = b.prepare_ro(self.store, m, only=["weights/it_00120/*"])
        self.assertEqual(sorted(tree_of(ro)), ["weights/it_00120/meta.json", "weights/it_00120/w.bin"])
        self.assertIn("fetched 2", note)
        self.assertEqual(b.prepare_ro(self.store, m, only=["weights/it_00120/*"])[1], "warm")
        full, _ = b.prepare_ro(self.store, m)
        self.assertEqual(len(tree_of(full)), 4)

    def test_after_a_gc_epoch_nothing_is_assumed_stored(self):
        a, b = self.machine(1), self.machine(2)
        tree, _ = a.prepare_rw(self.store, None)
        self.fill(tree, {"STOP": "", "f": "1"})
        m1, _ = a.snapshot(self.store)
        (tree / "STOP").unlink()
        m2, _ = a.snapshot(self.store)
        empty = blobs.blob_key(states.sha256_file(self.t / "store" / "FLEET_STORE").replace("x", "x")) if False else None
        gone = [k for k, _, size in self.store.list() if size == 0]
        self.store.new_epoch()                                         # what a gc does first ...
        self.store.delete(gone)                                        # ... before it deletes the blob no kept version needs
        self.fill(tree, {"STOP": ""})                                  # the same content comes back
        m3, info = a.snapshot(self.store)
        self.assertEqual(tree_of(b.prepare_rw(self.store, m3, published=[m3])[0]), {"STOP": b"", "f": b"1"})

    def test_corrupt_or_missing_blobs_are_refused(self):
        a, b = self.machine(1), self.machine(2)
        tree, _ = a.prepare_rw(self.store, None)
        self.fill(tree, {"f": "content"})
        m, _ = a.snapshot(self.store)
        sha = states.sha256_file(tree / "f")
        blob = self.t / "store" / blobs.blob_key(sha)
        blob.write_text("bit rot")
        with self.assertRaisesRegex(StoreError, "do not match their hash"):
            b.prepare_rw(self.store, m, published=[m])
        blob.unlink()
        with self.assertRaisesRegex(StoreError, "not in the store"):
            b.prepare_rw(self.store, m, published=[m])
        self.assertFalse((b.rw_tree() / "f").exists())
        a2 = self.machine(3)                                        # a fresh machine uploads it again from its copy: healed
        t3, _ = a2.prepare_rw(self.store, None)
        self.fill(t3, {"f": "content"})
        a2.snapshot(self.store)
        self.assertEqual(tree_of(b.prepare_rw(self.store, m, published=[m])[0]), {"f": b"content"})

    def test_an_unmounted_store_is_not_an_empty_store(self):
        gone = open_store(("dir:%s" if self.STORE == "dir" else "rclone:%s") % (self.t / "not-mounted"))
        a = self.machine(1)
        tree, _ = a.prepare_rw(self.store, None)
        self.fill(tree, {"f": "x"})
        with self.assertRaises(StoreUnavailable):
            a.snapshot(gone)
        self.assertFalse((self.t / "not-mounted" / "blobs").exists())

    def test_a_fork_is_never_continued_after_the_head_moved(self):
        x, y = self.machine(1), self.machine(2)
        tx, _ = x.prepare_rw(self.store, None, version=0)
        self.fill(tx, {"f": "v1"})
        m1, _ = x.snapshot(self.store)                                # published as version 1
        tx, _ = x.prepare_rw(self.store, m1, published=[m1], version=1)
        self.fill(tx, {"f": "x's line"})
        mx, _ = x.snapshot(self.store)                                # x saved, but lost its claim: never published
        ty, _ = y.prepare_rw(self.store, m1, published=[m1], version=1)
        self.fill(ty, {"f": "y's line"})
        m2, _ = y.snapshot(self.store)                                # version 2
        # a rollback to version 1 makes version 3 with version 1's content: x must not "continue" its abandoned line from there
        tx, note = x.prepare_rw(self.store, m1, published=[m1, m2, m1], version=3)
        self.assertIn("fetched", note)
        self.assertEqual(tree_of(tx), {"f": b"v1"})
        orphans = list(x.dir.glob("orphan-*"))                        # ... and x's saved-but-unpublished line is kept, not overwritten in place
        self.assertEqual([tree_of(o) for o in orphans], [{"f": b"x's line"}])

    def test_ahead_means_the_same_head_version(self):
        x = self.machine(1)
        tx, _ = x.prepare_rw(self.store, None, version=0)
        self.fill(tx, {"f": "v1"})
        m1, _ = x.snapshot(self.store)
        tx, _ = x.prepare_rw(self.store, m1, published=[m1], version=1)
        self.fill(tx, {"f": "saved, and the worker died before it could publish"})
        x.snapshot(self.store)
        tx, note = x.prepare_rw(self.store, m1, published=[m1], version=1)    # the head is where this copy started: go on from the copy
        self.assertIn("ahead", note)
        self.assertEqual(tree_of(tx)["f"], b"saved, and the worker died before it could publish")

    def test_an_interrupted_move_never_leaves_a_partial_tree_in_use(self):
        import errno
        a = self.machine(1)
        tree, _ = a.prepare_rw(self.store, None)
        self.fill(tree, {"one": "1", "two": "2", "three": "3"})
        m1, _ = a.snapshot(self.store)
        real_rename, real_copy = os.rename, shutil.copytree

        def other_volume(src, dst):
            if str(dst).endswith("mount"):
                raise OSError(errno.EXDEV, "Invalid cross-device link")
            return real_rename(src, dst)

        def disk_full(src, dst, **kw):
            os.makedirs(dst)
            shutil.copyfile(os.path.join(src, "one"), os.path.join(dst, "one"))
            raise OSError(errno.ENOSPC, "No space left on device")
        os.rename, shutil.copytree = other_volume, disk_full
        try:
            with self.assertRaises(OSError):
                a.prepare_rw(self.store, m1, mount=self.t / "job" / "mount", published=[m1], version=1)
        finally:
            os.rename, shutil.copytree = real_rename, real_copy
        self.assertFalse((self.t / "job" / "mount").exists())         # no partial tree under the name a job would use
        tree, note = a.prepare_rw(self.store, m1, mount=self.t / "job2" / "mount", published=[m1], version=1)
        self.assertEqual((note, sorted(tree_of(tree))), ("warm", ["one", "three", "two"]))

    def test_a_tree_that_cannot_be_moved_is_reported_not_swallowed(self):
        a = self.machine(1)
        job = self.t / "jobs" / "j1" / "work" / "data"
        tree, _ = a.prepare_rw(self.store, None, mount=job)
        self.fill(job, {"unsaved": "work"})
        real = states.move_tree
        states.move_tree = lambda s, d: (_ for _ in ()).throw(PermissionError("a file is open"))
        try:
            left = states.bring_home_under(self.t / "jobs" / "j1", home=self.t / "home1")
        finally:
            states.move_tree = real
        self.assertEqual(left, ["run/x"])                             # the caller keeps the directory
        self.assertEqual(states.bring_home_under(self.t / "jobs" / "j1", home=self.t / "home1"), [])
        self.assertEqual(tree_of(a.rw_tree()), {"unsaved": b"work"})

    def test_only_the_job_that_was_given_the_tree_moves_it_back(self):
        a = self.machine(1)
        old_mount, new_mount = self.t / "j1" / "data", self.t / "j2" / "data"
        a.prepare_rw(self.store, None, mount=old_mount)
        self.fill(old_mount, {"f": "1"})
        a.release_rw(old_mount)
        a.prepare_rw(self.store, None, mount=new_mount)               # (a second job has it now)
        a.release_rw(old_mount)                                       # the first job's late clean-up must not touch it
        self.assertTrue(new_mount.is_dir())
        with self.assertRaisesRegex(StateError, "nothing is saved"):
            a.snapshot(self.store, tree=old_mount)                    # and it cannot save "nothing" as a version either

    def test_a_path_that_changes_between_file_and_directory(self):
        a, b = self.machine(1), self.machine(2)
        ta, _ = a.prepare_rw(self.store, None)
        self.fill(ta, {"thing": "a file", "dir/inner": "x"})
        m1, _ = a.snapshot(self.store)
        tb, _ = b.prepare_rw(self.store, m1, published=[m1])
        (ta / "thing").unlink()
        shutil.rmtree(ta / "dir")
        self.fill(ta, {"thing/now-a-dir": "y", "dir": "now a file"})
        m2, _ = a.snapshot(self.store)
        tb, _ = b.prepare_rw(self.store, m2, published=[m1, m2])
        self.assertEqual(tree_of(tb), {"thing/now-a-dir": b"y", "dir": b"now a file"})

    def test_an_unreachable_store_changes_nothing_locally(self):
        real = self.t / "runs" / "r"
        self.fill(real, {"f": "v1"})
        a = self.machine(1)
        a.link_existing(real)
        m1, _ = a.snapshot(self.store)
        (self.t / "store" / "FLEET_STORE").rename(self.t / "store" / "gone")
        b = self.machine(2)
        with self.assertRaises(StoreUnavailable):
            b.prepare_rw(self.store, m1, published=[m1])
        self.assertFalse(b.load().get("materialising"))               # nothing was changed, so nothing is "interrupted"

    def test_verify_material(self):
        a = self.machine(1)
        tree, _ = a.prepare_rw(self.store, None)
        self.fill(tree, {"f": "content"})
        m, _ = a.snapshot(self.store)
        blob = self.t / "store" / blobs.blob_key(states.sha256_file(tree / "f"))
        blob.write_text("bitrot!")                                    # the same size, the wrong content
        a.snapshot(self.store)                                        # an ordinary save does not notice (same size) ...
        self.assertEqual(blob.read_text(), "bitrot!")
        self.store.push([(blobs.blob_key(states.sha256_file(tree / "f")), str(tree / "f"))], force=True)   # ... a repair overwrites
        self.assertEqual(blob.read_text(), "content")

    def test_names(self):
        for bad in ("Run/x", "/x", "x/", "a b", "../x", "", "a__b", "run/a__b"):
            with self.assertRaises(StateError):
                states.check_name(bad)
        self.assertEqual(states.safe(states.check_name("run/n9c_2026.11")), "run__n9c_2026.11")

    def test_link_at(self):
        target = self.t / "cache"
        self.fill(target, {"f": "x"})
        mount = self.t / "job" / "runs" / "n9c"
        states.link_at(mount, target)
        self.assertEqual((mount / "f").read_text(), "x")
        other = self.t / "cache2"
        other.mkdir()
        states.link_at(mount, other)                                # re-pointed, the old target untouched
        self.assertEqual(list(mount.iterdir()), [])
        self.assertTrue((target / "f").exists())
        busy = self.t / "job" / "runs" / "real"
        self.fill(busy, {"data": "d"})
        with self.assertRaisesRegex(StateError, "not empty"):
            states.link_at(busy, target)

    def test_store_listing_and_delete(self):
        a = self.machine(1)
        tree, _ = a.prepare_rw(self.store, None)
        self.fill(tree, {"f": "1", "g": "2"})
        a.snapshot(self.store)
        keys = [k for k, _, _ in self.store.list()]
        self.assertEqual(len(keys), 3)                               # two files and the manifest
        self.store.delete(keys[:1])
        self.assertEqual(len(self.store.list()), 2)
        first = self.store.epoch()
        self.store.new_epoch()
        self.assertNotEqual(self.store.epoch(), first)
        open_store(self.spec).init()                                  # a store that is made again is a new store
        self.assertNotIn(self.store.epoch(), (first, "1"))


class RcloneStatesCase(StatesCase):
    STORE = "rclone"


if __name__ == "__main__":
    unittest.main()
