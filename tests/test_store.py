"""The queue's git transactions on a bare repository: races, refusals, self-healing."""
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from fleetlib import store  # noqa: E402
from fleetlib.store import Queue, QueueError  # noqa: E402


def touch(name, text="x\n"):
    def fn(root):
        (root / "jobs" / name).write_text(text)
        return name
    return fn


def names(q):
    return q.read(lambda root: sorted(p.name for p in (root / "jobs").iterdir() if p.name != ".keep"))


class StoreTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.t = Path(self.tmp.name)
        self.remote = str(self.t / "q.git")
        store._git(["init", "-q", "--bare", self.remote])
        self.a = Queue(self.remote, "fleet-queue", self.t / "a", ident="a")
        self.b = Queue(self.remote, "fleet-queue", self.t / "b", ident="b")

    def tearDown(self):
        self.tmp.cleanup()

    def test_needs_init_and_init_once(self):
        with self.assertRaisesRegex(QueueError, "fleet init"):
            self.a.read(lambda r: None)
        self.a.init()
        with self.assertRaisesRegex(QueueError, "already exists"):
            self.b.init()
        self.assertEqual(self.b.read(lambda r: (r / ".gitattributes").read_text()), "* -text\n")

    def test_lost_race_retries(self):
        self.a.init()
        calls = []

        def fn(root):
            if not calls:
                self.b.txn(touch("from-b"), "b wins the race")  # another writer pushes between a's fetch and a's push
            calls.append(1)
            (root / "jobs" / "from-a").write_text("%s\n" % sorted(p.name for p in (root / "jobs").iterdir()))
        self.a.txn(fn, "a")
        self.assertEqual(len(calls), 2)
        self.assertEqual(self.a.retries, 1)
        self.assertEqual(names(self.b), ["from-a", "from-b"])
        self.assertIn("from-b", self.b.read(lambda r: (r / "jobs" / "from-a").read_text()))  # a's second try saw b's file

    def test_no_change_no_commit(self):
        self.a.init()
        self.a.txn(touch("one"), "one")
        head = self.a.head
        self.assertEqual(self.a.txn(touch("one"), "again"), "one")
        self.assertEqual((self.a.pushes, self.a.read(lambda r: None), self.a.head), (1, None, head))

    def test_push_refused_is_an_error_not_a_retry(self):
        self.a.init()
        hook = Path(self.remote) / "hooks" / "pre-receive"
        hook.write_text("#!/bin/sh\necho no pushes today >&2\nexit 1\n")
        hook.chmod(0o755)
        with self.assertRaisesRegex(QueueError, "refused"):
            self.a.txn(touch("x"), "x")
        self.assertEqual(self.a.retries, 0)

    def test_squash_and_writers_go_on(self):
        self.a.init()
        for i in range(3):
            self.a.txn(touch("j%d" % i), "j")
        self.b.txn(touch("b0"), "b")
        self.a.squash()
        count = store._git(["rev-list", "--count", "fleet-queue"], cwd=self.remote)[1].strip()
        self.assertEqual(count, "1")
        self.b.txn(touch("b1"), "b after squash")  # b's clone still has the old history
        self.assertEqual(names(self.a), ["b0", "b1", "j0", "j1", "j2"])

    def test_broken_clone_heals(self):
        self.a.init()
        self.a.txn(touch("one"), "one")
        (self.t / "a" / ".git" / "index.lock").write_text("")  # a git killed half way
        self.a.txn(touch("two"), "two")
        self.assertEqual(names(self.b), ["one", "two"])

    def test_corrupt_clone_is_not_mistaken_for_an_outage(self):
        self.a.init()
        self.a.txn(touch("one"), "one")
        self.b.txn(touch("two"), "two")                          # so a's next fetch has objects to unpack
        for obj in (self.t / "a" / ".git" / "objects").glob("??/*"):
            obj.chmod(0o644)
            obj.write_bytes(b"")                                   # a power cut left zero-length objects
        (self.t / "a" / ".git" / "config").write_text("")
        self.a.txn(touch("three"), "three")
        self.assertEqual(names(self.b), ["one", "three", "two"])

    def test_refuses_foreign_directory(self):
        self.a.init()
        foreign = self.t / "mine"
        store._git(["init", "-q", str(foreign)])
        (foreign / "precious.txt").write_text("keep me")
        with self.assertRaisesRegex(QueueError, "did not create"):
            Queue(self.remote, "fleet-queue", foreign).read(lambda r: None)
        plain = self.t / "plain"
        plain.mkdir()
        (plain / "file").write_text("x")
        with self.assertRaisesRegex(QueueError, "did not create"):
            Queue(self.remote, "fleet-queue", plain).read(lambda r: None)
        self.assertTrue((foreign / "precious.txt").exists())

    def test_git_env_of_the_caller_is_ignored(self):
        self.a.init()
        other = self.t / "other"
        store._git(["init", "-q", str(other)])
        (other / "precious.txt").write_text("keep me")
        old = dict(os.environ)
        os.environ.update({"GIT_DIR": str(other / ".git"), "GIT_WORK_TREE": str(other)})  # as inside a git hook
        try:
            self.a.txn(touch("one"), "one")
        finally:
            os.environ.clear()
            os.environ.update(old)
        self.assertTrue((other / "precious.txt").exists())
        self.assertEqual(names(self.b), ["one"])

    def test_two_processes_one_clone(self):
        self.a.init()
        code = ("import sys; sys.path.insert(0, %r)\nfrom fleetlib.store import Queue\nfrom pathlib import Path\n"
                "q = Queue(%r, 'fleet-queue', %r)\n"
                "for i in range(5):\n    q.txn(lambda root: (root / 'jobs' / ('%%s-%%d' %% (sys.argv[1], i))).write_text('x'), 'w')\n"
                % (str(Path(__file__).resolve().parent.parent), self.remote, str(self.t / "shared")))
        procs = [subprocess.Popen([sys.executable, "-c", code, n]) for n in ("p", "q", "r")]
        self.assertEqual([p.wait(timeout=120) for p in procs], [0, 0, 0])
        self.assertEqual(len(names(self.a)), 15)


if __name__ == "__main__":
    unittest.main()
