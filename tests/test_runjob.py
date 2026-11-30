"""The runner, through the same checks `fleet selftest` runs, plus the POSIX-only cases."""
import os
import signal
import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from fleetlib import selftest, sysinfo  # noqa: E402
from fleetlib.store import read_json  # noqa: E402


class RunnerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.t = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_selftest_checks(self):
        for name, fn in selftest.CHECKS:
            with self.subTest(name):
                d = self.t / name.replace(" ", "_").replace(":", "")
                d.mkdir()
                self.assertIsNone(fn(d))

    @unittest.skipIf(sysinfo.WINDOWS, "POSIX signals")
    def test_terminated_runner_kills_the_tree_and_writes_no_exit(self):
        d = self.t / "term"
        p = selftest.start_runner(d, [selftest.PY, "-c", selftest.TREE])
        self.assertTrue(selftest._wait_for(d / "work" / "child.pid"))
        time.sleep(0.3)
        child = int((d / "work" / "child.pid").read_text())
        os.kill(p.pid, signal.SIGTERM)  # a shutdown
        p.wait(timeout=60)
        time.sleep(0.5)
        self.assertIsNone(read_json(d / "exit.json"))  # so the worker reports the job lost, and it is queued again
        self.assertFalse(selftest.pid_alive(child))

    @unittest.skipIf(sysinfo.WINDOWS, "POSIX signals")
    def test_stop_reaches_a_child_whose_parent_ignores_term(self):
        d = self.t / "stubborn"
        code = "import signal,time\nsignal.signal(signal.SIGTERM, signal.SIG_IGN)\nopen('up','w').write('1')\ntime.sleep(300)"
        p = selftest.start_runner(d, [selftest.PY, "-c", code], stop_grace_s=1)
        self.assertTrue(selftest._wait_for(d / "work" / "up"))
        (d / "stop").write_text("stop")
        t0 = time.monotonic()
        p.wait(timeout=60)
        self.assertEqual(read_json(d / "exit.json")["reason"], "stopped")
        self.assertLess(time.monotonic() - t0, 30)

    def test_env_and_cwd(self):
        work = self.t / "here"
        ex, log = selftest.run_runner(self.t / "e", [selftest.PY, "-c", "import os; print(os.environ['FLEET_CPU'], os.path.basename(os.getcwd()))"],
                                      cwd=work, env={"FLEET_CPU": "7"})
        self.assertEqual((ex["code"], log.strip()), (0, "7 here"))


if __name__ == "__main__":
    unittest.main()
