"""End to end: real worker processes (each with its own FLEET_HOME, as on separate machines), a bare repository as the queue, the real command line."""
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))
from fleetlib import blobs, model, sysinfo, worker as workermod  # noqa: E402
from fleetlib.store import Queue, _git  # noqa: E402

PY = sys.executable


@unittest.skipIf(sysinfo.WINDOWS, "the test jobs are sh command lines")
class FleetCase(unittest.TestCase):
    BEAT, STALE = 1, 4

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.t = Path(self.tmp.name)
        self.remote = str(self.t / "queue.git")
        _git(["init", "-q", "--bare", self.remote])
        Queue(self.remote, "fleet-queue", self.t / "init").init({"beat_s": self.BEAT, "stale_s": self.STALE, "cold_wait_s": 2, "writer_stale_s": self.STALE})
        self.store_dir = self.t / "store"
        blobs.open_store("dir:%s" % self.store_dir).init()
        self.procs = {}

    def tearDown(self):
        for name in list(self.procs):
            self.kill_machine(name)
        self.tmp.cleanup()

    def env(self, home):
        e = dict(os.environ)
        e.update({"FLEET_HOME": str(self.t / "home" / home), "FLEET_QUEUE": self.remote, "FLEET_WAIT_INTERVAL": "0.3", "FLEET_BY": "test", "PYTHONPATH": str(HERE),
                  "FLEET_STORE": "dir:%s" % self.store_dir})
        return e

    def cli(self, *args, home="client", cwd=None, ok=True):
        p = subprocess.run([PY, "-m", "fleetlib.cli"] + [str(a) for a in args], env=self.env(home), cwd=str(cwd or self.t), stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, timeout=120)
        out = p.stdout.decode()
        if ok:
            self.assertEqual(p.returncode, 0, out)
        return out.strip() if ok else (p.returncode, out)

    def submit(self, *args, **kw):
        return self.cli("submit", *args, **kw).splitlines()[0]

    def start_worker(self, name, home=None, **cfg):
        home = home or name
        base = self.t / "home" / home
        base.mkdir(parents=True, exist_ok=True)
        conf = {"name": name, "cpu": 2, "ram_gb": 64, "reserve_ram_gb": 0, "poll_s": 0.3}
        conf.update(cfg)
        (base / "worker.json").write_text(json.dumps(conf))
        with open(base / "worker.out", "ab") as out:
            p = subprocess.Popen([PY, "-m", "fleetlib.cli", "worker", "run"], env=self.env(home), cwd=str(self.t), stdout=out, stderr=subprocess.STDOUT)
        self.procs[home] = p
        return p

    def worker_out(self, home):
        return (self.t / "home" / home / "worker.out").read_text()

    def kill_machine(self, home):
        """Power cut: the worker, its runners and their jobs die without a word."""
        p = self.procs.pop(home, None)
        if p and p.poll() is None:
            p.kill()
            p.wait()
        for pidfile in (self.t / "home" / home / "workers").glob("*/jobs/*/runner.pid"):
            pid = int(pidfile.read_text())
            for victim in sysinfo.descendants(pid) + [pid]:
                try:
                    os.kill(victim, signal.SIGKILL)
                except OSError:
                    pass

    def job(self, job_id):
        return json.loads(self.cli("show", job_id))

    def until(self, job_id, states, seconds=40):
        states = (states,) if isinstance(states, str) else states
        t0 = time.monotonic()
        while True:
            j = self.job(job_id)
            if j["state"] in states:
                return j
            if time.monotonic() - t0 > seconds:
                self.fail("%s is %s (%s), wanted %s\n%s" % (job_id, j["state"], j["reason"], states, self.cli("status")))
            time.sleep(0.2)

    def until_worker(self, name, pred, seconds=30):
        t0 = time.monotonic()
        while True:
            w = {x["name"]: x for x in json.loads(self.cli("status", "--json"))["workers"]}.get(name)
            if w and pred(w):
                return w
            if time.monotonic() - t0 > seconds:
                self.fail("worker %s: %r" % (name, w))
            time.sleep(0.2)


class EndToEnd(FleetCase):
    def test_two_workers_share_the_queue_within_capacity(self):
        log = self.t / "spans.txt"
        self.start_worker("w1", cpu=2)
        self.start_worker("w2", cpu=1)
        cmd = 'echo "$FLEET_WORKER s $(date +%%s.%%N)" >> %s; sleep 1.2; echo "$FLEET_WORKER e $(date +%%s.%%N)" >> %s; echo ok {cpu}' % (log, log)
        ids = [self.submit("--name", "j%d" % i, "--", cmd) for i in range(7)]
        self.assertEqual(self.cli("wait", *ids, ok=False)[0], 0)
        events = sorted((float(t), w, k) for w, k, t in (l.split() for l in log.read_text().splitlines()))
        running, peak = {"w1": 0, "w2": 0}, {"w1": 0, "w2": 0}
        for _, w, k in events:
            running[w] += 1 if k == "s" else -1
            peak[w] = max(peak[w], running[w])
        self.assertEqual(peak, {"w1": 2, "w2": 1})
        self.assertIn("ok 1", self.cli("log", ids[0]))
        st = json.loads(self.cli("status", "--json"))
        self.assertEqual(st["idle"]["w1"]["cpu"], 2)

    def test_pipeline_failed_dependency_and_retry(self):
        self.start_worker("w1")
        flag = self.t / "flag"
        a = self.submit("--name", "a", "--", "echo A")
        b = self.submit("--name", "b", "--after", a, "--", "test -f %s" % flag)
        c = self.submit("--name", "c", "--after", "b", "--", "echo C")
        rc, out = self.cli("wait", a, b, c, ok=False)
        self.assertEqual(rc, 1, out)
        self.assertEqual([self.job(i)["state"] for i in (a, b, c)], ["done", "failed", "failed"])
        self.assertIn("dependency", self.job(c)["reason"])
        flag.write_text("")
        self.cli("retry", b)
        self.assertEqual(self.cli("wait", b, c, ok=False)[0], 0)
        rc, out = self.cli("submit", "--after", "nope", "--", "true", ok=False)
        self.assertNotEqual(rc, 0)

    def test_check_decides_success(self):
        self.start_worker("w1")
        bad = self.submit("--name", "liar", "--check", "false", "--", "echo exits zero after failing")
        good = self.submit("--name", "honest", "--check", "true", "--", "true")
        self.assertEqual(self.until(bad, model.TERMINAL)["state"], "failed")
        self.assertIn("check failed", self.job(bad)["reason"])
        self.assertEqual(self.until(good, model.TERMINAL)["state"], "done")

    def test_cancel_queued_and_running_and_clean_stop(self):
        self.start_worker("w1", cpu=1, dirs={"d": str(self.t)})
        code = "import os,time\nwhile not os.path.exists('STOP'): time.sleep(0.1)\nprint('saved a checkpoint')"
        run = self.submit("--name", "run", "--dir", "d", "--stop-file", "STOP", "--stop-grace", "20", "--", PY, "-c", code)
        queued = self.submit("--name", "queued", "--", "true")
        self.until(run, "running")
        self.cli("cancel", run, queued)
        self.assertEqual(self.job(queued)["state"], "canceled")
        j = self.until(run, model.TERMINAL)
        self.assertEqual((j["state"], j["exit"]), ("canceled", 0))
        self.assertIn("saved a checkpoint", self.cli("log", run))

    def test_timeout(self):
        self.start_worker("w1")
        j = self.submit("--timeout", "0.02", "--", "sleep 60")
        self.assertEqual(self.until(j, model.TERMINAL)["reason"], "timeout")

    def test_worker_restart_adopts_running_jobs(self):
        self.start_worker("w1")
        j = self.submit("--name", "long", "--", "sleep 4; echo finished")
        self.until(j, "running")
        self.cli("worker", "stop", "--leave", home="w1")
        self.assertEqual(self.procs["w1"].wait(timeout=20), 0)
        time.sleep(1)
        self.assertEqual(self.job(j)["state"], "running")
        self.start_worker("w1")
        done = self.until(j, model.TERMINAL)
        self.assertEqual((done["state"], done["attempt"]), ("done", 1))
        self.assertIn("finished", self.cli("log", j))
        self.assertIn("adopted job folder", self.worker_out("w1"))

    def test_job_that_ended_while_the_worker_was_down_is_reported(self):
        self.start_worker("w1")
        j = self.submit("--", "sleep 1; echo quick")
        self.until(j, "running")
        self.procs["w1"].send_signal(signal.SIGINT)  # Ctrl-C: the worker leaves, the job goes on
        self.assertEqual(self.procs["w1"].wait(timeout=20), 0)
        time.sleep(2.5)
        self.start_worker("w1")
        self.assertEqual(self.until(j, model.TERMINAL)["state"], "done")

    def test_lost_machine_movable_job_moves_pinned_job_waits(self):
        d = str(self.t)
        self.start_worker("w2", cpu=4, dirs={"d": d})
        self.until_worker("w2", lambda w: w["state"] == "live")
        self.cli("drain", "w2")  # so w1 takes both jobs first
        self.start_worker("w1", cpu=4, dirs={"d": d})
        mov = self.submit("--name", "mov", "--movable", "--", '[ "$FLEET_WORKER" = w1 ] && sleep 120; echo ran on $FLEET_WORKER')
        pin = self.submit("--name", "pin", "--dir", "d", "--", '[ "$FLEET_ATTEMPT" = 1 ] && sleep 120; echo attempt $FLEET_ATTEMPT')
        self.until(mov, "running")
        self.until(pin, "running")
        self.assertEqual(self.job(pin)["pin"], "w1")
        self.cli("resume", "w2")
        time.sleep(1)
        self.kill_machine("w1")
        j = self.until(mov, "done", 60)                       # w2 noticed w1's silence and reran the movable job
        self.assertEqual((j["worker"], j["attempt"]), ("w2", 2))
        self.assertEqual(self.job(pin)["state"], "running")  # nobody touches the pinned one
        self.assertIn("not seen", self.cli("status"))
        self.start_worker("w1", cpu=4, dirs={"d": d})        # the machine is back: it resolves its own job
        j = self.until(pin, "done", 60)
        self.assertEqual((j["worker"], j["attempt"]), ("w1", 2))
        self.assertIn("attempt 2", self.cli("log", pin))

    def test_stop_now_gives_jobs_back_without_using_an_attempt(self):
        self.start_worker("w1")
        j = self.submit("--attempts", "1", "--", "sleep 120")
        self.until(j, "running")
        self.cli("worker", "stop", "--now", home="w1")
        self.assertEqual(self.procs["w1"].wait(timeout=60), 0)
        job = self.job(j)
        self.assertEqual((job["state"], job["attempt"]), ("queued", 0))
        self.until_worker("w1", lambda w: w["state"] == "stopped")

    def test_drain_resume(self):
        self.start_worker("w1")
        self.until_worker("w1", lambda w: w["state"] == "live")
        self.cli("drain", "w1")
        j = self.submit("--", "true")
        time.sleep(2)
        self.assertEqual(self.job(j)["state"], "queued")
        self.assertIn("draining", self.cli("status"))
        self.cli("resume", "w1")
        self.until(j, "done")

    def test_retire_fails_pinned_work_and_stops_the_worker(self):
        self.start_worker("w1", dirs={"d": str(self.t)})
        self.start_worker("w2", dirs={"d": str(self.t)})
        self.until_worker("w2", lambda w: w["state"] == "live")
        self.cli("drain", "w2")
        marker = self.t / "pid"
        j = self.submit("--dir", "d", "--", "echo $$ > %s; sleep 120" % marker)
        k = self.submit("--movable", "--", '[ "$FLEET_WORKER" = w1 ] && sleep 120; true')
        self.until(j, "running")
        self.until(k, "running")
        out = self.cli("retire", "w1")
        self.assertIn("retired", out)
        self.assertEqual(self.job(j)["state"], "failed")
        self.assertIn("worker retired", self.job(j)["reason"])
        self.assertEqual(self.procs["w1"].wait(timeout=60), 0)  # the retired worker stopped its jobs and exited
        self.assertFalse(sysinfo._alive(int(marker.read_text())))
        self.cli("resume", "w2")
        self.assertEqual(self.until(k, "done")["worker"], "w2")
        self.cli("retry", "--unpin", j)
        self.until(j, "running")
        self.assertEqual(self.job(j)["worker"], "w2")
        self.cli("cancel", j)
        self.until(j, "canceled")

    def test_labels_from_directory_probes(self):
        runs = self.t / "runs"
        (runs / "alpha_20261128").mkdir(parents=True)
        self.start_worker("plain")
        self.start_worker("holder", probe_dirs={"run": str(runs)}, labels=["venv"])
        j = self.submit("--needs", "run:alpha_20261128,venv", "--", "echo $FLEET_WORKER")
        nobody = self.submit("--needs", "game:game-v99", "--", "true")
        self.assertEqual(self.until(j, "done")["worker"], "holder")
        self.assertIn("lacks label game:game-v99", self.cli("status"))
        self.assertEqual(self.job(nobody)["state"], "queued")

    def test_ref_jobs_run_in_clean_pool_checkouts(self):
        origin, clone = self.t / "game.git", self.t / "game"
        _git(["init", "-q", "--bare", str(origin)])
        _git(["clone", "-q", str(origin), str(clone)])
        (clone / "hello.txt").write_text("one\n")
        _git(["add", "-A"], cwd=clone)
        _git(["commit", "-q", "-m", "one"], cwd=clone)
        _git(["push", "-q", "origin", "HEAD:refs/heads/main"], cwd=clone)
        self.start_worker("w1", pool=1)                         # no clone, no config: the repository a job names is cloned on first use
        first = self.submit("--ref", "HEAD", "--", "cat hello.txt; echo junk > junk.txt; echo x >> hello.txt", cwd=clone)
        self.assertTrue(self.job(first)["movable"])
        (clone / "hello.txt").write_text("two\n")
        _git(["commit", "-qam", "two"], cwd=clone)
        rc, out = self.cli("submit", "--ref", "HEAD", "--", "true", cwd=clone, ok=False)
        self.assertNotEqual(rc, 0)
        self.assertIn("push it first", out)
        _git(["push", "-q", "origin", "HEAD:refs/heads/main"], cwd=clone)
        _git(["fetch", "-q", "origin"], cwd=clone)
        second = self.submit("--ref", "HEAD", "--", "test ! -e junk.txt && cat hello.txt", cwd=clone)
        self.assertEqual(self.cli("wait", first, second, "--log", ok=False)[0], 0)
        self.assertEqual(self.cli("log", first).strip(), "one")
        self.assertEqual(self.cli("log", second).strip(), "two")
        gone = self.submit("--ref", "HEAD", "--no-ref-check", "--", "true", cwd=self.make_unpushed(clone))
        self.assertIn("is it pushed", self.until(gone, "failed")["reason"])

    def make_unpushed(self, clone):
        (clone / "hello.txt").write_text("three\n")
        _git(["commit", "-qam", "three"], cwd=clone)
        return clone

    def test_a_name_used_twice(self):
        self.start_worker("same", home="m1")
        self.until_worker("same", lambda w: w["state"] == "live")
        other = self.start_worker("same", home="m2")            # another machine (another home) under the same name: refused
        self.assertNotEqual(other.wait(timeout=30), 0)
        self.assertIn("is in use by a worker on", self.worker_out("m2"))
        rc, out = self.cli("worker", "run", home="m1", ok=False)  # and twice in one home is refused at once
        self.assertNotEqual(rc, 0)
        self.assertIn("already running on this machine", out)
        self.assertIsNone(self.procs["m1"].poll())

    def test_worker_survives_bad_records_and_refused_pushes(self):
        self.start_worker("w1")
        self.until_worker("w1", lambda w: w["state"] == "live")
        q = Queue(self.remote, "fleet-queue", self.t / "poison")

        def poison(root):
            (root / "jobs" / "poison.json").write_text('{"id": "poison", "state": "queued"}')
            (root / "jobs" / "junk.json").write_text("not json")
            (root / "workers" / "ghost.json").write_text('{"name": "ghost", "capacity": 7}')
        q.txn(poison, "a record from some other program")
        hook = Path(self.remote) / "hooks" / "pre-receive"
        hook.write_text("#!/bin/sh\necho Internal Server Error >&2\nexit 1\n")
        hook.chmod(0o755)
        time.sleep(3)                                              # the worker's pushes are refused for a while
        hook.unlink()
        j = self.submit("--", "echo still here")
        self.assertEqual(self.until(j, model.TERMINAL)["state"], "done")
        self.assertIsNone(self.procs["w1"].poll())
        out = self.cli("status")
        self.assertIn("jobs/junk.json in the queue is not a valid record", out)
        self.assertIn("workers/ghost.json", out)

    def test_a_vanished_directory_hands_the_job_back_unpinned(self):
        d = self.t / "drive"
        d.mkdir()
        self.start_worker("w1", dirs={"d": str(d)})
        self.until_worker("w1", lambda w: "d" in w["dirs"])
        d.rmdir()                                                  # unplugged between the worker's record and the job's start
        j = self.submit("--dir", "d", "--attempts", "1", "--", "true")
        self.until_worker("w1", lambda w: "d" not in w["dirs"])
        time.sleep(1.5)
        job = self.job(j)
        self.assertEqual((job["state"], job["attempt"], job["pin"]), ("queued", 0, None), self.worker_out("w1"))
        self.assertIn("does not map dir d", self.cli("status"))
        d.mkdir()
        self.assertEqual(self.until(j, model.TERMINAL)["state"], "done")

    def test_submit_needs_the_double_dash(self):
        rc, out = self.cli("submit", "./gradlew", "test", "--cpu", "4", ok=False)
        self.assertNotEqual(rc, 0)
        j = self.submit("--cpu", "2", "--", "tool", "--cpu", "9", "--wait")
        job = self.job(j)
        self.assertEqual((job["cpu"], job["cmd"]), (2, ["tool", "--cpu", "9", "--wait"]))
        first, second = self.submit("--", "true"), self.submit("--", "true")
        self.assertLess(self.job(first)["queued"], self.job(second)["queued"])  # sub-second order

    def test_worker_needs_push_access(self):
        hook = Path(self.remote) / "hooks" / "pre-receive"
        hook.write_text("#!/bin/sh\nexit 1\n")
        hook.chmod(0o755)
        p = self.start_worker("w1")
        self.assertNotEqual(p.wait(timeout=30), 0)
        self.assertIn("refused", self.worker_out("w1"))

    def test_lease_jobs_take_turns_with_the_machine_lease(self):
        lease_py = Path(os.environ.get("FLEET_TEST_LEASE_PY") or "/nonexistent")   # e.g. <game repo>/autoresearch/tools/lease.py
        if not lease_py.exists():
            self.skipTest("set FLEET_TEST_LEASE_PY to a lease.py to run this")
        lease_dir = str(self.t / "lease")
        self.start_worker("w1", lease_cmd=[PY, str(lease_py), "run"], env={"STICKFRONT_LEASE_DIR": lease_dir})
        self.start_worker("nolease")
        env = dict(os.environ, STICKFRONT_LEASE_DIR=lease_dir)
        bench = subprocess.Popen([PY, str(lease_py), "run", "--purpose", "a loop's bench", "--", "sleep", "4"], env=env)  # what a loop does today
        time.sleep(1)
        t0 = time.time()
        j = self.submit("--lease", "--", "date +%s")
        done = self.until(j, "done", 60)
        self.assertEqual(done["worker"], "w1")                     # the worker without lease_cmd never takes it
        self.assertGreaterEqual(int(self.cli("log", j).split()[-1]), int(t0) + 2)  # it ran only after the bench let go of the lease
        self.assertIn("waiting for the machine lease", self.cli("log", j))
        bench.wait(timeout=30)

    def test_every_job_runs_exactly_once_under_contention(self):
        ran = self.t / "ran.txt"
        for n in ("w1", "w2", "w3"):
            self.start_worker(n, cpu=3)
        subs = [subprocess.Popen([PY, "-m", "fleetlib.cli", "submit", "--name", "s%02d" % i, "--", "sh", "-c", "echo $FLEET_JOB $FLEET_WORKER >> %s" % ran],
                                 env=self.env("client%d" % (i % 4)), cwd=str(self.t), stdout=subprocess.PIPE) for i in range(24)]  # four submitters at once
        ids = [p.communicate(timeout=120)[0].decode().strip() for p in subs]
        self.assertEqual(self.cli("wait", *ids, ok=False)[0], 0)
        lines = ran.read_text().split("\n")[:-1]
        self.assertEqual(sorted(l.split()[0] for l in lines), sorted(ids))
        self.assertEqual({self.job(i)["attempt"] for i in ids[:6]}, {1})
        self.assertGreater(len({l.split()[1] for l in lines}), 1)

    def test_gc(self):
        self.start_worker("w1")
        j = self.submit("--", "true")
        self.until(j, "done")
        self.assertIn("removed 0", self.cli("gc", "--days", "1"))
        self.assertIn("removed 1", self.cli("gc", "--days", "0", "--squash"))
        k = self.submit("--", "echo after the squash")
        self.until(k, "done")


COUNT = 'n=$(cat data/n 2>/dev/null || echo 0); echo $((n+1)) > data/n; echo "$FLEET_WORKER counted to $(cat data/n)"'


class StatesEndToEnd(FleetCase):
    """docs/plans/fleet/state.md: the work's state is not tied to a machine."""

    def count(self, *opts, state="--state"):
        return self.submit(state, "work/counter:data", "--needs", "sh", *opts, "--", COUNT)

    def stop_worker(self, name):
        self.cli("worker", "stop", home=name)
        self.assertEqual(self.procs.pop(name).wait(timeout=60), 0)

    def test_work_continues_on_another_machine(self):
        self.start_worker("m1")
        typo = self.submit("--state", "work/countr:data", "--", "true")
        first = self.count(state="--new-state")
        self.assertIn("m1 counted to 1", self.cli("wait", first, "--log"))
        second = self.count()
        self.assertIn("m1 counted to 2", self.cli("wait", second, "--log"))
        self.stop_worker("m1")                                       # the machine goes away; nobody moves anything
        self.start_worker("m2")
        third = self.count()
        out = self.cli("wait", third, "--log")
        self.assertIn("m2 counted to 3", out)
        self.assertIn("fetched 1 file", out)
        self.start_worker("m1")                                      # and back: m1 fetches what m2 did
        self.stop_worker("m2")
        fourth = self.count()
        self.assertIn("m1 counted to 4", self.cli("wait", fourth, "--log"))
        shown = self.cli("state", "show", "work/counter")
        self.assertIn("version 4", shown)
        self.assertEqual([l.split()[-1] for l in shown.splitlines()[1:]], [first, second, third, fourth])
        self.assertEqual(self.job(typo)["state"], "queued")           # a mistyped name does not quietly start a new state
        self.assertIn("work/countr does not exist", self.cli("status"))

    def test_one_writer_at_a_time_and_readers_see_a_fixed_version(self):
        self.start_worker("m1", cpu=4)
        self.start_worker("m2", cpu=4)
        first = self.count(state="--new-state")
        self.cli("wait", first)
        slow = 'n=$(cat data/n); sleep 2; echo $((n+1)) > data/n; echo "$FLEET_WORKER counted to $(cat data/n)"'
        writers = [self.submit("--state", "work/counter:data", "--needs", "sh", "--", slow) for _ in range(3)]
        time.sleep(1.5)
        running = [w for w in writers if self.job(w)["state"] == "running"]
        self.assertEqual(len(running), 1)                             # two machines, four free CPUs each, and still one at a time
        self.assertIn("waits for state work/counter (written by", self.cli("status"))
        reader = self.submit("--use", "work/counter:seen", "--needs", "sh", "--", "sleep 1; cat seen/n; test ! -w seen/x || true")
        old = self.submit("--use", "work/counter@1:seen", "--needs", "sh", "--", "cat seen/n")
        self.assertEqual(self.cli("wait", *writers, reader, old, ok=False)[0], 0)
        self.assertIn(self.cli("log", reader).split()[-1], ("1", "2", "3"))   # whatever was the version when it was claimed, whole
        self.assertEqual(self.cli("log", old).split()[-1], "1")
        self.assertIn("counted to 4", self.cli("log", writers[-1]))    # nothing was lost between the writers
        self.assertIn("v4", self.cli("state", "list"))

    def test_the_warm_machine_goes_first_and_a_cold_one_takes_over_when_it_is_busy(self):
        self.start_worker("m1", cpu=1, labels=["here"])
        first = self.count(state="--new-state")
        self.cli("wait", first)
        self.start_worker("m2", cpu=1)
        self.until_worker("m2", lambda w: w["state"] == "live")
        for _ in range(2):
            j = self.count()
            self.cli("wait", j)
            self.assertEqual(self.job(j)["worker"], "m1")             # both are free: it stays where its state is
        blocker = self.submit("--needs", "here", "--", "sleep 8")
        self.until(blocker, "running")
        self.assertEqual(self.job(blocker)["worker"], "m1")
        j = self.count()
        self.cli("wait", j)
        self.assertEqual(self.job(j)["worker"], "m2")                 # m1 is busy: m2 waits a moment, fetches it and goes on
        self.assertIn("m2 counted to 4", self.cli("log", j), self.worker_out("m2") + self.worker_out("m1") + self.cli("show", j))

    def test_a_lost_machine_costs_one_job_not_the_work(self):
        self.start_worker("m2")
        self.until_worker("m2", lambda w: w["state"] == "live")
        self.cli("drain", "m2")
        self.start_worker("m1")
        self.cli("wait", self.count(state="--new-state"))
        self.cli("wait", self.count())
        cmd = 'n=$(cat data/n); echo $((n+1)) > data/n; [ "$FLEET_WORKER" = m1 ] && sleep 120; echo "$FLEET_WORKER counted to $(cat data/n)"'
        j = self.submit("--state", "work/counter:data", "--needs", "sh", "--attempts", "3", "--", cmd)
        self.until(j, "running")
        time.sleep(1)
        self.cli("resume", "m2")
        self.kill_machine("m1")                                       # power cut in the middle of the job
        done = self.until(j, "done", 60)
        self.assertEqual((done["worker"], done["attempt"]), ("m2", 2))
        self.assertIn("m2 counted to 3", self.cli("log", j))          # from the last saved version, not from what m1 was doing
        self.start_worker("m1")                                       # m1 is back with a half-done copy that nobody will ever continue
        self.cli("drain", "m2")
        last = self.count()
        self.cli("wait", last)
        out = self.cli("log", last)
        self.assertIn("m1 counted to 4", out)
        self.assertIn("moved the local copy aside", out)              # ... kept, not deleted
        self.assertEqual(len(list((self.t / "home" / "m1" / "states" / "work__counter").glob("orphan-*"))), 1)

    def test_state_in_a_checkout_is_a_real_directory(self):
        origin, clone = self.t / "game.git", self.t / "game"
        _git(["init", "-q", "--bare", str(origin)])
        _git(["clone", "-q", str(origin), str(clone)])
        (clone / ".gitignore").write_text("state/\n")
        (clone / "bench.sh").write_text('test -d autoresearch/loop/state && test ! -L autoresearch/loop/state && test -z "$(git status --porcelain)" || exit 9\n'
                                        'n=$(cat autoresearch/loop/state/best 2>/dev/null || echo 0); echo $((n+1)) > autoresearch/loop/state/best; echo best $(cat autoresearch/loop/state/best)\n')
        _git(["add", "-A"], cwd=clone)
        _git(["commit", "-q", "-m", "one"], cwd=clone)
        _git(["push", "-q", "origin", "HEAD:refs/heads/main"], cwd=clone)
        for name in ("m1", "m2"):
            wclone = self.t / ("wgame-" + name)
            _git(["clone", "-q", str(origin), str(wclone)])
            self.start_worker(name, repos={str(origin): {"path": str(wclone)}}, pool=1)   # a clone this machine already has
        a = self.submit("--ref", "HEAD", "--new-state", "loop/x:autoresearch/loop/state", "--", "sh", "bench.sh", cwd=clone)
        self.assertIn("best 1", self.cli("wait", a, "--log"))
        first = self.job(a)["worker"]
        self.stop_worker(first)
        b = self.submit("--ref", "HEAD", "--state", "loop/x:autoresearch/loop/state", "--", "sh", "bench.sh", cwd=clone)
        out = self.cli("wait", b, "--log")
        self.assertIn("best 2", out)                                  # the stored best travelled to the other machine's checkout
        self.assertNotEqual(self.job(b)["worker"], first)

    def test_a_state_can_ask_for_a_kind_of_machine(self):
        self.start_worker("mac", labels=["gpu:mps"])
        self.cli("wait", self.count(state="--new-state"))
        self.cli("state", "set", "work/counter", "--needs", "gpu:cuda")
        j = self.count()
        time.sleep(4)
        self.assertEqual(self.job(j)["state"], "queued")
        self.assertIn("lacks label gpu:cuda (asked for by a state)", self.cli("status"))
        self.start_worker("pc", labels=["gpu:cuda"])
        self.assertIn("pc counted to 2", self.cli("wait", j, "--log"))

    def test_put_get_rollback_freeze_gc(self):
        src = self.t / "runs" / "old_run"
        (src / "ckpt").mkdir(parents=True)
        (src / "ckpt" / "latest.pt").write_bytes(os.urandom(200_000))
        (src / "n").write_text("41\n")
        (src / "pilot.pid").write_text("1234")
        self.assertIn("version 1", self.cli("state", "put", "work/counter", src, "--link", home="m1"))   # an existing directory becomes a state, in place
        self.start_worker("m1")
        self.cli("wait", self.count())
        self.assertEqual((src / "n").read_text(), "42\n")             # the job on that machine worked in the directory itself
        self.assertEqual((src / "pilot.pid").read_text(), "1234")
        self.stop_worker("m1")
        self.start_worker("m2")
        j = self.count()
        self.assertIn("m2 counted to 43", self.cli("wait", j, "--log"))
        self.assertFalse(list((self.t / "home" / "m2").rglob("pilot.pid")))   # pid files are not part of a state
        self.assertIn("is the content of version 1 again", self.cli("state", "rollback", "work/counter", "1"))
        out = self.t / "look"
        self.cli("state", "get", "work/counter", out)
        self.assertEqual((out / "n").read_text(), "41\n")
        self.cli("state", "get", "work/counter@3", self.t / "look3")
        self.assertEqual((self.t / "look3" / "n").read_text(), "43\n")
        before = len(blobs.open_store("dir:%s" % self.store_dir).list())
        self.assertIn("would delete", self.cli("state", "gc", "--keep", "1", "--days", "0", "--dry-run"))
        self.assertIn("deleted", self.cli("state", "gc", "--keep", "1", "--days", "0"))
        self.assertLess(len(blobs.open_store("dir:%s" % self.store_dir).list()), before)
        k = self.count()
        self.assertIn("m2 counted to 42", self.cli("wait", k, "--log"))  # the kept version is whole after the gc, and work goes on from it
        self.cli("state", "set", "work/counter", "--frozen")
        frozen = self.count()
        time.sleep(2)
        self.assertIn("is frozen", self.cli("status"))
        rc, out = self.cli("state", "put", "work/counter", src, ok=False)
        self.assertNotEqual(rc, 0)
        self.assertIn("frozen", out)
        self.cli("cancel", frozen)

    def test_one_runner_per_state_copy_on_a_machine(self):
        from fleetlib.store import try_lock
        self.start_worker("m1")
        self.cli("wait", self.count(state="--new-state"))
        lock_file = self.t / "home" / "m1" / "states" / "work__counter" / "writer.lock"
        held = try_lock(lock_file)                                   # an earlier job's runner (one that lost its claim) is still finishing
        j = self.count("--attempts", "1")
        time.sleep(4)
        job = self.job(j)
        self.assertEqual((job["state"], job["attempt"]), ("queued", 0), self.worker_out("m1"))   # handed back, no attempt used, nothing published
        self.assertIn("v1", self.cli("state", "list"))
        held.close()
        self.assertIn("m1 counted to 2", self.cli("wait", j, "--log", "--timeout", "2"))

    def test_verify_and_repair(self):
        self.start_worker("m1")
        self.cli("wait", self.count(state="--new-state"))
        self.assertIn("0 bad", self.cli("state", "verify", "work/counter", home="m1"))
        blob = next(p for p in (self.store_dir / "blobs").glob("*/*") if p.read_bytes() == b"1\n")
        blob.write_bytes(b"9\n")                                     # the same size, the wrong content
        rc, out = self.cli("state", "verify", "work/counter", home="m1", ok=False)
        self.assertEqual(rc, 1, out)
        self.assertIn("1 repaired, 0 bad", self.cli("state", "verify", "work/counter", "--repair", home="m1"))   # from m1's own copy
        self.assertEqual(blob.read_bytes(), b"1\n")

    def test_state_command_errors_are_messages(self):
        for args in (("state", "show"), ("state", "set", "--frozen"), ("state", "put", "run/a@7", self.t), ("state", "put", "a__b", self.t),
                     ("state", "get", "nope", self.t / "out"), ("state", "gc", "--keep", "0"), ("state", "rollback", "x", "abc")):
            rc, out = self.cli(*args, ok=False)
            self.assertNotEqual(rc, 0, args)
            self.assertNotIn("Traceback", out, args)
        self.assertEqual(json.loads(self.cli("status", "--json"))["states"], [])

    def test_gc_runs_alone(self):
        self.start_worker("m1")
        self.cli("wait", self.count(state="--new-state"))
        j = self.submit("--state", "work/counter:data", "--", "sleep", "6")
        self.until(j, "running")
        rc, out = self.cli("state", "gc", "--days", "0", ok=False)
        self.assertNotEqual(rc, 0)
        self.assertIn("jobs with states are running", out)
        self.cli("wait", j)


class WorksEndToEnd(FleetCase):
    """Standing works: the fleet keeps them running on whatever is idle, with nobody submitting jobs."""

    def works(self):
        return {w["name"]: w for w in json.loads(self.cli("status", "--json"))["works"]}

    def until_work(self, name, pred, seconds=60):
        t0 = time.monotonic()
        while True:
            w = self.works().get(name)
            if w and pred(w):
                return w
            if time.monotonic() - t0 > seconds:
                self.fail("work %s: %r\n%s" % (name, w, self.cli("status")))
            time.sleep(0.3)

    def test_a_work_runs_itself_across_machines_until_it_is_finished(self):
        self.start_worker("m1", cpu=2)
        out = self.cli("work", "add", "counter", "--gap", "0", "--new-state", "work/counter:data", "--needs", "sh", "--cpu", "1-8", "--until", 'test "$(cat data/n)" -ge 6',
                       "--", 'n=$(cat data/n 2>/dev/null || echo 0); echo $((n+1)) > data/n; echo "$FLEET_WORKER counted to $(cat data/n) with $FLEET_CPU cpu"')
        self.assertIn("queued", out)                                  # the first chunk exists as soon as the work does
        self.until_work("counter", lambda w: w["done"] >= 2)
        self.cli("worker", "stop", home="m1")                         # the machine leaves in the middle of the work
        self.assertEqual(self.procs.pop("m1").wait(timeout=60), 0)
        self.start_worker("m2", cpu=4)                                # another one appears: nobody tells it anything
        w = self.until_work("counter", lambda w: w["finished"])
        self.assertEqual((w["done"], w["seq"], w["live"]), (6, 6, []))
        logs = [self.cli("log", j["id"]) for j in json.loads(self.cli("list", "--all", "--json")) if j["work"] == "counter"]
        said = sorted(l.split("counted to ")[1].split()[0] for l in logs)
        self.assertEqual(said, ["1", "2", "3", "4", "5", "6"])        # every chunk continued from the one before, whichever machine ran it
        self.assertTrue(any("m1 counted" in l and "with 2 cpu" in l for l in logs))   # each took the CPUs its machine had free
        self.assertTrue(any("m2 counted" in l and "with 4 cpu" in l for l in logs))
        self.assertIn("IDLE", self.cli("status"))                     # finished: the machine is idle and status says so

    def test_a_failing_work_pauses_and_says_why(self):
        self.start_worker("m1")
        self.cli("work", "add", "broken", "--gap", "0", "--max-failures", "2", "--", "sh", "-c", "exit 3")
        w = self.until_work("broken", lambda w: w["paused"])
        self.assertIn("2 job(s) in a row failed", w["paused"])
        self.assertEqual(w["seq"], 2)                                 # two tries, not a night of them
        self.assertIn("PAUSED", self.cli("status"))
        time.sleep(2)
        self.assertEqual(self.works()["broken"]["seq"], 2)
        self.cli("work", "resume", "broken")
        self.until_work("broken", lambda w: w["seq"] >= 3)
        self.cli("work", "remove", "broken")
        self.assertEqual(self.works(), {})

    def test_fillers_use_what_is_left_and_yield_to_priority(self):
        self.start_worker("m1", cpu=2)
        self.cli("work", "add", "filler", "--gap", "0", "--priority", "-5", "--parallel", "2", "--", "sleep", "1.5")
        self.until_work("filler", lambda w: w["done"] >= 2)           # both CPUs are kept busy by the filler
        important = self.submit("--cpu", "2", "--", "echo", "important")
        done = self.until(important, "done", 30)                      # the next time CPUs free up they go to the job with priority
        self.assertEqual(done["worker"], "m1")
        self.cli("work", "pause", "filler")
        self.until_work("filler", lambda w: not w["live"])
        seq = self.works()["filler"]["seq"]
        time.sleep(2.5)
        self.assertEqual(self.works()["filler"]["seq"], seq)          # paused: nothing new is made

    def test_a_work_that_follows_its_branch(self):
        origin, clone = self.t / "game.git", self.t / "game"
        _git(["init", "-q", "--bare", str(origin)])
        _git(["clone", "-q", str(origin), str(clone)])
        (clone / "rounds.txt").write_text("")
        _git(["add", "-A"], cwd=clone)
        _git(["commit", "-q", "-m", "start"], cwd=clone)
        _git(["push", "-q", "origin", "HEAD:refs/heads/loop"], cwd=clone)
        for name in ("m1", "m2"):
            wclone = self.t / ("wgame-" + name)
            _git(["clone", "-q", str(origin), str(wclone)])
            self.start_worker(name, repos={str(origin): str(wclone)}, pool=1, cpu=1)
        # one round: do something, commit it, push the branch; the next round (on either machine) starts from that commit
        round_cmd = ('echo "round {seq} on $FLEET_WORKER" >> rounds.txt && git -c user.name=t -c user.email=t@t commit -qam "round {seq}" '
                     '&& git push -q origin HEAD:refs/heads/loop && sleep 1')
        self.cli("work", "add", "loop", "--gap", "0", "--follow", "loop", "--needs", "sh", "--max-jobs", "4", "--", round_cmd, cwd=clone)
        self.until_work("loop", lambda w: w["finished"], 90)
        _git(["fetch", "-q", "origin"], cwd=clone)
        text = _git(["show", "origin/loop:rounds.txt"], cwd=clone)[1]
        jobs = [j for j in json.loads(self.cli("list", "--all", "--json")) if j["work"] == "loop"]
        self.assertEqual([l.split()[1] for l in text.splitlines()], ["1", "2", "3", "4"],
                         "\n".join("%s %s %s %s\n%s" % (j["work_seq"], j["worker"], j["ref"], j["state"], self.cli("log", j["id"])) for j in jobs))
        jobs = [j for j in json.loads(self.cli("list", "--all", "--json")) if j["work"] == "loop"]
        self.assertEqual(len({j["ref"] for j in jobs}), 4)            # each job records the commit it ran at

    def test_a_work_survives_its_machine(self):
        self.start_worker("m2")
        self.until_worker("m2", lambda w: w["state"] == "live")
        self.cli("drain", "m2")
        self.start_worker("m1")
        self.cli("work", "add", "plain", "--gap", "0", "--max-jobs", "1", "--needs", "sh", "--", '[ "$FLEET_WORKER" = m1 ] && sleep 120; echo ran on $FLEET_WORKER')
        self.until_work("plain", lambda w: w["live"] and self.job(w["live"][0])["state"] == "running")
        self.cli("resume", "m2")
        time.sleep(1)
        self.kill_machine("m1")                                       # no ref, no state: still not tied to the machine that started it
        w = self.until_work("plain", lambda w: w["finished"], 60)
        self.assertEqual(w["last"]["worker"], "m2")

    def test_work_and_config_commands_refuse_nonsense(self):
        self.start_worker("m1")
        for args, want in ((("config", "beat_s", "soon"), "number of seconds"), (("config", "stal_s", "9"), "no setting"), (("config", "store", "ftp:x"), "store spec"),
                           (("work", "add", "w", "--after", "nope", "--", "true"), "no job matches"), (("work", "add", "w", "--cpu", "6-", "--", "true"), "--cpu"),
                           (("work", "add", "w", "--parallel", "2", "--follow", "b", "--repo", "/x.git", "--", "true"), "one job at a time"),
                           (("work", "add", "w", "--follow", "b", "--", "true"), "which repository"),
                           (("work", "add", "w", "--follow", "a..b", "--repo", "/x.git", "--", "true"), "branch name")):
            rc, out = self.cli(*args, ok=False)
            self.assertNotEqual(rc, 0, args)
            self.assertIn(want, out, args)
            self.assertNotIn("Traceback", out, args)
        self.cli("config", "cold_wait_s", "1.5")
        self.assertIn("1.5", self.cli("config"))
        self.cli("work", "add", "once", "--gap", "0", "--max-jobs", "1", "--", "true")
        self.until_work("once", lambda w: w["finished"])
        rc, out = self.cli("work", "resume", "once", ok=False)
        self.assertNotEqual(rc, 0)
        self.assertIn("is finished", out)
        self.cli("work", "add", "typo", "--gap", "0", "--until", "no-such-command-anywhere", "--", "true")
        w = self.until_work("typo", lambda w: w["paused"])            # a broken `until` is a failure, not "not finished" for ever
        self.assertIn("`until` command failed", w["paused"])
        self.cli("work", "add", "nobranch", "--gap", "0", "--follow", "no-such-branch", "--repo", str(self.t / "nowhere.git"), "--max-failures", "1", "--", "true")

    def test_init_with_a_store(self):
        remote = self.t / "q2.git"
        _git(["init", "-q", "--bare", str(remote)])
        env = self.env("client")
        env["FLEET_QUEUE"] = str(remote)
        del env["FLEET_STORE"]
        p = subprocess.run([PY, "-m", "fleetlib.cli", "init", "--store", "dir:%s" % self.store_dir], env=env, cwd=str(self.t), stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.assertEqual(p.returncode, 0, p.stdout.decode())
        out = subprocess.run([PY, "-m", "fleetlib.cli", "config"], env=env, cwd=str(self.t), stdout=subprocess.PIPE).stdout.decode()
        self.assertIn("dir:%s" % self.store_dir, out)

    def test_a_machine_joins_with_no_config(self):
        home = self.t / "home" / "fresh"
        home.mkdir(parents=True)
        self.cli("config", "store", "dir:%s" % self.store_dir)
        env = self.env("fresh")
        del env["FLEET_STORE"]                                        # the store comes from the queue's settings
        with open(home / "worker.out", "ab") as out:
            self.procs["fresh"] = subprocess.Popen([PY, "-m", "fleetlib.cli", "worker", "run"], env=env, cwd=str(self.t), stdout=out, stderr=subprocess.STDOUT)
        w = self.until_worker(workermod.default_config()["name"], lambda w: w["state"] == "live")
        self.assertTrue(w["store"])
        self.assertGreaterEqual(w["capacity"]["cpu"], 1)
        self.assertIn("has:git", w["labels"])
        j = self.submit("--new-state", "work/x:data", "--needs", "sh", "--", "echo hi > data/f")
        self.until(j, "done")


class InProcess(FleetCase):
    """Cases that need a hand inside the worker."""

    def worker(self, name="w1", **cfg):
        os.environ["FLEET_HOME"] = str(self.t / "home" / name)
        self.addCleanup(os.environ.pop, "FLEET_HOME", None)
        conf = workermod.default_config(name)
        conf.update({"cpu": 2, "ram_gb": 64, "reserve_ram_gb": 0, "poll_s": 0.3})
        conf.update(cfg)
        out = open(os.devnull, "w")
        self.addCleanup(out.close)
        w = workermod.Worker(conf, self.remote, out=out)
        self.addCleanup(lambda: [p.wait(timeout=30) for p in list(w.procs.values()) + w.ended])
        return w

    def finish_all(self, w):
        t0 = time.monotonic()
        procs = list(w.procs.values())
        while w.local and time.monotonic() - t0 < 30:
            w.scan()
            w.sync()
            time.sleep(0.1)
        for p in procs:
            p.wait(timeout=30)

    def test_a_claim_whose_push_landed_unseen_is_started_once(self):
        j = self.submit("--attempts", "1", "--", "echo once")
        w = self.worker()
        real = w.q.txn

        def twice(fn, message, **kw):  # the push lands, the answer is lost (a timeout), the transaction runs again
            real(fn, message, **kw)
            return real(fn, message, **kw)
        w.q.txn = twice
        w.sync()
        w.q.txn = real
        self.assertEqual(len(w.local), 1)
        self.finish_all(w)
        job = self.job(j)
        self.assertEqual((job["state"], job["attempt"]), ("done", 1))

    def test_crash_between_claim_and_start_requeues(self):
        j = self.submit("--", "echo second life")
        w = self.worker()
        w.start = lambda job: None  # the worker dies right after its claim was pushed
        w.sync()
        self.assertEqual(self.job(j)["state"], "running")
        w2 = self.worker()          # the restarted worker has no folder for it
        w2.sync()
        self.finish_all(w2)
        job = self.job(j)
        self.assertEqual((job["state"], job["attempt"]), ("done", 2))

    def test_a_worker_whose_name_was_taken_steps_aside(self):
        a = self.worker("a")
        a.sync()
        q = Queue(self.remote, "fleet-queue", self.t / "other")

        def take(root):
            st = model.State(root)
            st.workers["a"]["instance"] = "someone-else"
            st.save()
        q.txn(take, "another process under the same name")
        a.sync()
        self.assertTrue(a.leave)

    def test_push_timeout_keeps_the_claim(self):
        j = self.submit("--attempts", "1", "--", "echo once")
        w = self.worker()
        real = w.q.txn

        def lands_then_times_out(fn, message, **kw):
            real(fn, message, **kw)
            raise workermod.QueueUnreachable("git push timed out")
        w.q.txn = lands_then_times_out
        self.assertFalse(w.sync())
        w.q.txn = real
        w.sync()                                                   # the next sync recognises its own claim and starts the job
        self.assertEqual(len(w.local), 1)
        self.finish_all(w)
        job = self.job(j)
        self.assertEqual((job["state"], job["attempt"]), ("done", 1))

    def test_a_worker_that_just_claimed_is_not_reaped_on_an_old_look(self):
        a, b = self.worker("a"), self.worker("b")
        a.sync()
        b.sync()
        a.sync()                                                     # a has seen b's heartbeat ...
        a.watch["b"] = (a.watch["b"][0], time.monotonic() - 100)     # ... a long time ago, by its own clock
        j = self.submit("--movable", "--needs", "host:" + __import__("socket").gethostname().lower(), "--", "sleep", "2")
        b.cfg["labels"] = []
        a.mode = "drain"                                             # (so only b claims)
        b.sync()                                                     # b, idle until now, claims a job: its heartbeat moves
        self.assertEqual(self.job(j)["worker"], "b")
        a.sync()                                                     # a must look at what it has just read, not at its memory
        job = self.job(j)
        self.assertEqual((job["state"], job["worker"], job["attempt"]), ("running", "b", 1))
        self.finish_all(b)

    def test_observer_does_not_reap_on_a_stale_view(self):
        a = self.worker("a")
        a.sync()
        mono = time.monotonic()
        a.watch = {"b": (1, mono - 100)}
        self.assertEqual(a.lost_workers(4), {"b"})
        a.last_sync = mono - 1000   # ... but a itself was asleep: it has not been watching
        a.sync()
        self.assertEqual(a.lost_workers(4), set())

    def test_store_away_hands_the_job_back(self):
        marker = self.store_dir / "FLEET_STORE"
        w = self.worker(store="dir:%s" % self.store_dir)
        a = self.submit("--new-state", "work/x:data", "--attempts", "1", "--", "true")
        w.sync()
        self.finish_all(w)
        self.assertEqual(self.job(a)["state"], "done")
        marker.rename(self.store_dir / "unmounted")                   # the share is gone
        b = self.submit("--state", "work/x:data", "--attempts", "1", "--", "true")
        time.sleep(2.5)                                               # (this machine is warm, but give the cold rule its time anyway)
        w.sync()
        self.assertEqual(len(w.local), 1)
        self.finish_all(w)
        job = self.job(b)
        self.assertEqual((job["state"], job["attempt"]), ("queued", 0))  # not failed, no attempt used
        w.sync()
        self.assertEqual(len(w.local), 0)                             # and this worker leaves state jobs alone for a while
        (self.store_dir / "unmounted").rename(marker)
        w.store_pause = 0
        w.sync()
        self.finish_all(w)
        self.assertEqual(self.job(b)["state"], "done")

    def test_fresh_jobs_count_against_measured_ram(self):
        real = sysinfo.mem_free_gb
        sysinfo.mem_free_gb = lambda: 10.0
        self.addCleanup(setattr, sysinfo, "mem_free_gb", real)
        w = self.worker(cpu=8, reserve_ram_gb=2)
        first = self.submit("--ram", "5", "--", "sleep 1")
        w.sync()
        self.assertEqual(len(w.local), 1)
        second = self.submit("--ram", "5", "--", "true")   # 10 measured - 5 just started - 5 - 2 reserve < 0
        w.sync()
        self.assertEqual(self.job(second)["state"], "queued")
        for loc in w.local.values():
            loc.born -= 1000                                 # the first job is old now: its memory shows in the measurement
        w.sync()
        self.assertEqual(self.job(second)["state"], "running")
        self.finish_all(w)


if __name__ == "__main__":
    unittest.main()
