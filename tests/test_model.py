"""The queue's rules (design sections 3 and 4), on files in a temp folder: no git, no processes."""
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from fleetlib import model  # noqa: E402
from fleetlib.store import write_json  # noqa: E402

SHA = "a" * 40
REPO = "https://github.com/example/game.git"


def worker(name, cpu=8, ram=16, gpu=0, labels=(), dirs=(), refs=True, lease=False, state="live", seen=1000):
    cap = {"cpu": cpu, "ram_gb": ram, "gpu": gpu}
    return {"name": name, "labels": list(labels), "dirs": list(dirs), "refs": refs, "lease": lease, "capacity": cap, "free": dict(cap), "state": state,
            "desired": "run", "running": [], "beat": 1, "seen": seen}


class ModelTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        for d in ("jobs", "workers", "results"):
            (self.root / d).mkdir()
        write_json(self.root / "fleet.json", {"version": 1, "beat_s": 120, "stale_s": 900})
        self.st = model.State(self.root)
        self.n = 0

    def tearDown(self):
        self.tmp.cleanup()

    def job(self, **spec):
        self.n += 1
        spec.setdefault("cmd", "true")
        if spec.get("ref") or spec.get("ref_branch"):
            spec.setdefault("repo", REPO)
        spec.setdefault("name", "j%d" % self.n)
        j = model.new_job(spec, now=1000 + self.n)
        self.st.jobs[j["id"]] = j
        return j

    def names(self, me, **kw):
        kw.setdefault("ref_slots", 2)
        return [j["name"] for j in model.claimable(self.st, me, dict(me["capacity"]), **kw)]

    # ---- validation

    def test_bad_specs(self):
        for spec in ({"cmd": ""}, {"cmd": "x", "ref": "main", "repo": REPO}, {"cmd": "x", "ref": SHA, "dir": "main", "repo": REPO}, {"cmd": "x", "ref": SHA}, {"cmd": "x", "repo": REPO}, {"cmd": "x", "cwd": "/etc"}, {"cmd": "x", "cwd": "a/../.."},
                     {"cmd": "x", "cpu": 0}, {"cmd": "x", "bogus": 1}, {"cmd": "x", "env": {"A": 1}}, {"cmd": "x", "stop_file": "C:/x"}, {"cmd": []}):
            with self.assertRaises(model.BadJob, msg=str(spec)):
                model.new_job(spec)

    def test_records_from_other_programs(self):
        import json
        ok = model.new_job({"cmd": "x"})
        old_client = {k: v for k, v in ok.items() if k not in ("check", "lease", "pin")}   # written before those fields existed
        newer = dict(ok, id=ok["id"] + "2", some_future_field=1)
        for name, rec in ((ok["id"], old_client), (newer["id"], newer), ("poison", {"id": "poison", "state": "queued"}), ("typed", dict(ok, id="typed", after="x")),
                          ("renamed", ok)):
            (self.root / "jobs" / (name + ".json")).write_text(json.dumps(rec))
        st = model.State(self.root)
        self.assertEqual(sorted(st.jobs), sorted([ok["id"], newer["id"]]))
        self.assertEqual((st.jobs[ok["id"]]["check"], st.jobs[ok["id"]]["pin"]), (None, None))
        self.assertEqual(sorted(st.bad), ["jobs/poison.json", "jobs/renamed.json", "jobs/typed.json"])
        model.claimable(st, worker("w"), {"cpu": 8, "ram_gb": 8, "gpu": 0})   # and the rules run on what was accepted
        (self.root / "fleet.json").write_text('{"version": 2}')
        with self.assertRaisesRegex(Exception, "update the fleet tool"):
            model.State(self.root)

    def test_movable_default(self):
        self.assertTrue(model.new_job({"cmd": "x", "ref": SHA, "repo": REPO})["movable"])
        self.assertFalse(model.new_job({"cmd": "x", "dir": "main"})["movable"])
        self.assertTrue(model.new_job({"cmd": "x", "dir": "main", "movable": True})["movable"])

    # ---- placement

    def test_order_priority_then_age(self):
        self.job(name="old")
        self.job(name="new")
        self.job(name="urgent", priority=5)
        self.assertEqual(self.names(worker("w")), ["urgent", "old", "new"])

    def test_capacity_and_backfill(self):
        self.job(name="big", cpu=6)
        self.job(name="big2", cpu=6)
        self.job(name="small", cpu=2)
        self.assertEqual(self.names(worker("w", cpu=8)), ["big", "small"])

    def test_labels_dirs_gpu_lease_refs(self):
        self.job(name="g", gpu=1)
        self.job(name="lab", needs=["run:x", "os:linux"])
        self.job(name="d", dir="main")
        self.job(name="l", lease=True)
        self.job(name="r", ref=SHA)
        self.assertEqual(self.names(worker("plain", refs=False)), [])
        self.assertEqual(self.names(worker("full", gpu=1, labels=["os:linux", "run:x"], dirs=["main"], lease=True)), ["g", "lab", "d", "l", "r"])
        self.assertEqual(self.names(worker("w"), ref_slots=0), [])

    def test_measured_ram(self):
        self.job(name="a", ram_gb=4)
        self.job(name="b", ram_gb=4)
        w = worker("w", ram=32)
        self.assertEqual(self.names(w, mem_free_gb=9, reserve_gb=4), ["a"])   # b: 4 + 4 > 9 - 4
        self.assertEqual(self.names(w, mem_free_gb=20, reserve_gb=4), ["a", "b"])
        self.assertEqual(self.names(w, mem_free_gb=None), ["a", "b"])

    def test_dependencies(self):
        a = self.job(name="a")
        b = self.job(name="b", after=[a["id"]])
        c = self.job(name="c", after=[b["id"]])
        self.assertEqual(self.names(worker("w")), ["a"])
        model.claim(a, "w", "t", 1)
        model.finish(a, 0, None, 2)
        self.assertEqual(self.names(worker("w")), ["b"])
        model.claim(b, "w", "t", 3)
        model.finish(b, 1, None, 4)
        model.fail_dependents(self.st, 5)
        self.assertEqual((c["state"], c["reason"]), ("failed", "dependency %s (failed)" % b["id"]))
        d = self.job(name="d", after=["nope"])
        model.fail_dependents(self.st, 5)
        self.assertEqual(d["state"], "failed")

    def test_pin(self):
        j = self.job(name="run", dir="main")
        model.claim(j, "pc", "t", 1)
        self.assertEqual(j["pin"], "pc")
        model.release_lost(j, 2, "reboot")
        self.assertEqual(j["state"], "queued")
        self.assertEqual(self.names(worker("mac", dirs=["main"])), [])
        self.assertEqual(self.names(worker("pc", dirs=["main"])), ["run"])

    # ---- lifecycle

    def test_finish_states(self):
        j = self.job()
        model.claim(j, "w", "t", 1)
        model.finish(j, 0, "check failed (exit 1)", 2)
        self.assertEqual(j["state"], "failed")
        j = self.job()
        model.claim(j, "w", "t", 1)
        j["cancel"] = True
        model.finish(j, 0, "stopped", 2)
        self.assertEqual(j["state"], "canceled")
        j = self.job()
        model.claim(j, "w", "t", 1)
        model.finish(j, 0, None, 2)
        self.assertEqual((j["state"], j["exit"]), ("done", 0))

    def test_lost_attempts(self):
        j = self.job(ref=SHA, max_attempts=2)
        model.claim(j, "w", "t", 1)
        model.release_lost(j, 2, "x")
        self.assertEqual((j["state"], j["attempt"]), ("queued", 1))
        model.claim(j, "w", "t", 3)
        model.release_lost(j, 4, "x")
        self.assertEqual(j["state"], "failed")
        k = self.job()
        model.claim(k, "w", "t", 1)
        model.give_back(k, 2)
        self.assertEqual((k["state"], k["attempt"]), ("queued", 0))

    def test_reap_movable_only(self):
        self.st.workers = {"a": worker("a"), "b": worker("b")}
        mv = self.job(name="mv", ref=SHA)
        pin = self.job(name="pin", dir="main")
        for j in (mv, pin):
            model.claim(j, "a", "t", 1)
        model.reap(self.st, set(), 5)
        self.assertEqual((mv["state"], pin["state"]), ("running", "running"))
        model.reap(self.st, {"a"}, 5)
        self.assertEqual((mv["state"], pin["state"]), ("queued", "running"))

    def test_retire(self):
        self.st.workers = {"a": worker("a", dirs=["main"]), "b": worker("b", dirs=["main"])}
        mv = self.job(name="mv", ref=SHA)
        run = self.job(name="run", dir="main")
        waiting = self.job(name="waiting", dir="main")
        child = self.job(name="child", after=[run["id"]])
        for j in (mv, run):
            model.claim(j, "a", "t", 1)
        waiting["pin"] = "a"
        model.retire(self.st, "a", 9)
        self.assertEqual([j["state"] for j in (mv, run, waiting, child)], ["queued", "failed", "failed", "failed"])
        self.assertEqual(self.st.workers["a"]["state"], "retired")
        self.assertIn("retired", model.cannot_host(mv, self.st.workers["a"]))
        model.retry(self.st, run, 2000, unpin=True)
        self.assertEqual((run["state"], run["pin"], child["state"]), ("queued", None, "queued"))
        self.assertEqual(self.names(self.st.workers["b"]), ["mv", "run"])

    def test_cancel(self):
        self.st.workers = {"a": worker("a")}
        q = self.job()
        r = self.job()
        model.claim(r, "a", "t", 1)
        model.cancel(self.st, q, 2)
        model.cancel(self.st, r, 2)
        self.assertEqual((q["state"], r["state"], r["cancel"]), ("canceled", "running", True))
        model.release_lost(r, 3, "gone")
        self.assertEqual(r["state"], "canceled")

    def test_gc_keeps_needed(self):
        a = self.job(name="a")
        b = self.job(name="b")
        c = self.job(name="c", after=[a["id"]])
        for j in (a, b):
            model.claim(j, "w", "t", 1)
            model.finish(j, 0, None, 2)
        self.assertEqual(model.gc(self.st, 1, 10 * 86400), [b["id"]])
        self.assertIn(a["id"], self.st.jobs)
        self.assertEqual(c["state"], "queued")

    def test_save_load_roundtrip(self):
        j = self.job(name="keep")
        gone = self.job(name="gone")
        self.st.workers["w"] = worker("w")
        self.st.set_log(j["id"], "hello\n")
        self.st.save()
        st2 = model.State(self.root)
        self.assertEqual(st2.jobs[j["id"]], j)
        self.assertEqual(st2.log(j["id"]), "hello\n")
        del st2.jobs[gone["id"]]
        st2.save()
        self.assertEqual(set(model.State(self.root).jobs), {j["id"]})
        self.assertEqual(model.State(self.root).find("keep")["id"], j["id"])
        self.assertFalse(write_json(self.root / "jobs" / (j["id"] + ".json"), j))  # unchanged record = unchanged file

    def test_elastic_cpu(self):
        self.job(name="wide", cpu=12, cpu_min=4)
        self.job(name="fixed", cpu=3)
        self.job(name="tail", cpu=8, cpu_min=1)
        got = model.claimable(self.st, worker("w", cpu=8), {"cpu": 8, "ram_gb": 16, "gpu": 0})
        self.assertEqual([(j["name"], j["_grant"]) for j in got], [("wide", 8)])                    # it takes what is free, up to what it can use
        got = model.claimable(self.st, worker("w", cpu=16), {"cpu": 16, "ram_gb": 16, "gpu": 0})
        self.assertEqual([(j["name"], j["_grant"]) for j in got], [("wide", 12), ("fixed", 3), ("tail", 1)])
        self.assertEqual(self.names(worker("small", cpu=3)), ["fixed"])                             # wide needs at least 4; fixed takes all three
        j = got[0]
        model.claim(j, "w", "t", 1)
        self.assertEqual(j["cpu_granted"], 12)
        with self.assertRaises(model.BadJob):
            model.new_job({"cmd": "x", "cpu": 2, "cpu_min": 3})

    def test_branch_following_jobs(self):
        j = self.job(name="round", ref_branch="autoresearch/orderfog-1")
        self.assertTrue(j["movable"])
        self.assertEqual(self.names(worker("norepo", refs=False)), [])
        self.assertEqual(self.names(worker("w")), ["round"])
        for bad in ({"cmd": "x", "ref": SHA, "ref_branch": "b", "repo": REPO}, {"cmd": "x", "ref_branch": "b", "dir": "main", "repo": REPO}, {"cmd": "x", "ref_branch": "a b", "repo": REPO}):
            with self.assertRaises(model.BadJob):
                model.new_job(bad)

    def test_a_work_feeds_itself(self):
        w = model.new_work("loop", {"cmd": "round {seq}", "cpu": 2}, by="george", until="test -f done", min_gap_s=0)
        self.st.works["loop"] = w
        self.assertEqual(len(model.feed(self.st, 100)), 1)
        self.assertEqual(model.feed(self.st, 101), [])                                             # one at a time: nothing more while it is live
        (j1,) = [j for j in self.st.jobs.values() if j["work"] == "loop"]
        self.assertEqual((j1["cmd"], j1["work_seq"], j1["cpu"], j1["by"]), ("round 1", 1, 2, "george"))
        model.claim(j1, "w", "t", 102)
        model.finish(j1, 0, None, 103)
        model.feed(self.st, 104)                                                                    # done: the next chunk exists at once
        j2 = self.st.jobs[w["live"][0]]
        self.assertEqual((j2["cmd"], w["seq"], w["done"]), ("round 2", 2, 1))
        model.claim(j2, "w", "t", 105)
        model.finish(j2, 0, None, 106)
        j2["work_done"] = True                                                                      # its `until` came true
        self.assertIn("finished", model.feed(self.st, 107)[0])
        self.assertEqual((w["finished"], w["live"]), (True, []))
        self.assertEqual(model.feed(self.st, 108), [])

    def test_a_work_pauses_itself_instead_of_looping_on_failures(self):
        w = self.st.works["w"] = model.new_work("w", {"cmd": "x"}, max_failures=2, min_gap_s=0)
        for n in (1, 2):
            model.feed(self.st, n)
            j = self.st.jobs[w["live"][0]]
            model.claim(j, "m", "t", n)
            model.finish(j, 1, None, n)
        notes = model.feed(self.st, 3)
        self.assertIn("paused: 2 job(s) in a row failed", notes[0])
        self.assertEqual(w["live"], [])
        self.assertEqual(model.feed(self.st, 4), [])
        w.update({"paused": None, "fails": 0})                                                     # `fleet work resume`
        model.feed(self.st, 5)
        j = self.st.jobs[w["live"][0]]
        model.cancel(self.st, j, 6)
        self.assertIn("was cancelled", model.feed(self.st, 7)[0])                                   # a cancel is a person saying stop

    def test_work_limits(self):
        w = self.st.works["many"] = model.new_work("many", {"cmd": "x {seq}"}, parallel=3, max_jobs=4, min_gap_s=0)
        model.feed(self.st, 1)
        self.assertEqual(len(w["live"]), 3)
        for i in list(w["live"]):
            model.claim(self.st.jobs[i], "m", "t", 2)
            model.finish(self.st.jobs[i], 0, None, 3)
        model.feed(self.st, 4)
        self.assertEqual((len(w["live"]), w["seq"], w["finished"]), (1, 4, False))
        model.claim(self.st.jobs[w["live"][0]], "m", "t", 5)
        model.finish(self.st.jobs[w["live"][0]], 0, None, 6)
        model.feed(self.st, 7)
        self.assertTrue(w["finished"])
        with self.assertRaisesRegex(model.BadJob, "one job at a time"):
            model.new_work("s", {"cmd": "x", "states": [{"name": "a/b", "path": "p", "mode": "rw"}]}, parallel=2)
        with self.assertRaises(model.BadJob):
            model.new_work("bad", {"cmd": ""})
        self.st.save()
        st2 = model.State(self.root)
        self.assertEqual(st2.works["many"]["seq"], 4)

    def test_a_work_whose_jobs_end_at_once_is_braked(self):
        w = self.st.works["spin"] = model.new_work("spin", {"cmd": "true"})            # the default: at most one job a minute
        made = 0
        for t in range(1000, 1300, 2):                                                 # a worker looks every 2 s for 5 minutes
            model.feed(self.st, t)
            for i in list(w["live"]):
                model.claim(self.st.jobs[i], "m", "t", t)
                model.finish(self.st.jobs[i], 0, None, t)
                made += 1
        self.assertEqual(made, 5)
        self.assertTrue(w["template"]["movable"])                                      # and its chunk is not tied to the first machine

    def test_old_job_records_of_a_work_are_dropped(self):
        w = self.st.works["long"] = model.new_work("long", {"cmd": "x"}, min_gap_s=0)
        w["keep_jobs"] = 5
        for t in range(1, 40):
            model.feed(self.st, t)
            j = self.st.jobs[w["live"][0]]
            model.claim(j, "m", "t", t)
            model.finish(j, 0, None, t)
        model.feed(self.st, 99)
        self.assertEqual((w["done"], len(self.st.jobs)), (39, 6))                      # the last five done, and the one queued

    def test_a_bad_work_record_cannot_stop_the_fleet(self):
        import json
        good = self.st.works["good"] = model.new_work("good", {"cmd": "x"}, min_gap_s=0)
        newer = self.st.works["newer"] = model.new_work("newer", {"cmd": "x"}, min_gap_s=0)
        newer["template"]["a_field_of_a_later_version"] = 1
        notes = model.feed(self.st, 5)
        self.assertEqual(len(good["live"]), 1)                                         # the good work goes on
        self.assertIn("cannot make its job", newer["paused"])                          # the bad one is paused, with the reason
        self.assertEqual(model.feed(self.st, 6), [])
        self.st.save()
        partial = {"name": "old", "template": {"cmd": "x"}, "live": []}                # a record written before some fields existed
        (self.root / "works" / "old.json").write_text(json.dumps(partial))
        (self.root / "works" / "junk.json").write_text(json.dumps({"name": "junk", "template": {"cmd": "x"}, "live": "no"}))
        st2 = model.State(self.root)
        self.assertEqual((st2.works["old"]["paused"], st2.works["old"]["parallel"]), (None, 1))
        self.assertIn("works/junk.json", st2.bad)
        model.feed(st2, 100)
        (self.root / "fleet.json").write_text(json.dumps({"version": 1, "beat_s": "1.5", "stale_s": -3}))
        st3 = model.State(self.root)
        self.assertEqual((st3.cfg["beat_s"], st3.cfg["stale_s"]), (120, 900))          # settings nobody can work with are ignored, and said
        self.assertEqual(len([b for b in st3.bad if b.startswith("fleet.json")]), 2)

    def test_retry_of_a_works_job(self):
        w = self.st.works["w"] = model.new_work("w", {"cmd": "x", "ref_branch": "loop", "repo": REPO}, max_failures=1, min_gap_s=0)
        model.feed(self.st, 1)
        j = self.st.jobs[w["live"][0]]
        model.claim(j, "m", "t", 1)
        j["ref"] = SHA                                                                 # the commit it ran at
        model.finish(j, 1, None, 2)
        model.feed(self.st, 3)
        self.assertTrue(w["paused"])
        model.retry(self.st, j, 4)                                                     # the retried job is the work's job again ...
        self.assertEqual((w["live"], j["ref"]), ([j["id"]], None))                     # ... and starts from its branch's head, not the old commit
        w.update({"paused": None, "fails": 0})
        model.feed(self.st, 5)
        self.assertEqual(len([x for x in self.st.jobs.values() if x["state"] != "failed"]), 1)   # no second job beside it
        model.claim(j, "m", "t", 6)
        model.finish(j, 0, None, 7)
        model.feed(self.st, 8)
        other = self.st.jobs[w["live"][0]]
        with self.assertRaisesRegex(ValueError, "already has its next job"):
            model.retry(self.st, j, 9)
        self.assertNotEqual(other["id"], j["id"])
        with self.assertRaisesRegex(model.BadJob, "one job at a time"):
            model.new_work("p", {"cmd": "x", "ref_branch": "loop", "repo": REPO}, parallel=2)

    def test_a_job_handed_back_for_ever_fails_in_the_end(self):
        j = self.job(ref_branch="loop")
        for n in range(model.MAX_HANDBACKS):
            model.claim(j, "m", "t", n)
            model.give_back(j, n, "the remote does not answer")
            self.assertEqual((j["state"], j["attempt"]), ("queued", 0))
        model.claim(j, "m", "t", 99)
        model.give_back(j, 99, "the remote does not answer")
        self.assertEqual(j["state"], "failed")
        self.assertIn("the remote does not answer", j["reason"])
        for bad in ("a..b", "a//b", "a/", "a.lock", "x/.hidden", "-x"):
            with self.assertRaises(model.BadJob, msg=bad):
                model.new_job({"cmd": "x", "ref_branch": bad, "repo": REPO})
        model.new_job({"cmd": "x", "ref_branch": "autoresearch/orderfog-20261101-0900", "repo": REPO})

    def test_a_job_that_asks_to_be_tried_later_is_not_a_failure(self):
        w = self.st.works["loop"] = model.new_work("loop", {"cmd": "x"}, max_failures=2, min_gap_s=60, retry_after_s=1800)
        t = 10_000
        for n in range(3):                                                             # a usage limit: three rounds in a row say "not now" (exit 75)
            model.feed(self.st, t)
            j = self.st.jobs[w["live"][0]]
            model.claim(j, "m", "t", t)
            model.finish(j, 75, None, t + 5)
            self.assertIn("tried again later", model.feed(self.st, t + 6)[0])
            self.assertEqual(model.feed(self.st, t + 600), [])                         # ... and nothing is made for half an hour
            t += 1806
        self.assertEqual((w["paused"], w["fails"], w["retries"], w["seq"]), (None, 0, 3, 3))
        model.feed(self.st, t)
        j = self.st.jobs[w["live"][0]]
        model.claim(j, "m", "t", t)
        model.finish(j, 0, None, t + 5)
        model.feed(self.st, t + 6)
        self.assertEqual(w["retries"], 0)

    def test_waiting_for_a_first_clone_is_not_counted_as_a_handback(self):
        j = self.job(ref=SHA)
        for n in range(60):
            model.claim(j, "m", "t", n)
            model.give_back(j, n, "still cloning x", count=False)
        self.assertEqual((j["state"], j["handbacks"]), ("queued", 0))

    def test_one_name_for_a_repository(self):
        key = "github.com/gsheng0/skinny-kingodm"
        for url in ("https://github.com/gsheng0/skinny-kingodm.git", "git@github.com:gsheng0/skinny-kingodm.git", "https://github.com/gsheng0/skinny-kingodm",
                    "ssh://git@github.com/gsheng0/Skinny-Kingodm/"):
            self.assertEqual(model.repo_key(url), key)
        self.assertEqual(model.repo_key("ssh://git@github.com:22/gsheng0/skinny-kingodm.git"), key)
        self.assertEqual(model.repo_key("HTTPS://GitHub.com/gsheng0/skinny-kingodm"), key)
        self.assertEqual(model.repo_key("file:///srv/git/game.git"), "/srv/git/game.git")
        self.assertEqual(model.repo_key("/srv/git/game.git"), "/srv/git/game.git")
        from fleetlib import worker
        self.assertNotEqual(worker.safe_key("host/a_b/c"), worker.safe_key("host/a/b_c"))
        self.assertEqual(model.repo_key("C:/Users/George/proj/x"), "C:/Users/George/proj/x")

    def test_idle(self):
        self.st.workers = {"busy": worker("busy", cpu=4), "spare": worker("spare", cpu=8), "gpu": worker("gpu", cpu=8, gpu=1)}
        self.st.workers["busy"]["free"]["cpu"] = 0
        self.job(name="needs-gpu", gpu=1)
        self.assertEqual(sorted(model.idle(self.st, 1000)), ["spare"])                              # gpu has a job to take, busy has no CPU
        self.assertEqual(model.idle(self.st, 1000 + 5000), {})                                      # nobody is live any more

    def test_why_waiting(self):
        now = 1000
        j = self.job(name="p", needs=["game:v9"], cpu=4)
        self.assertEqual(model.why_waiting(j, self.st, now), "no workers")
        self.st.workers["a"] = worker("a", cpu=8)
        self.assertIn("lacks label game:v9", model.why_waiting(j, self.st, now))
        self.st.workers["a"]["labels"] = ["game:v9"]
        self.st.workers["a"]["free"]["cpu"] = 2
        self.assertIn("needs cpu 4, 2 free", model.why_waiting(j, self.st, now))
        self.st.workers["a"]["free"]["cpu"] = 8
        self.assertIn("next", model.why_waiting(j, self.st, now))
        self.assertIn("last seen", model.why_waiting(j, self.st, now + 5000))
        k = self.job(name="k", after=[j["id"]])
        self.assertIn("after " + j["id"], model.why_waiting(k, self.st, now))


if __name__ == "__main__":
    unittest.main()
