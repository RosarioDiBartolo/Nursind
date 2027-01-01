"""Synthetic turnkey two-lane run. No production database, SDK, PDF or OCR."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import os
import subprocess
import sys
import tempfile
from time import sleep
import unittest
from unittest.mock import patch

from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease
from core.workspace.medium_campaign import cli, ledger, local
from core.workspace.medium_campaign.checks import Hold, check_plan, digest, file_info, seal
from core.workspace.medium_campaign.transport import execute


def packet(n=3):
    keys = sorted([f"{i:064x}-1" for i in range(n)])
    h = digest(b"synthetic")
    plan = dict(number=4, dataset_version=10, kernel_version=3, kernel_id=44, revision=8,
                owner="staff", dataset="private-test", kernel="control-test",
                keys=keys, scope=digest("\n".join(keys).encode()), previous_cell=digest(b"old"),
                previous_bundle=dict(name="medium9-0123456789abcdef.zip", **file_info(b"prior")),
                previous_files={"data.bin": file_info(b"old")})
    plan.update({k: h for k in ("archive", "reviews", "manifest", "exclusions", "producer", "cell",
                                "entry", "worker", "selection", "runtime_code")})
    return dict(plan=plan, worker="fake", entry="{}", selection={})


class MockClient:
    def __init__(self, plan):
        self.plan = plan
        self.live = dict(dataset=9, kernel=2, ready=True, reserved=0, available=9999,
                         cell=plan["previous_cell"], status="COMPLETE")
        self.sent = []
        self.failure = None

    def state(self):
        return dict(self.live)

    def verify_files(self, version, files):
        if self.failure == "inventory":
            raise Hold("changed")

    def output(self, version, previous=None, *, files=None):
        raw = b"dummy"
        return dict(name="medium10-0123456789abcdef.zip", **file_info(raw)), raw

    def upload(self, path, files):
        self.sent.append("upload")
        if self.failure == "before":
            raise TimeoutError("do-not-log")
        self.live["dataset"] += 1
        if self.failure == "upload":
            raise TimeoutError("do-not-log")

    def launch(self, entry):
        self.sent.append("launch")
        self.live.update(kernel=3, cell=self.plan["cell"], status="RUNNING")
        if self.failure == "launch":
            raise TimeoutError("do-not-log")


class CampaignTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.paths = local.Paths(Path(tmp.name).resolve())
        self.packet = packet()
        self.register = self.paths.campaign/"campagna.json"
        self.client = MockClient(self.packet["plan"])
        self.bundle = dict(total=3, digest=digest(b"receipts"))
        assets = {digest(k)[:32]+".bin": k for k in (b"a", b"b")}
        pins = {k[:-4]: dict(sha256=digest(v)) for k, v in assets.items()}
        assets["medium10.py"] = b"script"
        private = {"mapping.local.json": b"{}", "entry.ipynb": b"{}"}
        self.packet["plan"].update(entry=digest(b"{}"), worker=digest(b"script"))
        info = dict(files=local.manifest(assets), private=local.manifest(private), pins=pins, rasters=["one"])
        for module in ("local", "transport"):
            lamp = patch("core.workspace.medium_campaign."+module+".live_exclusions")
            lamp.start()
            self.addCleanup(lamp.stop)
        for attr, value in [("prepare", (info, {**assets, **private})), ("retire", self.bundle),
                            ("verify_published", None),
                            ("revalidate", None), ("compare", {"status": "ok", "total": 3})]:
            p = patch.object(local, attr, return_value=value)
            p.start()
            self.addCleanup(p.stop)

    def sdk(self, action, row):
        if action in ("upload", "launch"):
            saved = ledger.load(self.register)[-1]
            self.assertEqual(saved[saved["history"][-1]]["authorization"], seal(row["_permission"]))
            self.assertNotIn("_permission", self.register.read_text())
        return execute(self.client, action, row, self.paths)

    def go(self, *args, code=0, verifier=None):
        buf = StringIO()
        with redirect_stdout(buf):
            result = cli.main([*args, "--json"], root=self.paths.root, packet=self.packet, sdk=self.sdk,
                              verifier=verifier or (lambda _: self.bundle))
        self.assertEqual(result, code, buf.getvalue())
        self.assertNotIn("do-not-log", buf.getvalue())
        return json.loads(buf.getvalue())

    def send(self, action, report, code=0):
        return self.go(action, "--intent", report["intent"], "--owner-only", "--no-active-events",
                       "--persistence-checked", code=code)

    def test_end_to_end_and_read_only_resume(self):
        report = self.go("prepare")
        self.assertEqual(self.go("prepare"), report)
        self.go("upload", "--intent", report["intent"], code=1)
        self.send("launch", report, code=1)
        uploaded = self.send("upload", report)
        self.send("upload", report, code=1)
        running = self.send("launch", uploaded, code=2)
        self.assertEqual(running["stage"], "running")
        self.go("resume", code=2)
        self.client.live.update(status="COMPLETE")
        self.go("resume", verifier=lambda _: {}, code=1)
        self.assertEqual(self.go("status")["stage"], "downloaded")
        self.assertTrue(self.go("resume")["completed"])
        self.assertTrue(self.go("resume")["completed"])
        self.assertFalse(self.paths.transit.exists())
        self.assertEqual(self.client.sent, ["upload", "launch"])

    def test_interruption_after_remote_mutation(self):
        self.client.failure = "upload"
        self.send("upload", self.go("prepare"), code=1)
        self.assertEqual(self.go("status")["stage"], "upload_attempted")
        uploaded = self.go("resume")
        self.client.failure = "launch"
        self.send("launch", uploaded, code=1)
        self.assertEqual(self.go("resume", code=2)["stage"], "running")
        self.assertEqual(self.client.sent, ["upload", "launch"])

    def test_subprocess_rejects_replayed_attempt_on_both_interpreters(self):
        self.client.failure = "before"
        self.send("upload", self.go("prepare"), code=1)
        row = ledger.load(self.register)[-1]
        # A stale launch request must fail locally before constructing an SDK client.
        request = json.dumps(dict(action="launch", row=row)).encode()
        env = {**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1]/"src")}
        for python in (sys.executable, "python"):
            result = subprocess.run([python, "-B", "-m", "core.workspace.medium_campaign.child"],
                                    cwd=self.paths.root, input=request, env=env, capture_output=True,
                                    check=True, timeout=15)
            self.assertEqual(json.loads(result.stdout), {"error": "missing_intent"})

    def test_new_reservation_before_attempt_and_lost_receipt_before_cleanup(self):
        report = self.go("prepare")
        local.live_exclusions.side_effect = Hold("live_hold")
        self.assertEqual(self.send("upload", report, code=1)["reason"], "live_hold")
        self.assertFalse(self.client.sent)
        self.assertEqual(self.go("status")["stage"], "prepared")
        local.live_exclusions.side_effect = None
        self.send("launch", self.send("upload", report), code=2)
        self.client.live.update(status="COMPLETE")
        local.verify_published.side_effect = Hold("receipt_corruption")
        self.go("resume", code=1)
        self.assertEqual(len(list(self.paths.transit.iterdir())), 6)
        local.verify_published.side_effect = None
        self.assertTrue(self.go("resume")["completed"])

    def test_no_assumption_on_unseen_version(self):
        self.client.failure = "before"
        report = self.go("prepare")
        self.send("upload", report, code=1)
        self.assertEqual(self.go("resume", code=2)["waiting"], "upload_unresolved")
        self.send("upload", report, code=1)
        self.assertEqual(self.client.sent, ["upload"])

    def test_no_start_on_mismatch(self):
        report = self.go("prepare")
        self.client.failure = "inventory"
        self.send("upload", report, code=1)
        self.client.failure = None
        self.client.live.update(available=900)
        self.send("upload", report, code=1)
        self.client.live.update(available=901, dataset=7)
        self.send("upload", report, code=1)
        self.client.live.update(dataset=9)
        (self.paths.transit/(digest(b"a")[:32]+".bin")).write_bytes(b"changed")
        self.send("upload", report, code=1)
        self.assertEqual(self.client.sent, [])

    def test_contract_ledger_and_lock(self):
        self.assertEqual(self.go("status")["status"], "empty")
        self.go("prepare")
        for options in ([], ["--verbose"]):
            stream = StringIO()
            with redirect_stdout(stream):
                self.assertEqual(cli.main(["status", *options], root=self.paths.root), 0)
            self.assertEqual(len(stream.getvalue().splitlines()), 1)
            self.assertNotIn("keys", stream.getvalue())
        with run_lease(self.paths.campaign/"campagna.lock"):
            self.go("resume", code=1)
        self.register.write_bytes(self.register.read_bytes().replace(b"prepared", b"uploaded"))
        self.go("resume", code=1)

    def test_unknown_transit_survives(self):
        report = self.send("upload", self.go("prepare"))
        self.send("launch", report, code=2)
        self.client.live.update(status="COMPLETE")
        unknown = self.paths.transit/"other"
        unknown.write_text("unowned")
        self.go("resume", code=1)
        self.assertTrue(unknown.exists())
        self.assertEqual(self.go("status")["stage"], "compared")

    def test_valid_sizes_and_uniqueness(self):
        for n in (2, 3, 32):
            check_plan(packet(n)["plan"])
        for n in (0, 1, 33):
            with self.assertRaises(Hold):
                check_plan(packet(n)["plan"])
        p = packet()["plan"]
        p["keys"][1] = p["keys"][0]
        with self.assertRaises(Hold):
            check_plan(p)

    def test_next_batch_requires_clean_prior_receipt_and_distinct_population(self):
        uploaded = self.send("upload", self.go("prepare"))
        self.send("launch", uploaded, code=2)
        p = self.packet["plan"]
        p["number"] += 1
        self.go("prepare", code=1)
        self.client.live.update(status="COMPLETE")
        self.go("resume")
        first = ledger.load(self.register)[0]
        info, files = local.prepare.return_value
        info["files"]["medium11.py"] = info["files"].pop("medium10.py")
        files["medium11.py"] = files.pop("medium10.py")
        p.update(kernel_version=4, dataset_version=11, previous_cell=first["plan"]["cell"],
                 previous_bundle=first["downloaded"], previous_files=first["prepared"]["files"],
                 cell=digest(b"next"))
        self.assertEqual(self.go("prepare", code=1)["reason"], "key_already_attempted")
        p["keys"] = [f"{i:064x}-1" for i in range(10, 13)]
        p["scope"] = digest("\n".join(p["keys"]).encode())
        self.assertEqual(self.go("prepare", code=1)["reason"], "image_already_attempted")
        local.prepare.return_value[0]["rasters"] = ["two"]
        self.assertEqual(self.go("prepare")["stage"], "prepared")
        saved = ledger.load(self.register)
        self.assertEqual(len(saved), 2)
        self.assertEqual(saved[0], first)
        self.assertNotEqual(saved[0]["plan"]["scope"], saved[1]["plan"]["scope"])

    def test_default_info_heartbeat_and_no_fictitious_progress(self):
        with self.assertLogs("core.pipeline.progress", level="INFO") as logs:
            with progress_operation("Medium | waiting", total=2, interval=.01) as progress:
                progress.set_activity("attesa")
                sleep(.08)
                self.assertEqual(progress.done, 0)
        self.assertTrue(any("heartbeat" in s and "0/2" in s and "attesa" in s for s in logs.output))
