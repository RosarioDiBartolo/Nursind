"""Memory-only failed transfer scenarios. No user inputs, API calls or files."""
from contextlib import redirect_stdout
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from io import StringIO
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from requests.exceptions import HTTPError

from core.workspace.medium_campaign import cli, held, kaggle, ledger, local, operator, program, quarantine as q, stages, transport
from core.workspace.medium_campaign.checks import Hold, check_assets, digest, encode, file_info, seal, worker_name
from test_medium_campaign_queue import lanes


def version(n, *, separated=False):
    keys = [f"{i:064x}-1" for i in (n*2, n*2+1)]
    plan = dict(number=n, dataset_version=n+1-int(separated), kernel_version=n-int(separated),
                owner="staff", dataset="test", kernel="control", kernel_id=88, revision=1,
                keys=keys, scope=digest("\n".join(keys).encode()))
    for k in ("producer", "archive", "reviews", "manifest", "exclusions", "selection", "runtime_code", "cell"):
        plan[k] = seal([n, k])
    if separated:
        plan["separated"] = True
    inputs = lanes(str(n).encode())
    mapping = {}
    for key, lane in zip(keys, inputs.values()):
        mapping[key] = dict(row=dict(sha256=key[:64], physical_page=1), sha256=next(iter(lane["files"].values())),
                            model=seal([key, "model"]), frame={"original_rgb_sha256": seal(key)})
    info = dict(files={tag+".bin": dict(sha256=v["sha256"], size=1) for tag, v in inputs.items()},
                pins=inputs, rasters=sorted(seal(k) for k in keys))
    if separated:
        info["models"] = sorted(v["model"] for v in mapping.values())
    program_bytes = f"pins={inputs!r}\nexpected=2\n".encode()
    plan["worker"] = digest(program_bytes)
    info["files"][worker_name(plan)] = file_info(program_bytes)
    body = "names="+repr([worker_name(plan)]*4)+"\n# 2 ingressi 2/2 100% "+plan["worker"]+" "+" ".join(inputs)
    entry = encode(dict(cells=[dict(cell_type="markdown", source="2 immagini"),
                               dict(cell_type="code", source=body)]))
    plan.update(cell=digest(body.encode()), entry=digest(entry))
    info["private"] = {"entry.ipynb": file_info(entry), "mapping.local.json": file_info(encode(mapping))}
    return dict(plan=plan, prepared=info, history=["prepared"], utc={"prepared": "fixture"}), mapping, program_bytes, entry


class QuarantineTest(unittest.TestCase):
    def setUp(self):
        self.prev, _, self.script, self.entry = version(8)
        self.prev.update(history=list(ledger.STEPS), cleaned=dict(remaining=0), compared=dict(total=2, status="ok"),
                         retired=dict(total=2), downloaded=dict(name="medium9-0123456789abcdef.zip", **file_info(b"zip")))
        self.row, self.mapping, _, _ = version(9)
        self.next = version(10, separated=True)[0]
        for r in (self.row, self.next):
            r["plan"].update(previous_files=self.prev["prepared"]["files"], previous_cell=self.prev["plan"]["cell"],
                             previous_bundle=self.prev["downloaded"])
        self.flags = dict.fromkeys(q.FLAGS, True)
        self.state = dict(dataset=9, kernel=8, cell=self.prev["plan"]["cell"], ready=True, status="COMPLETE",
                          available=999, reserved=0)
        self.row["upload_attempted"] = dict(approval=stages.ticket(self.row), preflight=self.state,
                                            authorization=seal("nonce"), **self.flags)
        self.row["history"].append("upload_attempted")
        self.row["utc"]["upload_attempted"] = "clock"
        self.flags["intent"] = q.approval(self.row, self.mapping)
        self.history = [self.prev, self.row]
        self.start(patch.object(local, "revalidate"))
        self.start(patch.object(local, "inspect_transit"))
        self.start(patch.object(q, "checked", return_value=encode(self.mapping)))
        self.start(patch.object(ledger, "load", side_effect=lambda *a: deepcopy(self.history)))
        self.save = self.start(patch.object(ledger, "save", side_effect=lambda _, rows: q.audit(rows[-1])))
        self.remove = self.start(patch.object(local, "remove_assets"))
        self.start(patch.object(q, "sleep"))
        self.start(patch.object(q, "monotonic", side_effect=iter(range(0, 1000, 16))))
        dt = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.start(patch.object(q, "datetime", wraps=datetime)).now.side_effect = (
            dt+timedelta(seconds=i) for i in range(0, 1000, 16))
        self.sdk = Mock(return_value=q.release(self.row))
        self.paths = SimpleNamespace(transit=Path("ram"))

    def start(self, obj):
        self.addCleanup(obj.stop)
        return obj.start()

    def isolate(self):
        q.isolate(self.paths, None, self.history, self.flags, self.sdk, Mock())

    def test_isolation_consumes_keys_once_but_not_remote_version(self):
        self.isolate()
        self.assertEqual(self.row["history"], list(q.STEPS))
        self.assertEqual(held.valid_keys(self.row), [])
        self.assertEqual([x.args[0] for x in self.sdk.call_args_list], ["inspect_quarantine"]*2)
        self.assertEqual(self.save.call_count, 2)
        self.isolate()
        self.assertEqual(self.sdk.call_count, 2)
        self.remove.assert_called_once()
        self.assertEqual(len(self.remove.call_args.args[1]), 5)
        queue = sum((row["plan"]["keys"] for row in [*self.history, self.next]), [])
        checksum = digest("\n".join(queue).encode())
        first = dict(number=8, dataset_version=9, kernel_version=8)
        settings, selected = operator.next_batch(self.history, queue, checksum, first)
        self.assertIs(operator.latest_release(self.history), self.prev)
        self.assertEqual(selected, self.next["plan"]["keys"])
        self.assertEqual((settings["dataset_version"], settings["kernel_version"]), (10, 9))
        self.assertEqual(worker_name(settings), "medium10_b10.py")
        check_assets(self.next["plan"], self.next["prepared"])
        ledger.compatible(self.history, self.next["plan"], self.next["prepared"])
        make = program.from_previous(settings, self.script, self.entry, entry_sha=digest(self.entry))
        script, entry = make(self.next["prepared"]["pins"])
        self.assertEqual(entry.count(b"medium10_b10.py"), 4)
        self.assertNotEqual(digest(script), self.row["plan"]["worker"])
        with self.assertRaises(Hold):
            program.verify_worker_name(settings, json.loads(entry)["cells"][1]["source"]+"\n# medium10.py")
        with self.assertRaises(Hold):
            stages.attempt(None, None, self.history, "upload", {}, self.sdk, Mock())
        self.assertIsNone(stages.ticket(self.row))

    def test_quarantine_does_not_weaken_receipt_or_collision_guards(self):
        self.isolate()
        for field in ("entry", "worker", "cell", "keys"):
            bad = deepcopy(self.next)
            bad["plan"][field] = self.row["plan"][field]
            with self.assertRaises(Hold):
                ledger.compatible(self.history, bad["plan"], bad["prepared"])
        for field in ("models", "rasters"):
            for value in next(iter(self.mapping.values()))["model"], self.row["prepared"]["rasters"][0]:
                bad = deepcopy(self.next)
                bad["prepared"][field][0] = value
                with self.assertRaises(Hold):
                    ledger.compatible(self.history, bad["plan"], bad["prepared"])
        for field in ("dataset_version", "kernel_version", "number", "separated"):
            bad = deepcopy(self.next)
            bad["plan"][field] = 100 if field != "separated" else False
            with self.assertRaises(Hold):
                ledger.compatible(self.history, bad["plan"], bad["prepared"])
        for field in ("reason", "release", "approval"):
            with patch.dict(self.row[q.PENDING], {field: "changed"}), self.assertRaises(Hold):
                q.audit(self.row)

    def test_interruption_needs_same_consent_and_no_new_mutation(self):
        self.remove.side_effect = OSError("interrupted")
        with self.assertRaises(OSError):
            self.isolate()
        self.assertEqual(self.row["history"][-1], q.PENDING)
        with self.assertRaises(Hold):
            ledger.compatible(self.history, self.next["plan"], self.next["prepared"])
        with self.assertRaises(Hold):
            stages.resume(None, None, self.history, self.sdk, None, Mock())
        with patch.dict(self.flags, intent="stale"), self.assertRaises(Hold):
            self.isolate()
        self.remove.side_effect = None
        self.isolate()
        self.assertEqual(self.row["history"][-1], q.TERMINAL)
        self.assertEqual(self.sdk.call_count, 4)
        self.assertEqual(q.checked.call_count, 1)

    def test_clock_change_never_publishes_invalid_claim(self):
        fixed = datetime(2026, 1, 1, tzinfo=timezone.utc)
        q.datetime.now.side_effect = [fixed, fixed+timedelta(seconds=14)]
        with self.assertRaisesRegex(Hold, "quarantine_clock"):
            self.isolate()
        self.save.assert_not_called()
        self.remove.assert_not_called()

    def test_only_exact_local_prefix_is_resumable(self):
        files = {"first": b"one", "second": b"two", "third": b"three"}
        present = {}
        stat = SimpleNamespace(st_nlink=1)
        with patch.object(local, "safe", lambda p: p), patch.object(Path, "exists", return_value=True), \
                patch.object(Path, "iterdir", lambda p: iter(p/k for k in present)), \
                patch.object(Path, "read_bytes", lambda p: present[p.name]), patch.object(Path, "stat", return_value=stat):
            local.check_prepare_prefix(self.paths, files)
            for name in files:
                present[name] = files[name]
                local.check_prepare_prefix(self.paths, files)
            stat.st_nlink = 2
            with self.assertRaises(Hold):
                local.check_prepare_prefix(self.paths, files)
            stat.st_nlink = 1
            present["first"] = b"changed"
            with self.assertRaises(Hold):
                local.check_prepare_prefix(self.paths, files)
            del present["first"]
            with self.assertRaises(Hold):
                local.check_prepare_prefix(self.paths, files)

    def test_cli_quarantine_requires_specific_flags_and_reread(self):
        argv = ["quarantine", "--intent", self.flags["intent"], "--json"]
        row = self.history[-1]
        with patch.object(cli, "run_lease"), patch.object(cli, "setup_logging"), self.assertLogs(level="INFO"), \
                patch.object(ledger, "load", return_value=self.history), redirect_stdout(StringIO()):
            self.assertEqual(cli.main(argv, sdk=self.sdk), 1)
            self.sdk.assert_not_called()
            self.assertEqual(cli.main(argv + ["--"+f.replace("_", "-") for f in q.FLAGS], sdk=self.sdk), 3)
            self.assertEqual(row["history"][-1], q.TERMINAL)
            self.assertEqual(self.sdk.call_count, 2)

    def test_missing_proof_or_changed_version_never_removes_inputs(self):
        for name in self.flags:
            with patch.dict(self.flags, {name: False}), self.assertRaises(Hold):
                self.isolate()
        with patch.dict(self.row, run_attempted={}), self.assertRaises(Hold):
            self.isolate()
        self.sdk.assert_not_called()
        self.sdk.side_effect = [q.release(self.row), {}]
        with self.assertRaisesRegex(Hold, "quarantine_changed"):
            self.isolate()
        self.remove.assert_not_called()
        self.save.assert_not_called()

    def test_no_remote_mutation_and_no_claim_for_late_successor(self):
        client = Mock()
        client.state.return_value = self.state
        self.assertEqual(transport.execute(client, "inspect_quarantine", self.row, self.paths), q.release(self.row))
        client.no_successor.assert_called_once_with(9)
        client.no_successor.side_effect = Hold("successor_exists")
        with self.assertRaisesRegex(Hold, "successor_exists"):
            transport.execute(client, "inspect_quarantine", self.row, self.paths)
        for action in ("upload", "preflight_upload", "launch", "preflight_launch"):
            client.state.return_value = dict(self.state, dataset=9 if action.endswith("upload") else 10)
            with patch.object(transport, "inspect_transit"), patch.object(transport, "live_exclusions"), \
                    self.assertRaisesRegex(Hold, "successor_exists"):
                transport.execute(client, action, self.next, self.paths)
        client.upload.assert_not_called()
        client.launch.assert_not_called()

    def test_explicit_version_absence_and_private_positive_control(self):
        adapter = kaggle.Kaggle(Mock(), self.row["plan"])
        ds = SimpleNamespace(versions=[SimpleNamespace(status="Ready", version_number=i) for i in (8, 9)],
                             owner_ref="staff", is_private=True, current_version_number=9)
        missing = HTTPError(response=SimpleNamespace(status_code=404))
        adapter.rpc = Mock(side_effect=[ds, missing])
        adapter.no_successor(9)
        self.assertEqual(adapter.rpc.call_args.kwargs, {"dataset_version_number": 10})
        for reply in (HTTPError(response=SimpleNamespace(status_code=401)), HTTPError(), SimpleNamespace()):
            adapter.rpc = Mock(side_effect=[ds, reply])
            with self.assertRaises(Hold):
                adapter.no_successor(9)
        for obj, attr, value in ((ds, "owner_ref", "other"), (ds, "is_private", False),
                                 (ds, "current_version_number", 10), (ds, "versions", []),
                                 (ds.versions[0], "version_number", 9),
                                 (ds.versions[0], "status", "Processing"), (ds.versions[0], "status", "Pending")):
            adapter.rpc = Mock(side_effect=[ds, missing])
            with patch.object(obj, attr, value), self.assertRaisesRegex(Hold, "dataset_frontier"):
                adapter.no_successor(9)

    def test_changed_authorization_or_late_rewrite_stops_before_persistence(self):
        for key in ("owner_only", "no_active_events", "persistence_checked"):
            with patch.dict(self.row["upload_attempted"], {key: False}), self.assertRaises(Hold):
                self.isolate()
        with patch.dict(self.row["upload_attempted"]["preflight"], reserved=1), self.assertRaises(Hold):
            self.isolate()
        self.sdk.assert_not_called()
        ledger.load.side_effect = lambda _: [self.prev, {"attempt": "changed"}]
        with self.assertRaisesRegex(Hold, "quarantine_changed"):
            self.isolate()
        self.save.assert_not_called()
        self.remove.assert_not_called()

    def test_repeated_quarantine_keeps_original_release_and_all_blocks(self):
        self.isolate()
        self.history.append(self.next)
        later = version(10, separated=True)[1]
        q.checked.return_value = encode(later)
        self.next["upload_attempted"] = dict(approval=stages.ticket(self.next), preflight=self.state,
                                             authorization=seal("new"), **self.flags)
        self.next["history"].append("upload_attempted")
        self.next["utc"]["upload_attempted"] = "clock2"
        self.flags["intent"] = q.approval(self.next, later)
        self.isolate()
        self.assertIs(operator.latest_release(self.history), self.prev)
        self.assertEqual(held.valid_keys(self.next), [])
        self.assertEqual(self.next["history"][-1], q.TERMINAL)
        queue = sum((row["plan"]["keys"] for row in self.history), []) + ["c"*64+"-1", "f"*64+"-1"]
        first = dict(number=8, dataset_version=9, kernel_version=8)
        new, _ = operator.next_batch(self.history, queue, digest("\n".join(queue).encode()), first)
        self.assertEqual((new["number"], new["dataset_version"], new["kernel_version"]), (11, 10, 9))
        self.assertEqual(worker_name(new), "medium10_b11.py")

    def test_status_is_partial_and_explicit_for_all_output_modes(self):
        self.isolate()
        for args in ([], ["--verbose"], ["--json"]):
            out = StringIO()
            with patch.object(cli, "run_lease"), patch.object(cli, "setup_logging"), self.assertLogs(level="INFO"), \
                    redirect_stdout(out):
                self.assertEqual(cli.main(["status", *args]), 3)
            self.assertIn("quarantined", out.getvalue())
            self.assertIn("unknown", out.getvalue())
            if "--json" in args:
                report = json.loads(out.getvalue())
                self.assertFalse(report["completed"])
                self.assertIsNone(report["receipts"])
                self.assertIsNone(report["intent"])
