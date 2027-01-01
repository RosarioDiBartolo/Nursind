"""Synthetic local quarantine. The SDK, disk, live workspace and OCR are not used."""
from contextlib import contextmanager, nullcontext, redirect_stdout
from copy import deepcopy
from io import BytesIO, StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from zipfile import ZipFile
import gzip
import json
from time import sleep
import unittest

from core.workspace.medium_campaign import cli, held, ledger, local, operator, qualification, results, stages
from core.workspace.medium_campaign.checks import Hold, digest, encode, file_info, seal
from core.pipeline.progress import progress_operation


def batch(number):
    keys = [f"{i:064x}-1" for i in range(number*2, number*2+2)]
    mapping = {}
    for key in keys:
        model = digest(key.encode())
        mapping[key] = dict(member=model[:32]+"-r0.png", row=dict(key=key), binding={},
                            frame=dict(original_rgb_sha256=seal(key), rotation_ccw=0),
                            model=model, model_size=[4, 5])
    plan = dict(number=number, keys=keys, producer=seal("engine"), cell="cell")
    info = dict(pins={}, private={"mapping.local.json": file_info(encode(mapping))},
                files={}, rasters=[seal(k) for k in keys])
    bundle = dict(name="batch.zip", **file_info(encode(keys)))
    return dict(plan=plan, prepared=info, history=list(ledger.STEPS[:7]), downloaded=bundle, utc={}), mapping


def raw_prediction(item):
    return dict(angle=0, rgb_sha256=item["frame"]["original_rgb_sha256"],
                prediction=dict(model_rgb_sha256=item["model"], model_raster_px=item["model_size"]),
                runtime=dict(model="PP-OCRv6 Medium", providers=[["CUDAExecutionProvider"]]*2))


class FrameTests(unittest.TestCase):
    def setUp(self):
        self.row, self.mapping = batch(11)
        self.bad, self.good = self.row["plan"]["keys"]
        self.consent = held.approval(self.row, [self.bad])
        self.folder = Path("ram")
        self.target = self.folder/"raw-hold.zip"
        self.part = self.folder/"raw-hold.zip.part"
        self.data = {}
        self.paths = SimpleNamespace(campaign=self.folder, transit=self.folder, medium=self.folder)
        self.start(patch.object(held, "safe", lambda path: path))
        self.start(patch.object(local, "safe", lambda path: path))
        self.start(patch.object(qualification, "safe", lambda path: path))
        self.start(patch.object(Path, "exists", lambda p: p in self.data))
        self.start(patch.object(Path, "read_bytes", lambda p: self.data[p]))
        self.start(patch.object(Path, "stat", lambda p: SimpleNamespace(st_size=len(self.data[p]), st_nlink=1)))

        @contextmanager
        def write(p, mode):
            stream = BytesIO()
            stream.fileno = lambda: 5
            if mode == "ab":
                stream.write(self.data[p])
            else:
                self.assertEqual(mode, "xb")
                self.assertNotIn(p, self.data)
            yield stream
            self.data[p] = stream.getvalue()

        self.start(patch.object(Path, "open", write))
        os = self.start(patch.object(held, "os"))
        os.replace.side_effect = lambda a, b: self.data.update({b: self.data.pop(a)})

    def start(self, obj):
        self.addCleanup(obj.stop)
        return obj.start()

    def generate(self, row, mapping):
        key = row["plan"]["keys"][0]
        self.raw = gzip.compress(encode(raw_prediction(mapping[key])), mtime=0)
        files, entries = held.evidence(row, mapping, {key: self.raw})
        return lambda verify=False: held.publish(
            self.folder, row, files, entries, lambda info: row.update(isolation=info), verify_only=verify)

    def test_interrupted_prefix_recovery_append_and_corruption(self):
        run = self.generate(self.row, self.mapping)
        run()
        first = self.data.pop(self.target)
        held.audit(self.folder, [self.row])
        with self.assertRaises(Hold):
            run(verify=True)
        self.data[self.part] = b"unrelated"
        with self.assertRaises(Hold):
            run()
        self.assertEqual(self.data[self.part], b"unrelated")
        self.data[self.part] = first[:27]
        run()
        run(verify=True)
        self.assertEqual(first, self.data[self.target])
        self.row["history"] = list(ledger.STEPS)
        held.audit(self.folder, [self.row], complete=True)
        second, mapping = batch(12)
        second_run = self.generate(second, mapping)
        second_run()
        second_run(verify=True)
        held.audit(self.folder, [self.row, second], complete=True)
        changed = deepcopy(self.row)
        changed["isolation"]["archive"]["size"] += 1
        with self.assertRaisesRegex(Hold, "raw_hold_history"):
            held.audit(self.folder, [changed, second], complete=True)
        old = held._read(self.target)[0]
        self.assertEqual(len(old), 4)
        with ZipFile(BytesIO(first)) as original:
            for name in original.namelist():
                self.assertEqual(original.read(name), old[name])
        self.data[self.target] = held.pack(dict(old, extra=b"foreign"))
        with self.assertRaises(Hold):
            held.audit(self.folder, [self.row, second])
        with self.assertRaises(Hold):
            held.pack({"too_large": bytes(held.LIMIT)})

    def test_orphan_archive_and_unjournalled_model(self):
        run = self.generate(self.row, self.mapping)
        run()
        with self.assertRaises(Hold):
            held.audit(self.folder, [])
        self.row["isolation"]["entries"][self.bad]["model"] = seal("other")
        with self.assertRaisesRegex(Hold, "hold_identity"):
            held.audit(self.folder, [self.row])

    def test_cli_partial_cleaned_and_waiting_heartbeat(self):
        run = self.generate(self.row, self.mapping)
        run()
        self.row.update(history=list(ledger.STEPS),
                        retired=dict(total=1, read=1, no_text_recognized=0, held=1),
                        compared=dict(total=1, status="ok"))
        self.start(patch.object(cli, "setup_logging"))
        self.start(patch.object(cli, "safe", lambda path: path))
        self.start(patch.object(cli, "Paths", return_value=self.paths))
        self.start(patch.object(cli, "run_lease", return_value=nullcontext()))
        self.start(patch.object(ledger, "load", return_value=[self.row]))
        for options in ([], ["--verbose"], ["--json"]):
            buf = StringIO()
            with redirect_stdout(buf), self.assertLogs(level="INFO") as logs:
                status = cli.main(["resume", *options], root=self.folder)
            self.assertEqual(status, 3)
            self.assertTrue(any("sospese=1" in line for line in logs.output))
            self.assertEqual(len(buf.getvalue().splitlines()), 1)
            self.assertNotIn(self.bad, buf.getvalue())
            if "--json" in options:
                report = json.loads(buf.getvalue())
                self.assertEqual((report["stage"], report["status"], report["completed"]),
                                 ("cleaned", "partial", False))
            else:
                self.assertIn("held=1", buf.getvalue())
        with self.assertLogs(level="INFO") as logs:
            with progress_operation("Medium | waiting", total=2, interval=.01) as progress:
                progress.set_activity("attesa")
                sleep(.08)
        self.assertTrue(any("heartbeat" in s and "0/2" in s and "attesa" in s for s in logs.output))

    def test_only_exact_producer_rejection_after_binding(self):
        item = self.mapping[self.bad]
        value = raw_prediction(item)
        receipt = Mock()
        receipt.producer.return_value = "engine"
        receipt.normalize.side_effect = ValueError("word_out_of_frame")
        with self.assertRaises(results.OutsideFrame):
            results.normalize(receipt, item, value, seal("engine"))
        with self.assertRaisesRegex(Hold, "prediction_unbound"):
            results.normalize(receipt, item, dict(value, angle=90), seal("engine"))
        with self.assertRaisesRegex(Hold, "producer_changed"):
            results.normalize(receipt, item, value, seal("other"))
        receipt.normalize.side_effect = ValueError("word_out_of_frame_other")
        with self.assertRaises(ValueError) as err:
            results.normalize(receipt, item, value, seal("engine"))
        self.assertIs(type(err.exception), ValueError)
        receipt.normalize.side_effect = None
        receipt.validate.side_effect = ValueError("word_out_of_frame")
        with self.assertRaises(ValueError) as err:
            results.normalize(receipt, item, value, seal("engine"))
        self.assertIs(type(err.exception), ValueError)

    def test_resume_explicit_consent_and_no_second_submission(self):
        row = self.row
        receipt, storage = Mock(), Mock()
        storage.single_writer = nullcontext
        storage.compressed = encode
        receipt.destination.side_effect = lambda source: self.folder/source["key"]
        receipt.load_page.side_effect = lambda src: json.loads(self.data[receipt.destination(src)])
        receipt.archive.side_effect = lambda src, rec: self.data.update({receipt.destination(src): encode(rec)})
        self.start(patch.object(local, "runtime", return_value=(None, storage, receipt)))
        self.start(patch.object(local, "check_binding"))
        self.start(patch.object(local, "checked", side_effect=lambda p, info:
                   encode(self.mapping) if p.name.endswith(".json") else encode(row["plan"]["keys"])))
        self.start(patch.object(local, "verify_published"))
        self.start(patch.object(local, "cleanup", return_value=dict(remaining=0)))
        self.start(patch.object(local, "compare", return_value=dict(total=1, status="ok")))
        self.start(patch.object(ledger, "save", side_effect=lambda p, rows: held.audit(self.folder, rows)))

        def fetch(*args, originals):
            data = {k: raw_prediction(i) for k, i in self.mapping.items()}
            originals.update({k: gzip.compress(encode(v), mtime=0) for k, v in data.items()})
            return data

        def normalize(src, _, frame, pred, producer):
            if src["key"] == self.bad:
                raise ValueError("word_out_of_frame")
            return dict(use="diagnostic_only", outcome="read", layout={"pages": [{"words": [1]}]},
                        receipt_sha256=seal(src))

        self.start(patch.object(local, "results", side_effect=fetch))
        receipt.producer.return_value = "engine"
        receipt.normalize.side_effect = normalize
        receipt.validate.side_effect = lambda r, _: r
        sdk = Mock(side_effect=AssertionError)
        def run(pin, verify=lambda r: local.retire(self.paths, r, verify_only=True)):
            stages.resume(self.paths, None, [row], sdk, verify, Mock(), hold_frame=pin)

        for pin in (None, seal("wrong")):
            with self.assertRaisesRegex(Hold, "hold_consent_required"):
                run(pin)
        self.assertEqual(self.data, {})
        with self.assertRaisesRegex(Hold, "independent_reread_failed"):
            run(self.consent, lambda r: {})
        self.assertEqual(row["history"][-1], "downloaded")
        self.assertEqual(receipt.archive.call_count, 1)
        run(None)
        run(None)
        self.assertEqual(receipt.archive.call_count, 1)
        self.assertFalse(sdk.called)
        self.assertNotIn(self.folder/self.bad, self.data)
        self.assertEqual(held.valid_keys(row), [self.good])
        self.assertEqual((row["retired"]["total"], row["retired"]["held"]), (1, 1))
        self.assertEqual(row["history"][-1], "cleaned")
        self.assertEqual(held._read(self.target)[0]["11/"+self.mapping[self.bad]["member"][:32]+".json.gz"],
                         gzip.compress(encode(raw_prediction(self.mapping[self.bad])), mtime=0))

    def test_queue_consumes_entire_batch_and_holds_both_images(self):
        self.generate(self.row, self.mapping)()
        r = self.row
        r["history"] = list(ledger.STEPS)
        r["plan"].update(dataset_version=9, kernel_version=10)
        r.update(compared=dict(status="ok", total=1), cleaned=dict(remaining=0),
                 retired=dict(total=1, read=1, no_text_recognized=0, held=1,
                              hold_digest=seal(r["isolation"]["entries"])))
        rest = batch(14)[0]["plan"]["keys"]
        queue = r["plan"]["keys"] + rest
        first = dict(number=11, dataset_version=9, kernel_version=10)
        self.assertEqual(operator.next_batch([r], queue, digest("\n".join(queue).encode()), first)[1], rest)
        self.start(patch.object(ledger, "load", return_value=[r]))
        self.start(patch.object(local, "previous_images", return_value=(set(), set())))
        self.assertEqual(set(dict(qualification.isolated(self.paths))), {self.bad})
        rgb, model = local.blocked_images(self.paths, {}, None)
        self.assertEqual(rgb, {seal(self.bad)})
        self.assertEqual(model, {self.mapping[self.bad]["model"]})
        for attr in ("retired", "compared"):
            bad = deepcopy(r)
            bad[attr]["total"] = 2
            with self.assertRaises(Hold):
                held.valid_keys(bad)
        self.data[self.folder/"pages"/self.bad[:64]/"00001.json.gz"] = b"forbidden"
        with self.assertRaisesRegex(Hold, "held_receipt"):
            list(qualification.isolated(self.paths))
