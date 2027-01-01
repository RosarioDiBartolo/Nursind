"""Confirmed queue order, private-template continuity and fail-closed local guard tests."""
from copy import deepcopy
from pathlib import Path
import tempfile
import unittest

from core.workspace.medium_campaign import ledger
from core.workspace.medium_campaign.checks import Hold, check_assets, digest, encode, file_info
from core.workspace.medium_campaign.local import Paths
from core.workspace.medium_campaign.operator import next_batch
from core.workspace.medium_campaign.program import from_previous
from core.workspace.medium_campaign.qualification import live_exclusions


def lanes(prefix):
    table = {}
    for i, key in enumerate([b"x", b"y"], 1):
        d = digest(prefix+key)
        table[d[:32]] = dict(order=i, sha256=d, files={d[:32]+"-r0.png": d})
    return table


def private_program():
    pins = lanes(b"old")
    worker = f"pins={pins!r}\nexpected=2\nprint('MEDIUM9')\n".encode()
    cell = f"input v9 medium9.py {digest(worker)} 2 ingressi 2/2 100% {' '.join(pins)}"
    entry = encode(dict(cells=[dict(cell_type="markdown", source="PATR9 2 immagini"),
                               dict(cell_type="code", source=cell)]))
    files = {tag+".bin": {"sha256": p["sha256"], "size": 1} for tag, p in pins.items()}
    files["medium9.py"] = file_info(worker)
    return dict(dataset_version=10, previous_files=files, previous_cell=digest(cell.encode())), worker, entry


class QueueTest(unittest.TestCase):
    def test_pinned_sources_only(self):
        settings, worker, entry = private_program()
        make_code = from_previous(settings, worker, entry, entry_sha=digest(entry))
        pins = lanes(b"next")
        new_script, new_entry = make_code(pins)
        self.assertIn(b"MEDIUM10", new_script)
        self.assertIn(b"input v10 medium10.py", new_entry)
        self.assertIn(digest(new_script).encode(), new_entry)
        self.assertEqual((new_script, new_entry), make_code(pins))
        for bad, other in [(worker+b" ", entry), (worker, entry+b" ")]:
            with self.assertRaises(Hold):
                from_previous(settings, bad, other, entry_sha=digest(entry))
        with self.assertRaises(Hold):
            make_code(lanes(b"old"))
        settings["previous_cell"] = "0"*64
        with self.assertRaises(Hold):
            from_previous(settings, worker, entry, entry_sha=digest(entry))

    def test_many_batches_no_unapproved_or_singleton(self):
        queue = [f"{i:064x}-1" for i in reversed(range(32*23+1))]
        checksum = digest("\n".join(queue).encode())
        first = dict(number=4, kernel_version=10, dataset_version=9)
        history, lengths = [], []
        while True:
            data, keys = next_batch(history, queue, checksum, first)
            if not keys:
                break
            self.assertEqual(data["kernel_version"], 10+len(history))
            lengths.append(len(keys))
            history.append(dict(plan=dict(data, keys=keys, cell=str(len(history))),
                                history=list(ledger.STEPS), cleaned={"remaining": 0}, downloaded={},
                                prepared={"files": {}}, compared={"total": len(keys), "status": "ok"},
                                retired={"total": len(keys)}))
        self.assertEqual(lengths, [32]*22+[31, 2])
        with self.assertRaisesRegex(Hold, "unapproved_queue"):
            next_batch(history, queue[::-1], checksum, first)
        history[-1]["history"].pop()
        with self.assertRaisesRegex(Hold, "other_batch_pending"):
            next_batch(history, queue, checksum, first)
        with self.assertRaisesRegex(Hold, "singleton"):
            next_batch([], queue[:1], digest(queue[0].encode()), first)

    def test_binding_budget_and_remote_allowlist(self):
        settings, worker, entry = private_program()
        plan = dict(dataset_version=9, worker=digest(worker), entry=digest(entry))
        files = settings["previous_files"]
        private = {"entry.ipynb": file_info(entry), "mapping.local.json": file_info(b"{}")}
        info = dict(files=files, private=private, pins=lanes(b"old"))
        self.assertLess(check_assets(plan, info), 10000)
        wrong = deepcopy(info)
        wrong["files"]["mapping.local.json"] = private["mapping.local.json"]
        with self.assertRaisesRegex(Hold, "upload_allowlist"):
            check_assets(plan, wrong)
        with self.assertRaisesRegex(Hold, "result_limit"):
            check_assets(plan, info, bundle=dict(name="medium9-0123456789abcdef.zip",
                                               sha256="a"*64, size=65_000_000))
        private["mapping.local.json"]["size"] = 63_000_000
        with self.assertRaisesRegex(Hold, "reduce_batch_size"):
            check_assets(plan, info)

    def test_live_reservations_failures_and_pending(self):
        with tempfile.TemporaryDirectory() as tmp:
            paths = Paths(Path(tmp).resolve())
            root = paths.medium
            key = "a"*64+"-1"
            (root/"gpu-reservations").mkdir(parents=True)
            (root/"worker.lock").touch()
            holds, failures = root/"gpu-holds.json", root/"failures.json"
            holds.write_bytes(b"[]")
            failures.write_bytes(b"{}")
            live_exclusions(paths, [key])
            claim = root/"gpu-reservations"/key
            claim.touch()
            with self.assertRaisesRegex(Hold, "live_hold"):
                live_exclusions(paths, [key])
            claim.unlink()
            holds.write_bytes(encode([key]))
            with self.assertRaises(Hold):
                live_exclusions(paths, [key])
            holds.write_bytes(b"[]")
            failures.write_bytes(encode({key.replace("-", ":"): 1}))
            with self.assertRaises(Hold):
                live_exclusions(paths, [key])
            failures.write_bytes(b"{}")
            receipt = root/"pages"/("a"*64)/"00001.json.gz"
            receipt.parent.mkdir(parents=True)
            receipt.touch()
            with self.assertRaisesRegex(Hold, "prior_receipt"):
                live_exclusions(paths, [key])
            live_exclusions(paths, [key], retiring=True)
            (receipt.parent/"t.part").touch()
            with self.assertRaisesRegex(Hold, "pending_artifacts"):
                live_exclusions(paths, [key], retiring=True)
