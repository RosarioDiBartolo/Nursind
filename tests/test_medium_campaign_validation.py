"""Synthetic preflight, physical frame, lane integrity and receipt checks."""
from io import BytesIO
from pathlib import Path
import gzip
import json
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock
from zipfile import ZipFile

from PIL import Image

from core.workspace.medium_campaign import qualification, results
from core.workspace.medium_campaign.checks import Hold, digest, encode, file_info, seal
from core.workspace.medium_campaign.images import capture, partition
from core.workspace.medium_campaign.local import inspect_entry, write_once


def archive(items):
    output = BytesIO()
    with ZipFile(output, "w") as stream:
        for name, value in items.items():
            stream.writestr(name, value)
    return output.getvalue()


def sample(count):
    mapping, pngs = {}, {}
    plan = {"dataset_version": 10, "number": 2}
    for i in range(count):
        img = Image.new("RGB", (4, 7), (i, 1, 0))
        key = f"{i:064x}-1"
        frame = {"rotation_ccw": 90, "original_rgb_sha256": digest(img.tobytes()),
                 "layout_revision": "a", "original_raster_px": [4, 7]}
        mapping[key], pngs[key] = capture(plan, {}, {"geometry": frame}, img, frame)
    plan["keys"] = sorted(mapping)
    return plan, mapping, pngs


def output(pins, plan, *, partial=False):
    items, outputs = {}, {}
    for tag, lane in pins.items():
        data = archive({n.split("-r")[0]+".json.gz": gzip.compress(encode({"ok": True}))
                        for n in lane["files"]})
        items["result-"+tag+".zip"] = data
        outputs[tag] = digest(data)
    count = len(plan["keys"])
    cp = encode(dict(status="success", exit_codes=[0, int(partial)], total=count, completed=count,
                     inputs={t: p["sha256"] for t, p in pins.items()}, outputs=outputs,
                     started=list(outputs), version=10))
    items["medium10.json"] = cp
    raw = archive(items)
    return raw, dict(name="medium10-"+digest(cp)[:16]+".zip", **file_info(raw))


class Validate(unittest.TestCase):
    def test_partition_and_retirement(self):
        for size in (2, 3, 31, 32):
            plan, mapping, images = sample(size)
            files, pins = partition(mapping, images)
            self.assertEqual(len(files), 2)
            self.assertEqual([p["order"] for p in pins.values()], [1, 2])
            self.assertEqual([len(p["files"]) for p in pins.values()], [(size+1)//2, size//2])
            for data in files.values():
                with ZipFile(BytesIO(data)) as z:
                    for member in z.namelist():
                        self.assertRegex(member, r"^[a-f0-9]{32}-r90\.png$")
                        self.assertEqual(Image.open(BytesIO(z.read(member))).size, (4, 7))
            raw, info = output(pins, plan)
            self.assertEqual(set(results.results(raw, plan, pins, mapping, info)), set(plan["keys"]))
            bad, evidence = output(pins, plan, partial=True)
            with self.assertRaises(Hold):
                results.results(bad, plan, pins, mapping, evidence)
            with self.assertRaises(Hold):
                results.results(raw+b"x", plan, pins, mapping, info)

    def test_raster_and_program_tamper(self):
        plan, mapping, images = sample(3)
        _, pins = partition(mapping, images)
        worker = encode(pins)
        cell = digest(worker)+" "+" ".join(pins)
        entry = encode({"cells": [dict(cell_type="markdown", source="test"),
                                  dict(cell_type="code", source=cell)]})
        plan.update(worker=digest(worker), cell=digest(cell.encode()), entry=digest(entry))
        inspect_entry(plan, worker, entry, pins)
        with self.assertRaises(Hold):
            inspect_entry(plan, worker+b"x", entry, pins)
        with self.assertRaises(Hold):
            inspect_entry(plan, worker, entry+b"x", pins)
        document = json.loads(entry)
        document["cells"].append(dict(cell_type="code", source="extra"))
        with self.assertRaisesRegex(Hold, "notebook_structure"):
            inspect_entry(dict(plan, entry=seal(document)), worker, encode(document), pins)
        images[plan["keys"][0]] += b"x"
        with self.assertRaises(Hold):
            partition(mapping, images)

    def test_no_cpu_or_geometry_fallback(self):
        api = Mock()
        api.producer.return_value = {"engine": "test"}
        api.validate.return_value = {"use": "diagnostic_only", "outcome": "read",
                                     "layout": {"pages": [{"words": [1]}]}}
        _, mapping, _ = sample(2)
        item = next(iter(mapping.values()))
        runtime = {"model": "PP-OCRv6 Medium", "providers": [["CUDAExecutionProvider"]]*2}
        pred = {"model_rgb_sha256": item["model"], "model_raster_px": [7, 4]}
        result = dict(angle=90, rgb_sha256=item["frame"]["original_rgb_sha256"],
                      runtime=runtime, prediction=pred)
        pin = seal(api.producer(None))
        self.assertEqual(results.normalize(api, item, result, pin)["outcome"], "read")
        for changed in [dict(result, angle=0), dict(result, rgb_sha256="changed"),
                        dict(result, runtime=dict(runtime, providers=[["CPUExecutionProvider"]]*2))]:
            with self.assertRaises(Hold):
                results.normalize(api, item, changed, pin)
        api.validate.return_value["outcome"] = "no_text_recognized"
        with self.assertRaises(Hold):
            results.normalize(api, item, result, pin)
        api.validate.return_value["layout"]["pages"][0]["words"] = []
        self.assertEqual(results.normalize(api, item, result, pin)["outcome"], "no_text_recognized")

    def test_current_reference_count_and_separate_extraction(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE documents(lot,id,payload);
            CREATE TABLE pages(lot,doc,number,ref,payload);
            CREATE TABLE explorer_projection(lot,ref,stage,payload);
            CREATE TABLE sources(lot,ref,kind,origin,active);
            CREATE TABLE canonical_review_history(lot,ref);
        """)
        row = dict(sha256="f"*64, physical_page=1, aliases=[dict(lot="a")])
        layout = dict(page_no=1, rotation_ccw=0)
        source = json.dumps(dict(source_digest=row["sha256"]))
        page = json.dumps(dict(geometry=dict(layout_revision=seal(layout)),
                               integration_context=dict(spatial_context=layout)))
        current = dict(source_sha256=row["sha256"], page=1, state="reviewed", ref="r",
                       page_state="READY", review_status="ok", history_scope="reviewed")
        db.execute("INSERT INTO documents VALUES ('a','runs/d',?)", (source,))
        db.execute("INSERT INTO pages VALUES ('a','runs/d',1,'r',?)", (page,))
        db.execute("INSERT INTO explorer_projection VALUES ('a','r','effective',?)", (json.dumps(current),))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            path = root/"runs"/"d"
            write_once(path, encode({"extraction": {"source_sha256": row["sha256"]},
                                     "layout": {"pages": [layout]}}))
            self.assertFalse(qualification.binding(db, row, 2, root=root, extracted={})["operational_recovery"])
            path.write_bytes(encode({"extraction": {"source_sha256": row["sha256"]},
                                     "layout": {"pages": [dict(layout, rotation_ccw=90)]}}))
            with self.assertRaisesRegex(Hold, "extracted_layout_mismatch"):
                qualification.binding(db, row, 2, root=root, extracted={})
        for altered in [dict(current, manual_reviewed=True), dict(current, history_scope="unknown"),
                        dict(current, event_coverage={"not_recovered_reasons": {"manual_override": 1}})]:
            db.execute("UPDATE explorer_projection SET payload=?", (json.dumps(altered),))
            with self.assertRaises(Hold):
                qualification.binding(db, row, 2)
        db.execute("UPDATE explorer_projection SET payload=?", (json.dumps(current),))
        for kind, origin in [("history", "manual"), ("review", "other")]:
            for active in (0, 1):
                db.execute("INSERT INTO sources VALUES ('a','r',?,?,?)", (kind, origin, active))
                with self.assertRaisesRegex(Hold, "manual_source"):
                    qualification.binding(db, row, 2)
                db.execute("DELETE FROM sources")
        db.execute("INSERT INTO sources VALUES ('a','r','ai','automatic',1)")
        self.assertTrue(qualification.binding(db, row, 2)["current_review_evidence"])
        db.execute("INSERT INTO documents VALUES ('b','q',?)", (source,))
        db.execute("INSERT INTO pages VALUES ('b','q',1,'new',?)", (page,))
        with self.assertRaisesRegex(Hold, "workspace_cardinality"):
            qualification.binding(db, row, 2)
