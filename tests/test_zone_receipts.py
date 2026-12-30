import gzip
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import zlib

import pytest

from api.inspector_evidence import PLAN
from api.inspector_zones import display_zones
from core.pipeline.fingerprints import fingerprint as fp
from core.workspace.geometry_recovery import seal
from core.workspace.zone_index import ZoneIndex
from core.workspace.zone_receipts import ink, regional, document

PDF = "a" * 64
KEY = PDF + "-2"
LAYOUT = dict(page_no=2, words=[], lines=[], width=100, height=100)
FRAME = fp(LAYOUT)
READING = dict(source_sha256=PDF, page=2, lot="lot", ref="doc#p2", workspace_revision=9000)
PAGE = dict(page_ref=READING["ref"], geometry=dict(layout_revision=FRAME),
            integration_context=dict(page=dict(source_digest=PDF), spatial_context=LAYOUT))
BOX = dict(roi="r", bbox=[2, 4, 8, 12], date="2025-01-02", column="E", search_id="s")
ROOT = Path(__file__).resolve().parents[1]


def archive(**changes):
    identity = dict(schema="nursind.ink.diagnostic.4", pdf=PDF, page=2, layout=FRAME,
                    effective=fp(PAGE), policy="p", search_sha="s", detector="v3", scale=3, halo_px=3,
                    lot="lot", ref_sha=hashlib.sha256(b"doc#p2").hexdigest())
    zone = dict(BOX, outcome="negative", reason="white", raster=PDF, glyph=False, context_glyph=False)
    zone.update(changes)
    return seal(dict(schema="nursind.ink.archive.v1", publication="none", identity=identity,
                     regions=[], revalidation=[zone]))


def test_selective_dependencies():
    idx = ZoneIndex(PDF, 2)
    for _ in range(2):
        ink(idx, archive())
    item, = idx.entries.values()
    zone, versions = item["zone"], item["versions"]
    inputs = dict(effective=fp(PAGE), search="s")
    assert idx.reuse(FRAME, zone, "ink", versions, inputs) == item
    for change in (dict(column="U"), dict(line_id=1), dict(date=None), dict(bbox=[1, 4, 8, 12])):
        assert not idx.reuse(FRAME, dict(zone, **change), "ink", versions, inputs)
    assert not idx.reuse(PDF, zone, "ink", versions, inputs)
    assert not idx.reuse(FRAME, zone, "ink", dict(versions, detector="v4"), inputs)
    assert not idx.reuse(FRAME, zone, "ink", versions, dict(inputs, effective="changed"))
    request = dict(frame=FRAME, zone=zone, stage="ink", versions=versions, inputs=inputs)
    hits, pending = idx.partition([request, request, dict(request, frame=PDF)])
    assert len(hits) == len(pending) == 1
    with pytest.raises(ValueError):
        ink(idx, archive(glyph=True))
    with pytest.raises(ValueError):
        ink(idx, dict(archive(), regions=[BOX]))


def test_regional_and_document():
    idx = ZoneIndex(PDF, 2)
    receipt = seal(dict(key=KEY, frame=FRAME, policy="ocr1", task=BOX, source=fp(PAGE),
                        status="local_review", readings=[{}, {}]))
    regional(idx, receipt)
    item, = idx.entries.values()
    assert idx.reuse(FRAME, item["zone"], "OCR", item["versions"], {"effective": fp(PAGE)})
    trace = dict(frame=FRAME, searches=[], regions=[dict(BOX, decision="CHECK_LOCAL_INK",
                                                        guard="hold", event_id="e")])
    record = dict(rows=[dict(page=2, sha=PDF, diagnostic=False)], state=1, source=2,
                  dep=fp([1, 2]), producer="parser1",
                  pages=[dict(page=2, diagnostic=False, traces=dict(published=trace))])
    document(idx, record)
    assert list(idx.entries.values())[-1]["event"] == "e"
    with pytest.raises(ValueError):
        document(idx, dict(record, source=3))


def fixture(root):
    folder = root / "OP-E2-W/A2-night"
    dest = folder / "ink-3759-v4"
    (dest / "aa").mkdir(parents=True)
    name = "aa/" + KEY + ".json.gz"
    value = archive()
    (dest / name).write_bytes(gzip.compress(json.dumps(value).encode()))
    raw = json.dumps({KEY: dict(file=name, checksum=value["checksum"])}).encode()
    (dest / "index-aa.json").write_bytes(raw)
    manifest = seal(dict(schema="nursind.ink.catalog.v1", shards={"aa": hashlib.sha256(raw).hexdigest()}))
    (dest / "manifest.json").write_text(json.dumps(manifest))
    a2 = dict(frame=FRAME, search_sha="s", regions=[dict(BOX, status=s) for s in
              ("prior_overlap", "no_glyph_unverified", "parser_recheck")])
    db = sqlite3.connect(folder / "checkpoint.sqlite")
    db.execute("create table pages(k,lot,status,digest,policy,source,payload)")
    db.execute("insert into pages values(?,?,?,?,?,?,?)", (KEY, "lot", "complete", fp(a2),
               "old", fp(PAGE), zlib.compress(json.dumps(a2).encode())))
    db.commit()
    db.close()
    return manifest["checksum"]


def test_page_lookup_and_tamper(tmp_path):
    pin = fixture(tmp_path)
    warnings = []
    def lookup(rev, pin):
        return display_zones(tmp_path, dict(READING, workspace_revision=rev), PAGE, FRAME, warnings, pin)
    a, b = lookup(1, pin)
    assert [a, b] == lookup(2, pin) and not warnings
    assert len(a["regions"]) == 3 and b["regions"][0]["decision"] == "negative"
    assert lookup(2, PDF) == [a] and warnings


def test_explorer_entry(tmp_path, monkeypatch):
    for sub, files in [("api", ["inspector_evidence.py", "inspector_frozen.py"]),
                       ("explorer", ["frozen-evidence.js", "page-evidence.js"])]:
        base = ROOT if sub == "api" else ROOT / "tools/page-inspector"
        folder = tmp_path / ("src/api" if sub == "api" else "src")
        folder.mkdir(parents=True, exist_ok=True)
        for file in files:
            shutil.copy(base / folder.relative_to(tmp_path) / file, folder)
        subprocess.run(["git", "apply", ROOT / f"docs/zone-{sub}.patch"], cwd=tmp_path, check=True)
    import api.inspector_zones as zones
    pin = fixture(tmp_path / "diagnostics" / PLAN)
    monkeypatch.setattr(zones, "display_zones", lambda *args: display_zones(*args, pin))
    import api.inspector_frozen as frozen
    patched = {}
    exec((tmp_path / "src/api/inspector_frozen.py").read_text(encoding="utf-8"), patched)
    monkeypatch.setattr(frozen, "frozen", patched["frozen"])
    trace = dict(frame=FRAME, searches=[], rows=[], reasons=[], gaps=[],
                 regions=[dict(BOX, decision="CHECK_LOCAL_INK", guard="hold", history=[], gaps=[])])
    doc = dict(producer=patched["PRODUCER"], revision=3563, dep=fp([1, 2]), state=1, source=2,
               rows=[dict(page=2, sha=PDF, lot="lot", doc="doc", ref="doc#p2", diagnostic=False)],
               pages=[dict(page=2, diagnostic=False, proposals=[], traces=dict(published=trace))])
    selected = patched["selected"](doc, READING, FRAME, "doc")
    assert selected["traces"][0]["regions"][0]["check"]["source"] == "E2/published"
    ns = {}
    exec((tmp_path / "src/api/inspector_evidence.py").read_text(encoding="utf-8"), ns)
    def connect(_):
        db = sqlite3.connect(":memory:")
        db.execute("create table detail_projection(lot,ref,payload)")
        db.execute("insert into detail_projection values(?,?,?)",
                   ("lot", "doc#p2", zlib.compress(json.dumps(dict(page=PAGE)).encode())))
        return db
    evidence = ns["display"](tmp_path / "fixture.sqlite", READING, connect)
    assert len(evidence["frozen"]["checks"]) == 2
    src = (ROOT / "tools/page-inspector/src").as_uri()
    for file in (tmp_path / "src").glob("*.js"):
        code = file.read_text(encoding="utf-8").replace("from './", "from '" + src + "/")
        file.write_text(code.replace(src + "/frozen-evidence.js", "./frozen-evidence.js"), encoding="utf-8")
    program = """
import {pageEvidence} from './src/page-evidence.js'
import assert from 'node:assert/strict'
import fs from 'node:fs'
const e=JSON.parse(fs.readFileSync(0,'utf8'))
const data={frame_status:'verified',semantic_layout_verified:true,source_sha256:'a'.repeat(64),
 layout_revision:e.layout,width:100,height:100,rotation_ccw:0,semantic:{effective:{layout_matches:true}}}
const rows=()=>pageEvidence(data,[],null,e).filter(r=>r.type==='expected')
assert.equal(rows().length,4)
assert.deepEqual(rows().at(-1).proofs[0].item.bbox,[2,4,8,12])
data.layout_revision='different'
assert.ok(rows().every(r=>!r.proofs[0].item))
"""
    subprocess.run(["node", "--input-type=module", "-e", program], cwd=tmp_path,
                   input=json.dumps(evidence).encode(), check=True)
