import json
import sqlite3
import zlib

import pytest

from scripts.audit_coverage_assessment_shadow import census
from test_coverage_assessment_shadow import manual_fixture, LOT, REF


def test_census_uses_same_snapshot_manual_context(tmp_path):
    path = tmp_path / "workspace.sqlite"
    page, _, row, source = manual_fixture()
    with sqlite3.connect(path) as db:
        db.executescript("""
          CREATE TABLE metadata(key TEXT,value INTEGER);
          INSERT INTO metadata VALUES('schema',1),('revision',9);
          CREATE TABLE explorer_projection(lot TEXT,ref TEXT,stage TEXT,payload TEXT,PRIMARY KEY(lot,ref,stage));
          CREATE TABLE pages(lot TEXT,ref TEXT,doc TEXT);
          CREATE TABLE detail_projection(lot TEXT,ref TEXT,payload BLOB);
          CREATE TABLE document_projection(lot TEXT,doc TEXT,composition_key TEXT,projection_key TEXT);
          CREATE TABLE sources(id TEXT,lot TEXT,ref TEXT,kind TEXT,active INTEGER,payload TEXT);
        """)
        db.execute(
            "INSERT INTO explorer_projection VALUES(?,?,?,?)",
            (LOT, REF, "effective", json.dumps(row)),
        )
        db.execute("INSERT INTO pages VALUES(?,?,?)", (LOT, REF, "doc"))
        db.execute(
            "INSERT INTO detail_projection VALUES(?,?,?)",
            (LOT, REF, zlib.compress(json.dumps({"page": page}).encode())),
        )
        db.execute(
            "INSERT INTO document_projection VALUES(?,?,?,?)", (LOT, "doc", "c" * 64, "d" * 64)
        )
        db.execute(
            "INSERT INTO sources VALUES(?,?,?,?,?,?)",
            (source["id"], LOT, REF, "review", 1, json.dumps(source["payload"])),
        )
        db.execute(
            "INSERT INTO explorer_projection VALUES(?,?,?,?)",
            (
                "Blocco 2-input/L/artifacts",
                "r2",
                "effective",
                json.dumps({"state": "READY", "delivery_gap": False, "review_status": "ok"}),
            ),
        )
    before = path.read_bytes()
    result = census(path, 9)
    assert result["page_totals"] == {"Blocco 1": 1, "Blocco 2-input": 1}
    assert sorted(x["dimensions"][3] for x in result["transitions"]) == ["READY", "REVIEW_REQUIRED"]
    assert result["transitions"][0]["dimensions"][5] == "user_attested"
    assert result["transitions"][1]["dimensions"][-1] == "true"
    assert path.read_bytes() == before
    with pytest.raises(ValueError, match="revision_mismatch"):
        census(path, 8)
