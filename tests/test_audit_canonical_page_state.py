import json
import sqlite3
import zlib
import pytest
from scripts.audit_canonical_page_state import census
from test_coverage_assessment_shadow import manual_fixture, LOT, REF


def test_snapshot_migration_counts_and_event_preservation(tmp_path):
    p = tmp_path / "frozen.sqlite"
    page, _, row, source = manual_fixture()
    with sqlite3.connect(p) as db:
        db.executescript("""
        CREATE TABLE metadata(key,value); INSERT INTO metadata VALUES('schema',1),('revision',9);
        CREATE TABLE explorer_projection(lot,ref,stage,payload,ready);
        CREATE TABLE pages(lot,ref,doc);
        CREATE TABLE detail_projection(lot,ref,payload);
        CREATE TABLE document_projection(lot,doc,composition_key,projection_key);
        CREATE TABLE sources(id,lot,ref,kind,active,payload);
        CREATE TABLE detached_sources(lot,payload);
        """)
        db.execute(
            "INSERT INTO explorer_projection VALUES(?,?,?,?,?)",
            (LOT, REF, "effective", json.dumps(row), 1),
        )
        db.execute("INSERT INTO pages VALUES(?,?,?)", (LOT, REF, "D"))
        db.execute(
            "INSERT INTO detail_projection VALUES(?,?,?)",
            (LOT, REF, zlib.compress(json.dumps({"page": page}).encode())),
        )
        db.execute(
            "INSERT INTO document_projection VALUES(?,?,?,?)", (LOT, "D", "c" * 64, "d" * 64)
        )
        db.execute(
            "INSERT INTO sources VALUES(?,?,?,?,?,?)",
            (source["id"], LOT, REF, "review", 1, json.dumps(source["payload"])),
        )
        other = "Blocco 2-input/L/artifacts"
        db.execute(
            "INSERT INTO explorer_projection VALUES(?,?,?,?,?)",
            (
                other,
                "r2",
                "effective",
                json.dumps(
                    {"state": "READY", "delivery_gap": False, "delivery_counts": {}, "events": 5}
                ),
                5,
            ),
        )
        db.execute(
            "INSERT INTO sources VALUES(?,?,?,?,?,?)", ("inactive", other, "r2", "ai", 0, "{}")
        )
    before = p.read_bytes()
    report = census(p, 9)
    assert report["impact"]["Blocco 1"]["canonical_ready_pages"] == 1
    assert report["impact"]["Blocco 2-input"]["canonical_ready_pages"] == 0
    assert report["impact"]["Blocco 2-input"]["protected_review_pages"] == 1
    assert (
        report["impact"]["Blocco 2-input"]["valid_events_at_risk_if_nonready_pages_suppressed"] == 5
    )
    assert report["impact"]["Blocco 2-input"]["valid_event_export_unchanged"] == 5
    assert p.read_bytes() == before
    with pytest.raises(ValueError, match="revision_mismatch"):
        census(p, 8)
