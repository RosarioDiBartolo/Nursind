import json
import sqlite3

import pytest

from scripts.audit_page_status_shadow import census


def test_census_readonly_two_blocks_and_strict_unknown(tmp_path):
    path = tmp_path / "workspace.sqlite"
    with sqlite3.connect(path) as db:
        db.executescript("""
            CREATE TABLE metadata(key TEXT,value INTEGER);
            INSERT INTO metadata VALUES('schema',1),('revision',9);
            CREATE TABLE explorer_projection(lot TEXT,ref TEXT,stage TEXT,payload TEXT);
        """)
        for lot, ref, stage, row in [
            (
                "Blocco 1/L/artifacts",
                "secret-ref",
                "effective",
                {"state": "REVIEW_REQUIRED", "delivery_gap": False, "events": 60},
            ),
            (
                "Blocco 2-input/L/artifacts",
                "secret-ref-2",
                "effective",
                {"state": "READY", "delivery_gap": True, "review_status": "ok"},
            ),
            ("Blocco 1/L/artifacts", "hidden", "parsed", {"state": "READY"}),
        ]:
            db.execute(
                "INSERT INTO explorer_projection VALUES(?,?,?,?)",
                (lot, ref, stage, json.dumps(row)),
            )
    before = path.read_bytes()
    report = census(path, 9)
    assert report["page_totals"] == {"Blocco 1": 1, "Blocco 2-input": 1}
    assert len(report["transitions"]) == 4
    first = [
        x for x in report["transitions"] if x["dimensions"][:2] == ["Blocco 1", "compatibility"]
    ][0]
    assert first["dimensions"][3:7] == ["READY", "READY", "diagnostic_residual", "profile_only"]
    strict = [
        x
        for x in report["transitions"]
        if x["dimensions"][:2] == ["Blocco 1", "strict_no_independent_evidence"]
    ][0]
    assert strict["dimensions"][4:7] == ["REVIEW_REQUIRED", "coverage_unknown", "unknown"]
    assert "secret-ref" not in json.dumps(report)
    assert path.read_bytes() == before
    with pytest.raises(ValueError, match="revision mismatch"):
        census(path, 8)
