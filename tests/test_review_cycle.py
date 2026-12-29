from contextlib import closing
import json
import logging
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.canonical_page_state import POLICY
from core.workspace.global_parser_replay import packed
from core.workspace.review_cycle import run as cycle
from core.workspace.review_cycle.validation import score


def workspace(tmp_path):
    file = tmp_path / "workspace.sqlite"
    with closing(sqlite3.connect(file)) as db, db:
        db.executescript("""
            CREATE TABLE metadata(key,value);
            INSERT INTO metadata VALUES('revision',5);
            CREATE TABLE pages(lot,doc,number,ref);
            CREATE TABLE documents(lot,id,payload);
            CREATE TABLE explorer_projection(lot,ref,stage,payload);
            CREATE TABLE detail_projection(lot,ref,payload);
        """)
        for doc, sha, numbers in [
            ("a", "a" * 64, [1, 2, 3, 4]),
            ("copy", "a" * 64, [1]),
            ("b", "b" * 64, [1]),
        ]:
            lot = "Block/" + ("near" if doc == "b" else "far")
            db.execute(
                "INSERT INTO documents VALUES(?,?,?)", (lot, doc, json.dumps(dict(source_digest=sha)))
            )
            for n in numbers:
                ref = doc + f"#p{n}"
                protected = doc == "copy"
                row = dict(
                    ref=ref,
                    page=n,
                    source_sha256=sha,
                    page_state_policy=POLICY,
                    page_state="REVIEW_REQUIRED",
                    page_state_stage="effective",
                    page_state_reason="operational_gap",
                    coverage_basis="unknown",
                    review_history_present=protected,
                    diagnostic_only=protected,
                    history_scope="reviewed" if protected else "archive_unknown",
                    events=1,
                    operational_queue_eligible=False,
                    gap_evidence=[],
                    delivery_counts=dict(review_pending=1),
                )
                layout = dict(page_no=n, width=100, height=100, words=[])
                page = dict(
                    page_ref=ref,
                    page_record=dict(page_no=n, source_digest=sha),
                    integration_context=dict(spatial_context=layout),
                    geometry=dict(layout_revision=fingerprint(layout)),
                    entities=[],
                    gaps=[],
                )
                db.execute("INSERT INTO pages VALUES(?,?,?,?)", (lot, doc, n, ref))
                db.execute(
                    "INSERT INTO explorer_projection VALUES(?,?,?,?)",
                    (lot, ref, "effective", json.dumps(row)),
                )
                if n != 1 or doc == "b":
                    db.execute(
                        "INSERT INTO detail_projection VALUES(?,?,?)",
                        (lot, ref, packed(dict(page=page))),
                    )
    return file


def test_cycle_tracks_aliases_rotates_and_distinguishes_ready_from_drift(tmp_path):
    db = workspace(tmp_path)
    before = db.read_bytes()
    first = tmp_path / "sample.json"
    initial = cycle.run(db, first, quota=1)
    s = initial["summary"]
    assert (s["references"], s["physical"], s["documents"], s["pdfs"]) == (6, 5, 3, 2)
    assert s["sampled_documents"] == 3 and s["held"] == {"protected": 1}
    assert initial["pages"][0]["aliases"][0]["lot"] == "Block/near"
    assert db.read_bytes() == before
    following = cycle.run(db, tmp_path / "next.json", quota=1, previous=first)
    assert [p["page"] for p in following["pages"] if p["sample"]] == [3]
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("""UPDATE explorer_projection SET payload=json_set(payload,
          '$.page_state','READY','$.page_state_reason','published_delivery','$.published_delivery',json('true'))
          WHERE ref='a#p2'""")
        conn.execute(
            "UPDATE explorer_projection SET payload=json_set(payload,'$.events',3) WHERE ref='a#p3'"
        )
        conn.execute("UPDATE metadata SET value=6")
    replay = tmp_path / "replay.json"
    report = cycle.run(db, replay, previous=first, replay=True)
    stats = report["summary"]
    assert stats["previous_ref_states"] == {"READY": 1, "REVIEW_REQUIRED": 5, "missing_or_changed": 0}
    assert stats["deferred"] == {"new_or_changed": 1}
    assert stats["sampled"] == 0 and stats["physical"] == 4
    assert sum(v["pages"] for v in stats["shadow"].values()) == 2
    assert not any(p["page"] == 2 for p in report["pages"])
    again = cycle.run(db, tmp_path / "refresh.json", previous=replay, replay=True)
    assert again["summary"]["reused_comparisons"] == 2
    assert not again["publication"]
    contents = json.loads(replay.read_bytes())
    contents["pages"].clear()
    replay.write_text(json.dumps(contents))
    with pytest.raises(ValueError, match="predecessor"):
        cycle.run(db, tmp_path / "stale.json", previous=replay)
    with pytest.raises(ValueError):
        cycle.run(db, first)


def test_partial_failure_wait_and_final_report(tmp_path, monkeypatch, caplog):
    db = workspace(tmp_path)
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("DELETE FROM detail_projection WHERE ref='a#p4'")
    caplog.set_level(logging.INFO)
    original, inventory = cycle.progress_operation, cycle.inventory

    def waiting(*args):
        time.sleep(0.09)
        return inventory(*args)

    monkeypatch.setattr(cycle, "progress_operation", lambda stage, **kw: original(stage, interval=0.02))
    monkeypatch.setattr(cycle, "inventory", waiting)
    report = cycle.run(db, tmp_path / "partial.json")
    assert report["status"] == "partial" and report["summary"]["failed"] == 1
    assert "heartbeat" in caplog.text and "nessun elemento completato" in caplog.text
    assert "stato=partial" in caplog.text and "partial.json" in caplog.text
    assert all(not p["seen"] for p in report["pages"] if p["hold"] == "error")


@pytest.mark.parametrize("flag", ["", "--verbose", "--json"])
def test_cli_output(tmp_path, flag):
    db = workspace(tmp_path)
    target = tmp_path / "report.json"
    cmd = [
        sys.executable,
        str(Path(__file__).parents[1] / "src/scripts/review_cycle.py"),
        "--workspace",
        str(db),
        "--output",
        str(target),
    ]
    result = subprocess.run(cmd + ([flag] if flag else []), capture_output=True, check=True)
    assert b"INFO" in result.stderr and b"stato=success" in result.stderr
    if flag == "--json":
        assert json.loads(result.stdout) == json.loads(target.read_bytes())
    else:
        assert len(result.stdout.splitlines()) == 1 and b"fisiche=5" in result.stdout
        assert b"pages" not in result.stdout
    assert b"a#p" not in result.stderr + result.stdout


def test_only_bound_labels_score_and_absent_denominators_are_unknown():
    page = dict(
        sha="x",
        page=3,
        input="bound",
        shadow=dict(matches=[dict(event="e", gap="g", baseline=False, strict_box=True)]),
    )
    case = dict(sha="x", page=3, input="bound", gap="g", event="e", verdict="match")
    ref = dict(
        schema="nursind.clock_labels.v1",
        labels=[
            case,
            dict(case, input="old"),
            dict(case, gap="other", verdict="unknown"),
            dict(case, gap="missing"),
        ],
    )
    result = score([page], ref)
    assert result["skipped"] == {"stale_or_held": 1, "unknown": 1}
    assert result["metrics"]["baseline"]["precision"] is None
    assert result["metrics"]["candidate"]["recall"] == 0.5
    ref["labels"].append(case)
    with pytest.raises(ValueError):
        score([page], ref)
