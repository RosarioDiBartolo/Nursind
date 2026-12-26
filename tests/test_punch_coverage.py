"""Synthetic, disjoint fixtures. No employee data or dependency on local Workspace."""

from dataclasses import replace
import time
import json
import sqlite3
import subprocess
import sys
from pathlib import Path
import zlib

import cv2
import numpy as np
import pymupdf
import pytest

from core.punch_coverage import audit as runner
from core.pipeline.progress import progress_operation

from core.pipeline.fingerprints import file_digest, fingerprint
from core.punch_coverage.evaluation import evaluate
from core.punch_coverage.contract import Identity, Attempt, SCHEMA, Obligation
from core.punch_coverage.validation import validate

IDENTITY = Identity("a" * 64, "b" * 64, "c" * 64, 1, 0, 400, 200)


def word(index, text, x=50, y=50, **extra):
    return dict(
        word_index=index, text=text, line_id=str(y), x0=x, x1=x + 35, y0=y, y1=y + 10, **extra
    )


def event(eid, word_id, clock="08:19", direction="E", day="2025-10-17"):
    anchor = {} if word_id is None else dict(word_indices=[word_id], layout_revision="c" * 64)
    return dict(
        type="event",
        id=eid,
        anchor=anchor,
        value=dict(event_time_hhmm=clock, event_kind=direction, event_ts=day + "T" + clock + ":00"),
    )


def run(words, entities=(), image=None, state="READY", **kwargs):
    page = dict(quality=dict(functional_state=state), entities=entities)
    return validate(
        IDENTITY, dict(words=words), {"parsed": page, "effective": page}, image, **kwargs
    )


def reasons(report):
    return report["metrics"]["effective"]["reasons"]


def test_contract_and_determinism():
    a = Attempt("id", ("a",), "raw", "parameters", "input", "failed", (), 5, True)
    assert a.reuse_key == replace(a, elapsed_ms=20, obligation_ids=("b",)).reuse_key
    assert a.reuse_key != replace(a, input_digest="other").reuse_key
    with pytest.raises(ValueError):
        Obligation("id", "effective", "unverified", ("x",), "none", "MATCHED")
    with pytest.raises(ValueError):
        replace(IDENTITY, rotation_ccw=45)
    words = [word(1, "E08:19")]
    result = run(words)
    assert result == run(words)
    assert result["obligations"] == run(words, state="REVIEW_REQUIRED")["obligations"]
    assert result["coverage_status"] == "SUSPECT"
    assert not result["attempts"]


def test_matching_uses_physical_identity_and_multiplicity():
    words = [word(1, "E08:19"), word(2, "E08:19", y=74)]
    result = run(words, [event("a", 2)])
    assert reasons(result) == {"anchored_occurrence": 1, "unrepresented_occurrence": 1}
    missing = next(o for o in result["obligations"] if o["reason"] == "unrepresented_occurrence")
    assert result["evidence"][0]["id"] in missing["evidence_ids"]
    assert reasons(run(words, [event("a", 1), event("b", 1)]))["event_without_layout_support"] == 1
    assert reasons(run(words, [event("c", None)])) == {
        "unverified_anchor": 1,
        "unrepresented_occurrence": 1,
    }
    with pytest.raises(ValueError):
        run(words, [event("x", 1), event("x", 2)])


def test_date_direction_anchor_and_stage_disagreements():
    words = [word(1, "18/10/2025", 0), word(2, "E08:19")]
    assert reasons(run(words, [event("a", 2)]))["anchored_day_conflict"] == 1
    assert (
        reasons(run(words, [event("a", 2, direction="U", day="2025-10-18")]))[
            "identity_or_anchor_conflict"
        ]
        == 1
    )
    stale = event("a", 2, day="2025-10-18")
    stale["anchor"]["layout_revision"] = "d" * 64
    assert reasons(run(words, [stale]))["identity_or_anchor_conflict"] == 1
    r = validate(
        IDENTITY,
        dict(words=words),
        {"parsed": {"entities": []}, "effective": {"entities": [event("a", 2, day="2025-10-18")]}},
    )
    assert r["metrics"]["parsed"]["reasons"] == {"unrepresented_occurrence": 1}
    assert reasons(r) == {"anchored_occurrence": 1}
    assert r["evidence"][0]["date"] == "2025-10-18"


def test_fused_clock_and_accounting():
    words = [
        word(1, "Entrata", 50, 5),
        word(2, "Saldo", 170, 5),
        word(3, "08,19M!02,04!"),
        word(4, "06:34", 170),
        word(5, "07,05r", 50, 70),
    ]
    result = run(words)
    assert reasons(result) == {
        "unrepresented_occurrence": 2,
        "unknown_role": 1,
        "accounting_hint": 1,
    }
    assert len({e["id"] for e in result["evidence"]}) == 4
    assert result["evidence"][0]["bbox"][2] < result["evidence"][1]["bbox"][0]
    assert not any(e["date"] for e in result["evidence"])


def test_negative_accounting_invalid_and_no_geometry():
    result = run([word(1, "Saldo", 5), word(2, "08:19", 41), word(3, "2024", 230)])
    assert reasons(result) == {"accounting_hint": 1}
    assert result["coverage_status"] == "INDETERMINATE"
    assert not reasons(run([word(3, "21.04.2025")]))
    result = run([word(1, "xyz", confidence=22), word(2, "U29:77", y=70, confidence=99)])
    assert {e["kind"] for e in result["evidence"]} == {"uncertain_text", "malformed_clock"}
    assert not reasons(result)
    assert run([word(1, "E08:19", x=-1)])["invalid_boxes"] == 1


def test_visual_without_tokens_blank_and_partial_overlap():
    gray = np.full((200, 400), 255, np.uint8)
    result = run([], image=gray)
    assert result["obligations"][0]["reason"] == "unverified_blank"
    assert result["metrics"]["effective"]["observed_anchor_ratio"] is None
    blank = run([], image=gray, blank_verified=True)
    assert blank["obligations"][0]["reason"] == "documented_blank"
    cv2.putText(gray, "17:51", (55, 65), cv2.FONT_HERSHEY_SIMPLEX, 0.6, 0, 2)
    missing = run([], image=gray)
    assert any(e["kind"] == "unrepresented_ink" and e["bbox"] for e in missing["evidence"])
    assert not any(e["clock"] for e in missing["evidence"])
    clipped = run([word(9, "prefix", 35, 52)], image=gray)
    assert any(e["kind"] in ("partial_ink", "unrepresented_ink") for e in clipped["evidence"])
    assert "raster_unavailable" in run([])["limits"]


def test_frozen_reference_cannot_promote_or_reuse_a_detection():
    record = run([word(1, "E08:19"), word(2, "U06:17", y=75)])
    record["identity"]["page_key"] = fingerprint(["L", "sample"])
    report = dict(revision=87, records=[dict(record, index=1, status="ok")])
    gold = dict(
        revision=87,
        records=[
            dict(
                lot="L",
                ref="sample",
                source_digest="b" * 64,
                layout_revision="c" * 64,
                baseline_missing=[["2024-02-10", "08:19", "E"]] * 2,
                expected=[dict(date="2024-02-10", time="08:19", direction="E")] * 2,
            )
        ],
    )
    before = fingerprint(report)
    result = evaluate(report, gold)
    assert result["support"] == {"clock_direction": 1, "unlocalized": 1}
    assert result["pages"][0]["other_candidate_clocks"] == 1
    assert fingerprint(report) == before
    with pytest.raises(ValueError):
        evaluate(report, dict(gold, revision=86))
    gold["records"][0]["source_digest"] = "f" * 64
    with pytest.raises(ValueError):
        evaluate(report, gold)


def _fixture(root):
    sources = root / "sources"
    sources.mkdir()
    with pymupdf.open() as pdf:
        page = pdf.new_page(width=200, height=400)
        page.insert_text((55, 120), "12:48")
        pdf.save(sources / "fixture.pdf")
    digest = file_digest(sources / "fixture.pdf")
    (sources / "fixture.pdf").rename(sources / (digest + ".pdf"))
    g = dict(
        width=400,
        height=200,
        layout_revision="c" * 64,
        rotation_ccw=90,
        coordinate_space=IDENTITY.coordinate_frame,
    )
    layout = dict(width=400, height=200, rotation_ccw=90, page_no=1, words=[])
    ref = "doc#p1"
    source = dict(page_ref=ref, page_no=1, source_digest=digest, source_employee="NEVER-PRINT")
    page = dict(
        page_ref=ref,
        geometry=g,
        quality=dict(functional_state="READY"),
        integration_context=dict(page=source, spatial_context=layout),
        entities=[],
    )
    db = sqlite3.connect(root / ".workspace.sqlite")
    db.executescript("""
    CREATE TABLE metadata(key,value);
    INSERT INTO metadata VALUES('revision',43),('schema',1);
    CREATE TABLE pages(lot,ref,payload);
    CREATE TABLE parsed_entities(lot,ref,ordinal,payload);
    CREATE TABLE detail_projection(lot,ref,payload);
    """)
    db.execute("insert into pages values(?,?,?)", ("L", ref, json.dumps(page)))
    db.execute(
        "insert into detail_projection values(?,?,?)",
        ("L", ref, zlib.compress(json.dumps(dict(page=page)).encode())),
    )
    db.commit()
    db.close()
    record = dict(
        index=7,
        lot="L",
        ref=ref,
        source_digest=digest,
        layout_revision="c" * 64,
        expected=[dict(time="12:48")],
    )
    sample = dict(revision=43, records=[record, dict(record, index=8, ref="absent#p1")])
    (root / "sample.json").write_text(json.dumps(sample))
    return sources / (digest + ".pdf")


def _cli(root, out, *args):
    return subprocess.run(
        [
            sys.executable,
            "-B",
            "src/scripts/validate_punch_coverage.py",
            "--runs",
            str(root),
            "--sample",
            str(root / "sample.json"),
            "--out",
            str(out),
            *args,
        ],
        capture_output=True,
        text=True,
        timeout=70,
        cwd=Path(__file__).resolve().parents[1],
    )


def test_reject_stale_no_operational_writes_and_an_independent_heartbeat(
    tmp_path, monkeypatch, caplog
):
    pdf = _fixture(tmp_path)
    out = tmp_path / "diagnostics" / "stale.json"
    sample = tmp_path / "sample.json"
    data = json.loads(sample.read_bytes())
    data["revision"] += 1
    sample.write_text(json.dumps(data))
    assert runner.audit(tmp_path, sample, {7}, out)["records"][0]["error"] == "workspace_revision"
    data["revision"] -= 1
    data["records"][0]["layout_revision"] = "f" * 64
    sample.write_text(json.dumps(data))
    assert (
        runner.audit(tmp_path, sample, {7}, out.with_name("stale2.json"))["records"][0]["error"]
        == "stale_page_identity"
    )
    with pytest.raises(ValueError):
        runner.audit(tmp_path, sample, {7}, tmp_path / "artifacts" / "unsafe.json")
    assert not (tmp_path / "artifacts").exists()
    data["records"][0].pop("layout_revision")
    data["records"][0]["sample_id"] = "test-07"
    sample.write_text(json.dumps(data))
    caplog.set_level("INFO")

    def slow(*args):
        time.sleep(0.08)
        return np.full((200, 400), 255, np.uint8), False, 72

    monkeypatch.setattr(runner, "render", slow)
    monkeypatch.setattr(
        runner, "progress_operation", lambda *a, **k: progress_operation(*a, **k, interval=0.01)
    )
    result = runner.audit(tmp_path, sample, {7}, out.with_name("slow.json"))
    assert result["records"][0]["sample_id"] == "test-07"
    assert "heartbeat" in caplog.text and "0/1" in caplog.text and "verifica PDF" in caplog.text
    pdf.write_bytes(b"changed")
    result = runner.audit(tmp_path, sample, {7}, out.with_name("partial.json"))
    assert result["status"] == "partial"
    assert "source_missing_or_invalid" in result["records"][0]["limits"]


def test_cli_shadow_rotation_privacy_no_clobber_and_partial(tmp_path):
    pdf = _fixture(tmp_path)
    inputs = (pdf, tmp_path / ".workspace.sqlite", tmp_path / "sample.json")
    before = list(map(file_digest, inputs))
    out = tmp_path / "diagnostics" / "coverage.json"
    completed = _cli(tmp_path, out, "--indices", "7")
    assert completed.returncode == 0, completed.stderr
    assert "inizio" in completed.stderr and "fine" in completed.stderr
    assert len(completed.stdout) < 300
    original = out.read_bytes()
    data = json.loads(original)
    assert data["schema"] == SCHEMA and data["records"][0]["identity"]["rotation_ccw"] == 90
    assert "NEVER-PRINT" not in original.decode() + completed.stderr + completed.stdout
    assert "12:48" not in original.decode()
    assert any(e["kind"] == "unrepresented_ink" for e in data["records"][0]["evidence"])
    assert _cli(tmp_path, out).returncode == 1 and out.read_bytes() == original
    partial = _cli(tmp_path, out.with_name("partial.json"), "--verbose", "--json")
    assert partial.returncode == 2 and json.loads(partial.stdout)["counts"] == dict(
        ok=1, failed=1, partial=0
    )
    assert list(map(file_digest, inputs)) == before


def _continuation_fixture(*, occupied=False, weak=False, unaligned=False):
    words = []

    def token(text, x, y, width, confidence=None):
        data = dict(
            word_index=len(words) + 1,
            text=text,
            line_id=f"row-{y}",
            x0=x,
            x1=x + width,
            y0=y,
            y1=y + 8,
        )
        if confidence is not None:
            data["confidence"] = confidence
        words.append(data)
        return data["word_index"]

    for day, dow, y in (
        (10, "lu", 20),
        (11, "ma", 40),
        (12, "me", 60),
        (13, "gi", 100),
        (14, "ve", 120),
    ):
        token(str(day), 10, y, 12, 24 if weak and day == 12 else None)
        token(dow, 25, y, 12)
        token("E08:00", 90, y, 30)
        token("U12:00", 155, y, 30)
    e = token("E14:14", 90, 80, 30)
    u = token("U15:02", 210 if unaligned else 155, 80, 30)
    gray = np.full((200, 400), 255, np.uint8)
    cv2.rectangle(gray, (11, 61), (19, 66), 0, -1)
    if occupied:
        cv2.rectangle(gray, (11, 81), (19, 86), 0, -1)
    entities = [
        event("e", e, "14:14", "E", "2025-11-14"),
        event("u", u, "15:02", "U", "2025-11-15"),
    ]
    return words, entities, gray


def test_day_geometry_bounded_continuation_evidence_and_conflict():
    words, entities, image = _continuation_fixture()
    r = run(words, entities, image)
    assert reasons(r)["anchored_day_conflict"] == 2
    for e in r["evidence"]:
        if e["clock"] in {"14:14", "15:02"}:
            assert e["day"] == 12
            assert e["day_basis"] == "bounded_continuation"
            assert e["day_word_indices"] and e["next_day_indices"]
            assert e["day_bbox"] and e["next_day_bbox"]
    assert r["metrics"]["effective"]["anchored_days"]["conflicting"] == 2
    assert r["coverage_status"] == "SUSPECT"
    # No visual confirmation: never carry a day inferred solely from missing OCR words.
    no_raster = run(words, entities)
    assert no_raster["metrics"]["effective"]["anchored_days"]["conflicting"] == 0
    assert no_raster["metrics"]["effective"]["anchored_days"]["unknown"] == 2


@pytest.mark.parametrize("kwargs", [{"occupied": True}, {"weak": True}, {"unaligned": True}])
def test_continuation_veto_with_unread_ink_or_weak_date_or_unaligned_columns(kwargs):
    words, entities, image = _continuation_fixture(**kwargs)
    r = run(words, entities, image)
    assert all(e["day"] is None for e in r["evidence"] if e["clock"] in {"14:14", "15:02"})
    assert r["metrics"]["effective"]["anchored_days"]["conflicting"] == 0


def test_no_row_structure_preserves_uncertainty_and_references():
    words = [
        word(1, "Entrata", 50, 5),
        word(2, "Uscita", 120, 5),
        word(3, "E08:19", 50, 50),
        word(4, "U12:05", 120, 50),
    ]
    r = run(words)
    assert r["structure"]["signal"] == "timecard_like"
    issue = next(o for o in r["obligations"] if o["reason"] == "timecard_without_rows")
    assert issue["status"] == "OPEN" and issue["evidence_ids"] == (r["structure"]["id"],)
    assert r["metrics"]["effective"]["recognized_rows"] == 0
    assert r["metrics"]["effective"]["row_issue"] == "timecard_without_rows"
    # Structural evidence references must not break retrospective evaluation.
    r["identity"]["page_key"] = fingerprint(["L", "sample"])
    gold = dict(
        revision=87,
        records=[
            dict(
                lot="L",
                ref="sample",
                source_digest="b" * 64,
                layout_revision="c" * 64,
                baseline_missing=[],
                expected=[],
            )
        ],
    )
    assert (
        evaluate(dict(revision=87, records=[dict(r, index=1, status="ok")]), gold)["pages_compared"]
        == 1
    )
    p = run(
        [
            word(1, "Cedolino"),
            word(2, "Imponibile", 50, 70),
            word(3, "Competenze", 115, 70),
            word(4, "Ritenute", 180, 70),
        ]
    )
    assert p["structure"]["signal"] == "payroll_like"
    assert p["coverage_status"] == "INDETERMINATE"
    assert all(o["status"] != "EXCLUDED" for o in p["obligations"])
    # Footer labels alone, or absent rows and a blank raster with no source proof, never exclude.
    assert run([word(1, "Riepilogo")])["structure"]["signal"] == "indeterminate"
    unverified = run([], image=np.full((200, 400), 255, np.uint8))
    assert unverified["structure"]["signal"] == "unverified_blank"
    assert unverified["coverage_status"] == "INDETERMINATE"


def test_weekday_only_lane_cannot_be_a_continuation():
    words, entities, image = _continuation_fixture()
    words.append(dict(word_index=99, text="gi", line_id="row-80", x0=25, x1=37, y0=80, y1=88))
    r = run(words, entities, image)
    assert all(e["day"] is None for e in r["evidence"] if e["clock"] in {"14:14", "15:02"})
    # Missing text in the lane is not absence of ink; this case vetoes even without the weekday token.
    words.pop()
    cv2.rectangle(image, (25, 81), (33, 86), 0, -1)
    r = run(words, entities, image)
    assert all(e["day"] is None for e in r["evidence"] if e["clock"] in {"14:14", "15:02"})
