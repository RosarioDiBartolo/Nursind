"""Positive/negative and read-only orchestration guards for continuation shadow."""

import copy
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import zlib

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "scripts"))
import audit_continuation_shadow as m

DIGEST = "a" * 64
REV = 3505
LOT = "Blocco 2/BENEVENTO/artifacts"


def fixture():
    def evt(time, direction, date, y):
        return dict(
            type="event",
            time=time,
            direction=direction,
            date=date,
            day=None,
            bbox=[0.35, y, 0.45, y + 0.01],
        )

    def page(n, obs, row_text, dated):
        y = obs[0]["bbox"][1]
        line, layout = "L" + str(n), "layout" + str(n)
        return dict(
            page_ref=f"doc#p{n}",
            page_record=dict(
                parser_id="movement_list",
                source_doc_json="doc",
                source_file_id="file",
                source_employee="emp",
                source_digest=DIGEST,
                page_no=n,
                source_mismatch=False,
            ),
            geometry=dict(height=1000, width=750, rotation_ccw=0, layout_revision=layout),
            diagnostics=dict(
                source_digest=DIGEST,
                layout_revision=layout,
                rows=[
                    dict(line_id=line, text=row_text, bbox=[250, y * 1000, 350, (y + 0.01) * 1000])
                ],
                row_dates=[dict(line_id=line, date=dated, weekday_mismatch=False)],
            ),
            entities=[],
            ai_review=dict(observations=obs),
            _decisions=[],
        )

    e = evt("13:43", "E", "2015-07-31", 0.95)
    u = evt("20:00", "U", None, 0.05)
    n = evt("13:44", "E", "2015-08-03", 0.09)
    cur = page(2, [u, n], "ora: 20:00 OROLOGIO", None)
    prev = page(1, [e], "ora: 13:43 OROLOGIO", "2015-07-31")
    cur["_decisions"] = [
        dict(input_index=1, action="unresolved", reason="missing_day", observation_id="current")
    ]
    prev["_decisions"] = [
        dict(
            input_index=1,
            action="added",
            resolved_date="2015-07-31",
            observation_id="previous",
            entity_id="entry",
        )
    ]
    cr = dict(page_ref="doc#p2", source_digest=DIGEST, status="ok", observations=[u, n])
    pr = dict(page_ref="doc#p1", source_digest=DIGEST, status="ok", observations=[e])
    return cur, prev, cr, pr


def test_long_weekend_is_candidate_not_date():
    args = fixture()
    before = copy.deepcopy(args)
    result, reason = m.propose(*args)
    assert reason is None
    assert result["candidate_prior_date"] == "2015-07-31"
    assert result["date_resolution"] is None
    assert result["reviewed_page"] is True
    assert result["operational_eligible"] is False
    assert result["review_eligible"] is False
    assert result["gap_closure_eligible"] is False
    assert result["recovery_eligible"] is False
    assert result["corrective_parse_eligible"] is False
    assert result["disposition"] == "HOLD_VISUAL_CONTINUATION_NOT_PROVEN"
    assert result["existing_explorer_candidate"] is None
    assert args == before


@pytest.mark.parametrize(
    "which",
    [
        "foreign_employee",
        "foreign_doc",
        "foreign_source",
        "wrong_page",
        "no_cached_boundary",
        "printed_date_current",
        "conflicting_prior_date",
        "unrepresented_prior",
        "wrong_clock_row",
        "missing_direction",
        "inferred_previous_direction",
        "inferred_current_direction",
        "stale_layout",
        "misaligned_clock",
        "source_digest_mismatch",
        "clipped_prior_date_in_source",
    ],
)
def test_negative_controls(which):
    cur, prev, cr, pr = fixture()
    if which == "foreign_employee":
        prev["page_record"]["source_employee"] = "other"
    if which == "foreign_doc":
        prev["page_record"]["source_doc_json"] = "other"
    if which == "foreign_source":
        pr["source_digest"] = "b" * 64
    if which == "wrong_page":
        prev["page_record"]["page_no"] = 0
    if which == "no_cached_boundary":
        cur["diagnostics"]["rows"] = []
    if which == "printed_date_current":
        cur["diagnostics"]["row_dates"][0]["date"] = "2015-08-01"
    if which == "conflicting_prior_date":
        prev["diagnostics"]["row_dates"][0]["date"] = "2015-07-30"
    if which == "unrepresented_prior":
        prev["_decisions"] = []
    if which == "wrong_clock_row":
        prev["diagnostics"]["rows"][0]["text"] = "ora: 19:32"
    if which == "missing_direction":
        pr["observations"][0]["direction"] = None
    if which == "clipped_prior_date_in_source":
        pr["observations"][0]["date"] = None
    if which == "stale_layout":
        cur["diagnostics"]["layout_revision"] = "old"
    if which == "misaligned_clock":
        cur["diagnostics"]["rows"][0]["bbox"][0:3:2] = [10, 100]
    if which == "source_digest_mismatch":
        cur["page_record"]["source_digest"] = "b" * 64
    if which in ("inferred_previous_direction", "inferred_current_direction"):
        reading = pr if which == "inferred_previous_direction" else cr
        reading["metadata"] = {"direction_inference": {"events": [{"input_index": 1}]}}
    result, reason = m.propose(cur, prev, cr, pr)
    assert result is None and reason


def test_cached_prior_date_missing_is_weak_hold_only():
    cur, prev, cr, pr = fixture()
    prev["diagnostics"]["row_dates"][0]["date"] = None
    result, reason = m.propose(cur, prev, cr, pr)
    assert not reason and result["previous_cached_row"]["date_corrob"] is False
    assert result["date_resolution"] is None and result["disposition"].startswith("HOLD_")


@pytest.fixture
def workspace(tmp_path):
    path = tmp_path / "workspace test.sqlite"
    cur, prev, cr, pr = fixture()
    con = sqlite3.connect(path)
    con.executescript("""
    CREATE TABLE metadata(key TEXT PRIMARY KEY, value INTEGER);
    CREATE TABLE pages(lot TEXT,ref TEXT,doc TEXT,number INTEGER,employee TEXT,payload TEXT);
    CREATE TABLE documents(lot TEXT,id TEXT,payload TEXT);
    CREATE TABLE sources(lot TEXT,ref TEXT,id TEXT,payload TEXT,active INTEGER,origin TEXT,kind TEXT);
    CREATE TABLE detail_projection(lot TEXT,ref TEXT,payload BLOB);
    CREATE TABLE ready_projection(lot TEXT,ref TEXT,entity_id TEXT,payload TEXT);
    """)
    con.execute("insert into metadata values (?,?)", ("revision", REV))
    con.execute(
        "insert into documents values (?,?,?)",
        (LOT, "doc", json.dumps({"document_id": "doc", "source_digest": DIGEST})),
    )
    for i, (page, reading, sid) in enumerate(((prev, pr, "a"), (cur, cr, "b")), 1):
        ref = page["page_ref"]
        con.execute(
            "insert into pages values (?,?,?,?,?,?)", (LOT, ref, "doc", i, "emp", json.dumps(page))
        )
        detail = dict(page=page, decisions=page["_decisions"])
        con.execute(
            "insert into detail_projection values (?,?,?)",
            (LOT, ref, zlib.compress(json.dumps(detail).encode())),
        )
        source = json.dumps(dict(schema="nursind.observations.v2", pages=[reading]))
        con.execute(
            "insert into sources values (?,?,?,?,?,?,?)", (LOT, ref, sid, source, 1, "ai", "ai")
        )
    # History must never make neighbour sources ambiguous.
    con.execute(
        "insert into sources values (?,?,?,?,?,?,?)",
        (
            LOT,
            cur["page_ref"],
            "history",
            json.dumps({"operation": "SET_PAGE_STATE"}),
            1,
            "ai",
            "history",
        ),
    )
    ready = dict(
        event_ts="2015-07-31 13:43:00",
        event_time_hhmm="13:43",
        event_kind="E",
        source_doc_json="doc",
        source_file_id="file",
        source_employee="emp",
        source_page_no="1",
    )
    con.execute(
        "insert into ready_projection values (?,?,?,?)",
        (LOT, prev["page_ref"], "entry", json.dumps(ready)),
    )
    con.commit()
    con.close()
    return path


def test_read_only_census_excludes_history_and_preserves_input(workspace):
    before = hashlib.sha256(workspace.read_bytes()).hexdigest()
    result = m.census(workspace, REV, batch_size=1)
    assert result["complete_source_census"] and result["expected_source_count"] == 2
    assert result["counts"]["scanned_sources"] == 2
    assert result["counts"]["machine_candidates_only"] == 1
    assert result["candidates"][0]["date_resolution"] is None
    assert result["candidates"][0]["production_action"] is None
    assert result["candidates"][0]["previous_ready_entity_payload_sha256"]
    assert hashlib.sha256(workspace.read_bytes()).hexdigest() == before


@pytest.mark.parametrize(
    "change", ["document_sha", "ready_missing", "ready_wrong_date", "duplicate_active_source"]
)
def test_workspace_identity_or_live_ready_witness_veto(workspace, change):
    con = sqlite3.connect(workspace)
    if change == "document_sha":
        con.execute(
            "update documents set payload=?",
            (json.dumps(dict(document_id="doc", source_digest="b" * 64)),),
        )
    elif change == "ready_missing":
        con.execute("delete from ready_projection")
    elif change == "ready_wrong_date":
        con.execute(
            "update ready_projection set payload=?",
            (json.dumps(dict(event_ts="2015-07-30 13:43:00")),),
        )
    else:
        con.execute(
            "insert into sources select lot,ref,'duplicate',payload,active,origin,kind from sources where id='a'"
        )
    con.commit()
    con.close()
    result = m.census(workspace, REV)
    assert not result["candidates"]


def test_expected_revision_mismatch_no_output(workspace, tmp_path):
    out = tmp_path / "wrong.json"
    assert (
        m.main(
            ["--workspace", str(workspace), "--expected-revision", str(REV + 1), "--out", str(out)]
        )
        == 2
    )
    assert not out.exists()


def test_revision_change_mid_census_fails_closed(workspace, monkeypatch):
    prior = m.bind_pair

    def changed(*args, **kwargs):
        result = prior(*args, **kwargs)
        con = sqlite3.connect(workspace)
        con.execute("update metadata set value=value+1 where key='revision'")
        con.commit()
        con.close()
        return result

    monkeypatch.setattr(m, "bind_pair", changed)
    with pytest.raises(ValueError, match="revision mismatch"):
        m.census(workspace, REV)


def test_cli_default_json_and_existing_output(workspace, tmp_path, capsys):
    out = tmp_path / "report.json"
    argv = ["--workspace", str(workspace), "--expected-revision", str(REV), "--out", str(out)]
    assert m.main(argv) == 0
    human = capsys.readouterr().out
    assert "machine HOLD=1" in human and "current_observation" not in human
    before = out.read_bytes()
    assert m.main(argv) == 2
    assert out.read_bytes() == before
    outfile = tmp_path / "machine.json"
    assert m.main(argv[:-1] + [str(outfile), "--verbose", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["counts"]["machine_candidates_only"] == 1


def test_partial_budget_explicit(workspace, tmp_path, capsys):
    out = tmp_path / "partial.json"
    assert (
        m.main(
            [
                "--workspace",
                str(workspace),
                "--expected-revision",
                str(REV),
                "--out",
                str(out),
                "--max-sources",
                "1",
            ]
        )
        == 1
    )
    assert not json.loads(out.read_bytes())["complete_source_census"]
    assert "partial" in capsys.readouterr().out


def test_known_proof_requires_identical_bindings():
    result = dict(
        candidate_prior_date="2015-07-31", current_observation=dict(time="20:00", direction="U")
    )
    bindings = {
        k: "seal"
        for k in (
            "source_digest",
            "source_id",
            "source_payload_sha256",
            "previous_source_id",
            "previous_source_payload_sha256",
            "detail_payload_sha256",
            "previous_detail_payload_sha256",
            "page_payload_sha256",
            "previous_page_payload_sha256",
        )
    }
    known = dict(bindings, date="2015-07-31", time="20:00", direction="U")
    assert m.classify_proof(result, known, bindings)
    assert not m.classify_proof(result, known, dict(bindings, detail_payload_sha256="changed"))


def test_prior_independent_proof_still_diagnostic_only(workspace, tmp_path):
    original = m.census(workspace, REV)["candidates"][0]
    root = tmp_path / "proofs"
    root.mkdir()
    witness = root / "evidence.bin"
    witness.write_bytes(b"synthetic independently sealed evidence")
    current = dict(
        matches=[
            dict(
                source_id=original["source_id"],
                source_payload_sha256=original["source_payload_sha256"],
                decisions=[dict(observation_id=original["current_observation_id"])],
            )
        ],
        detail_payload_sha256=original["detail_payload_sha256"],
        page_payload_sha256=original["page_payload_sha256"],
    )
    previous = dict(
        matches=[
            dict(
                source_id=original["previous_source_id"],
                source_payload_sha256=original["previous_source_payload_sha256"],
                decisions=[dict(observation_id=original["previous_observation_id"])],
            )
        ],
        detail_payload_sha256=original["previous_detail_payload_sha256"],
        page_payload_sha256=original["previous_page_payload_sha256"],
    )
    proof = dict(
        revision=REV,
        lot=LOT,
        page_ref=original["page_ref"],
        source_digest=DIGEST,
        date="2015-07-31",
        time="20:00",
        direction="U",
        proof={witness.name: hashlib.sha256(witness.read_bytes()).hexdigest()},
        current=current,
        previous=previous,
    )
    (root / "bene-P01-proof.json").write_text(json.dumps(proof), encoding="utf-8")
    report = m.census(workspace, REV, proof_root=root)
    assert report["counts"]["known_verified_examples"] == 1
    r = report["candidates"][0]
    assert r["disposition"] == "INDEPENDENT_CONFIRMED_IN_SEALED_PROOF"
    assert r["date_resolution"] is None and r["production_action"] is None
    assert r["reviewed_page"] is True
    assert r["usage"] == "PREVIOUS_AI_REVIEW_DIAGNOSTIC_ONLY"
    for kind in ("operational", "recovery", "corrective_parse", "review", "gap_closure"):
        assert r[f"{kind}_eligible"] is False
        assert report[f"{kind}_eligible_count"] == 0
    assert "operational_queue" not in report
    witness.write_bytes(b"changed")
    with pytest.raises(ValueError, match="proof hash mismatch"):
        m.census(workspace, REV, proof_root=root)


def test_progress_heartbeat_reports_wait_without_fake_completion(workspace, monkeypatch, caplog):
    import logging
    import time

    baseline = m.progress_operation
    lookup = m.bind_pair

    def accelerated(stage, **kwargs):
        return baseline(stage, interval=0.01, **kwargs)

    def delayed_lookup(*args, **kwargs):
        time.sleep(0.06)
        return lookup(*args, **kwargs)

    monkeypatch.setattr(m, "progress_operation", accelerated)
    monkeypatch.setattr(m, "bind_pair", delayed_lookup)
    with caplog.at_level(logging.INFO):
        result = m.census(workspace, REV)
    assert result["counts"]["machine_candidates_only"] == 1
    assert any(
        "heartbeat" in rec.message and "nessun elemento completato" in rec.message
        for rec in caplog.records
    )
    assert any("fine | stato=success" in rec.message for rec in caplog.records)
