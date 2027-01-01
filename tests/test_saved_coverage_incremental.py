"""Exercise the existing saved-coverage CLI without a live cohort or pipeline."""
from contextlib import closing
import csv
import hashlib
import json
import sqlite3

import pytest

from core.workspace import saved_coverage_io as coverage
from core.workspace.canonical_page_state import POLICY
from scripts import audit_saved_coverage as cli


OLD, NEW = "a" * 64, "b" * 64


@pytest.mark.parametrize("kind", ["text_match", "proposal", "empty_supported", "hold", "ocr", "invalid"])
@pytest.mark.parametrize("state,reason", [("READY", "diagnostic_residual"), ("EXCLUDED", "not_attendance"),
                                          ("CLOSED_WITH_LIMITATIONS", "accepted_limitation")])
def test_native_population_read_only(tmp_path, monkeypatch, capsys, caplog, kind, state, reason):
    import time
    import zlib
    from core.pipeline import progress
    from core.pipeline.fingerprints import fingerprint
    from core.workspace import saved_coverage, saved_coverage_current, coverage_assessment_shadow

    cohort(tmp_path)
    path = projection(tmp_path)
    source = dict(page_no=1, source_digest=NEW, page_ref="new")
    layout = dict(page_no=1, words=[dict(confidence=0.9 if kind == "ocr" else None)])
    event = dict(id="e", type="event", page_ref="new", value=dict(event_kind="E"))
    n = int(kind != "empty_supported")
    page = dict(page_ref="new", page_record=source, entities=[event] * n,
                geometry=dict(layout_revision="bad" if kind == "invalid" else fingerprint(layout)),
                integration_context=dict(page=source, spatial_context=layout))
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE detail_projection(lot,ref,payload);
            CREATE TABLE ready_projection(lot,ref,entity_id,payload);
        """)
        db.execute("INSERT INTO detail_projection VALUES('B','new',?)",
                   (zlib.compress(json.dumps(dict(page=page)).encode()),))
        db.execute("""UPDATE explorer_projection SET payload=json_set(payload,'$.events',?,
                   '$.page_state',?,'$.page_state_reason',?) WHERE lot='B'""", (n, state, reason))
        if n:
            db.execute("INSERT INTO ready_projection VALUES('B','new','e',?)", (json.dumps(event["value"]),))
        db.commit()
    before = path.read_bytes()
    ref = dict(lot="B", state=state)
    item = dict(key=NEW + "-1", events=n, references=[ref], state=state,
                coverage="conditional", archive_reason=None)
    items = [item, dict(item, key=OLD + "-1", archive_reason="open_zones", coverage="undetermined"),
             dict(item, key=NEW + "-2", state="mixed", references=[ref, dict(ref, state="REVIEW_REQUIRED")]),
             dict(item, key=NEW + "-3", coverage="confirmed")]

    def snapshot(*args, **kwargs):
        assert kwargs["details"]
        return dict(items=items, revision=11, archive_revision=7, invalid_references=0,
                    pages=len(items), event_counts_unknown=0)

    def score(p, events):
        assert p == page and events == [event] * n and kind not in {"ocr", "invalid"}
        if kind == "hold":
            time.sleep(.15)
        return dict(status=kind, reason="fixture", changes=[dict(action="date")] if kind == "proposal" else [])

    if kind == "hold":
        op = progress.progress_operation
        monkeypatch.setattr(progress, "progress_operation", lambda *a, **k: op(*a, **k, interval=.02))
    monkeypatch.setattr(saved_coverage_current, "current", snapshot)
    monkeypatch.setattr(saved_coverage if n else coverage_assessment_shadow,
                        "native_proposals" if n else "native_empty", score)
    args = ["--runs", str(tmp_path), "--simulate-native-population"]
    with pytest.raises(SystemExit):
        cli.main(args)
    args.append("--current")
    with pytest.raises(SystemExit):
        cli.main(args + ["--update-summary", "--cumulative", "unused"])
    code = 2 if kind == "invalid" else 0
    with caplog.at_level("INFO"):
        assert cli.main(args) == code
    assert "Native population" in caplog.text
    if kind == "hold":
        assert "heartbeat" in caplog.text and "checking saved layouts" in caplog.text
    line = capsys.readouterr().out
    assert "no writes" in line and NEW not in line
    assert cli.main(args + ["--json", "--verbose"]) == code
    data = json.loads(capsys.readouterr().out)
    assert data["groups"]["mixed"]["conditional"]["alias_hold"] == 1
    assert data["groups"][state]["undetermined"]["archived"] == 1
    assert data["groups"][state]["conditional"][kind] == 1
    if kind == "invalid":
        assert data["errors"] == {"unbound_source_or_layout": 1}
    assert data["summary"]["scope"] == 3 and data["summary"]["dates"] == int(kind == "proposal")
    assert len(data["items"]) == data["summary"]["native"] == int(kind not in {"ocr", "invalid"})
    assert path.read_bytes() == before

    if kind == "text_match":
        with closing(sqlite3.connect(path)) as db:
            db.execute("UPDATE metadata SET value=12")
            db.commit()
        assert cli.main(args) == 1
        assert not capsys.readouterr().out


def write_csv(path, rows):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0], delimiter=";")
        writer.writeheader()
        writer.writerows(rows)


def cohort(root):
    accepted = root / "recovery/accepted"
    accepted.mkdir(parents=True)
    write_csv(accepted / "pages.csv", [dict(key=OLD + "-1", lot="A", reason="open_zones")])
    summary = dict(pages=1, revision=7, reasons={"open_zones": 1}, lots={"A": {"open_zones": 1}})
    (accepted / "summary.json").write_text(json.dumps(summary))
    return accepted


def inventories(archive):
    archive.mkdir()
    for name, seal in (("ref3759.csv", "impronte3759.json"),
                       ("esteso-ref3759.csv", "esteso-sha3759.json"),
                       ("raccordo3772.csv", "impronte3772.json")):
        path = archive / name
        write_csv(path, [dict(key=OLD + "-1", lot="A", ref="old")])
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        (archive / seal).write_text(json.dumps({"output": {name: digest}}))


def projection(root, *, duplicate=False, reviewed=False):
    path = root / ".workspace.sqlite"
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE metadata(key,value);
            INSERT INTO metadata VALUES('revision',11);
            CREATE TABLE documents(lot,id,payload);
            CREATE TABLE pages(lot,doc,number,ref);
            CREATE TABLE explorer_projection(lot,ref,stage,payload);
        """)
        row = dict(source_sha256=NEW, page=1, ref="new", page_state_policy=POLICY,
                   page_state="READY", page_state_stage="effective", page_state_reason="diagnostic_residual",
                   operational_queue_eligible=False, diagnostic_only=True, coverage_basis="user_attested",
                   independent_coverage_confirmed=False, manual_reviewed=False, events=1, residual_gaps=0)
        if reviewed:
            row.update(page_state_reason="AI_reviewed_success", review_status="ok",
                       ai_review_receipt_sha="d" * 64, coverage_basis="unknown")
        refs = [("A", OLD, "old"), ("B", NEW, "new")]
        if duplicate:
            refs.append(("C", NEW, "alias"))
        for lot, sha, ref in refs:
            db.execute("INSERT INTO documents VALUES(?,?,?)", (lot, ref, json.dumps(dict(source_digest=sha))))
            db.execute("INSERT INTO pages VALUES(?,?,1,?)", (lot, ref, ref))
            # Parsing even one archived Effective payload would fail.
            raw = "must not read" if sha == OLD else json.dumps(dict(row, ref=ref))
            db.execute("INSERT INTO explorer_projection VALUES(?,?,'effective',?)", (lot, ref, raw))
        db.commit()
    return path


def scope(root, *, aliases=1):
    path = root / "scope.csv"
    incoming = dict(key=NEW + "-1", lot="B", state="READY", aliases=aliases, events=1,
                    calendar="full", reason="unproved", result="unknown", month="2026-01", Explorer="")
    write_csv(path, [dict(incoming, key=OLD + "-1", lot="alias"), incoming])
    return path


@pytest.mark.parametrize("aliases,reviewed,reason", [
    (1, False, "missing_inventory"), (1, True, "missing_inventory"), (2, False, "alias_review"),
])
def test_incremental_cli_reuses_identity_and_never_admits_by_status(tmp_path, capsys, aliases, reviewed, reason):
    accepted = cohort(tmp_path)
    archive = tmp_path / "archive"
    inventories(archive)
    output = tmp_path / "result"
    path = projection(tmp_path, duplicate=aliases == 2, reviewed=reviewed)
    source = scope(tmp_path, aliases=aliases)
    protected = [path, *archive.iterdir(), *accepted.iterdir()]
    before = [f.read_bytes() for f in protected]
    args = ["--runs", tmp_path, "--archive", archive, "--scope", source, "--output", output, "--json"]
    assert cli.main(list(map(str, args))) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["reused"] == result["pages"] == 1
    assert result["reasons"] == {reason: 1}
    row, = coverage.records(output / "pages.csv")
    assert row["key"] == NEW + "-1" and row["baseline"] == "READY"
    assert [f.read_bytes() for f in protected] == before
    assert not list(tmp_path.glob("*.sqlite-*"))


def test_import_reuses_project_archive_beside_runs(tmp_path):
    from core.workspace.saved_coverage_intake import incoming

    runs = tmp_path / "runs"
    runs.mkdir()
    cohort(tmp_path)
    document = dict(source_digest=OLD, pages=[dict(page_record=dict(source_digest=OLD, page_no=1))])
    assert incoming(runs, None, [document]) == (set(), {"open_zones": 1})
    assert not list(runs.iterdir())


def test_scope_refuses_incomplete_closed_registry(tmp_path, capsys):
    accepted = cohort(tmp_path)
    summary = accepted / "summary.json"
    summary.write_text(json.dumps(dict(pages=2, revision=7, reasons={}, lots={})))
    args = ["--runs", str(tmp_path), "--scope", str(scope(tmp_path))]
    assert cli.main(args) == 1
    assert not capsys.readouterr().out
    assert not (tmp_path / ".workspace.sqlite").exists()


def test_import_sync_and_explorer_share_read_only_selection(tmp_path, monkeypatch, caplog):
    import logging

    from fastapi.testclient import TestClient

    from api.security import SecuritySettings
    from api.server import create_app
    from core.workspace.store import Workspace
    from test_semantic_pipeline import publish, publish_parsed

    caplog.set_level(logging.INFO)
    accepted = cohort(tmp_path)
    source = (accepted / "pages.csv").read_bytes()
    ws = Workspace(tmp_path / ".workspace.sqlite")
    ws.initialize()
    with ws.transaction(write=True) as db:
        db.execute("INSERT INTO metadata VALUES('canonical_page_state',?)", (POLICY,))
        db.execute("CREATE TABLE canonical_review_history(lot,ref,status,digest,page,reasons)")
    seen = []
    original = coverage.projection

    def observe(db, keys):
        seen.append(set(keys))
        before = db.total_changes
        rows = original(db, keys)
        assert before == db.total_changes
        return rows

    monkeypatch.setattr(coverage, "projection", observe)
    lot = "Block/lot"
    root = tmp_path / lot
    publish(root, resolved=True, source_digest=OLD)
    publish_parsed(root)
    ws.import_lot(lot, root)
    assert not seen and "archived=1" in caplog.text
    publish(root, resolved=True, source_digest=NEW)
    publish_parsed(root)
    assert ws.sync_lot(lot)["changed"]
    assert seen == [{NEW + "-1"}]
    assert "indeterminate=1" in caplog.text and "rechecked_archived=0" in caplog.text
    before = ws.pages(lot)
    assert before["total"] == 1 and before["summary"]["ready_events"] == 2
    assert before["rows"][0]["detail"]["page_state"] == "REVIEW_REQUIRED"
    assert not before["rows"][0]["detail"]["independent_coverage_confirmed"]
    alias = tmp_path / "Block/other"
    publish(alias, resolved=True, source_digest=NEW)
    publish_parsed(alias)
    ws.import_lot("Block/other", alias)
    assert seen == [{NEW + "-1"}] and "existing=1" in caplog.text
    assert not ws.sync_lot(lot)["changed"]
    current = ws.pages(lot)
    with TestClient(create_app(tmp_path, tmp_path / "state", SecuritySettings()),
                    base_url="http://localhost") as client:
        response = client.get("/api/explorer", params={"lot": lot, "stage": "effective"})
        assert response.status_code == 200 and response.json()["workspace"]
        assert response.json()["total"] == 1
    assert ws.pages(lot) == current
    assert (accepted / "pages.csv").read_bytes() == source
    assert not (tmp_path / "diagnostics/analyze-documents").exists()


def test_selection_holds_incomplete_archive_and_omits_staged_alias(tmp_path, caplog):
    from core.workspace.saved_coverage_intake import incoming

    accepted = cohort(tmp_path)
    path = projection(tmp_path)
    doc = dict(source_digest=NEW, pages=[dict(page_record=dict(page_no=1, source_digest=NEW))])
    with closing(sqlite3.connect(path)) as db:
        db.execute("UPDATE documents SET lot=':parse:test' WHERE lot='B'")
        db.execute("UPDATE pages SET lot=':parse:test' WHERE lot='B'")
        before = db.total_changes
        pending, archived = incoming(tmp_path, db, [doc, doc])
        assert pending == {NEW + "-1"} and not archived
        (accepted / "summary.json").write_text("{}")
        assert incoming(tmp_path, db, [doc]) is None
        assert "no pages selected" in caplog.text
        assert db.total_changes == before


def test_pending_sibling_only_and_unbound_alias_cannot_confirm(tmp_path):
    path = projection(tmp_path, duplicate=True)
    with closing(sqlite3.connect(path)) as db:
        db.execute("INSERT INTO pages VALUES('B','new',2,'closed')")
        db.execute("INSERT INTO explorer_projection VALUES('B','closed','effective','must not read')")
        db.execute("""UPDATE explorer_projection SET payload=json_set(payload,
                    '$.independent_coverage_confirmed',json('true'),
                    '$.coverage_basis','independent_whole_page') WHERE lot IN ('B','C') AND ref!='closed'""")
        db.execute("INSERT INTO documents VALUES(':parse:staging','card',?)",
                   (json.dumps(dict(source_digest=NEW)),))
        db.execute("INSERT INTO pages VALUES(':parse:staging','card',1,'pending')")
        requested = {NEW + "-1"}
        aliases = coverage.projection(db, requested)[NEW + "-1"]
        assert len(aliases) == 2 and coverage.confirmed(aliases)
        db.execute("DELETE FROM explorer_projection WHERE ref='alias'")
        assert not coverage.confirmed(coverage.projection(db, requested)[NEW + "-1"])
        with pytest.raises(ValueError, match="physical page"):
            coverage.projection(db, {NEW + "-01"})


def test_closed_registry_is_reused_and_waits_are_visible(tmp_path, monkeypatch, caplog):
    import logging
    import time
    from core.pipeline.progress import progress_operation
    from core.workspace import saved_coverage_intake as intake

    accepted = cohort(tmp_path)
    doc = dict(source_digest=OLD, pages=[dict(page_record=dict(page_no=1, source_digest=OLD))])
    original = coverage.records
    reads = []

    def delayed(path):
        reads.append(path)
        time.sleep(0.12)
        yield from original(path)

    monkeypatch.setattr(coverage, "records", delayed)
    monkeypatch.setattr(intake, "progress_operation",
                        lambda *a, **k: progress_operation(*a, **k, interval=0.02))
    with caplog.at_level(logging.INFO):
        for _ in range(2):
            selected = intake.incoming(tmp_path, None, [doc])
            assert selected == (set(), {"open_zones": 1})
            intake.inspect_new(None, selected)
    assert reads == [accepted / "pages.csv"]
    assert sum("reusing accepted physical keys" in event.message for event in caplog.records) >= 2
    assert "archived=1 archived_bound=0 new=0" in caplog.text
