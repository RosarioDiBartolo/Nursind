"""Check real source edits against the migrated Workspace projection."""
import json
import sqlite3

import pytest

from api.inspector import Catalog, InspectorService
from core.workspace.canonical_projection_materializer import publication_binding
from core.workspace.page_state_migration import reconcile_shadow
from core.workspace.store import Workspace
from test_semantic_pipeline import publish, publish_parsed


def test_published_page_reconciles_evidence_and_queue_in_each_transaction(tmp_path, monkeypatch):
    root = tmp_path / "artifacts"
    publish(root, resolved=True, page_count=2)
    publish_parsed(root)
    ws = Workspace(tmp_path / "fixture-shadow.sqlite")
    ws.initialize()
    lot = "Blocco 2-input/Fixture/artifacts"
    ws.import_lot(lot, root)
    revision = ws.pages(lot)["revision"]
    ledger = dict(schema="nursind.delivery_review_history_scope.v1", revision=revision, records=[])
    reconcile_shadow(ws.path, revision, ledger, tmp_path / "migration.json")
    ref, other = (row["ref"] for row in ws.pages(lot)["rows"])
    service = InspectorService(Catalog(tmp_path, fixture_roots={lot: root}), tmp_path / "inspector")
    service.workspace = ws

    def snapshot(neighbor=None):
        with ws.transaction() as db:
            generation = ws._revision(db)
            rows = {r[0]: r[1] for r in db.execute(
                "SELECT ref,payload FROM explorer_projection WHERE lot=? AND stage='effective'", (lot,)
            )}
            if neighbor is not None:
                assert rows[other] == neighbor
            current = json.loads(rows[ref])
            expected = int(current["page_state"] == "REVIEW_REQUIRED")
        scope = dict(collection="1", lot=lot, delivery_state="REVIEW_REQUIRED")
        for grouping in ("", "category"):
            reply = service.get("/api/explorer", dict(scope, group_by=grouping))
            assert reply.status == 200
            result = reply.body
            assert result["workspace_revision"] == generation
            assert result["total"] == result["filtered_summary"]["delivery_review_pages"] == expected
            if grouping:
                assert sum(row["pages"] for row in result["groups"]) == expected
        return current, rows[other], generation

    initial, neighbor, rev = snapshot()
    assert initial["page_state_reason"] == "published_delivery"
    view = ws.page(lot, ref)["parsed"]["integration_context"]
    ws.import_ai(lot, dict(schema="nursind.observations.v2", source={"type": "ai", "model": "fixture",
                      "run_id": "two-open-obligations"}, pages=[dict(
        page_ref=ref, revision=view["revision"], source_digest=view["page"]["source_digest"],
        status="ok", observations=[
            dict(type="event", day=None, time="08:03", direction="E"),
            dict(type="event", day=None, time="18:07", direction="U"),
        ])]), expected=rev)
    opened, _, rev = snapshot(neighbor)
    assert opened["page_state"] == "REVIEW_REQUIRED"
    assert opened["delivery_counts"]["ai_not_recovered"] == 2
    work = ws.page(lot, ref)
    one, two = [d["observation_id"] for d in work["decisions"] if d.get("observation_id")]
    ws.edit_observation(lot, ref, one, "REJECT", {}, "Verified against source", expected=rev)
    partial, _, rev = snapshot(neighbor)
    assert partial["page_state"] == "REVIEW_REQUIRED"
    assert partial["delivery_counts"]["ai_not_recovered"] == 1
    assert not partial["operational_queue_eligible"]

    with monkeypatch.context() as transient:
        def fail(*args, **kwargs):
            raise RuntimeError("Injected failure after projecting")
        transient.setattr(ws, "_record", fail)
        with pytest.raises(RuntimeError, match="Injected failure"):
            ws.edit_observation(lot, ref, two, "REJECT", {}, "Verified against source", expected=rev)
    assert snapshot(neighbor) == (partial, neighbor, rev)

    closed = ws.edit_observation(lot, ref, two, "REJECT", {}, "Verified against source", expected=rev)
    ready, _, rev = snapshot(neighbor)
    assert ready["page_state"] == "READY" and ready["page_state_reason"] == "published_delivery"
    assert ready["coverage_basis"] == "unknown"
    source = next(s for s in closed["sources"] if s["payload"].get("observation_id") == two)
    ws.delete_manual_sources(lot, ref, source["id"], expected=rev)
    reopened, _, _ = snapshot(neighbor)
    assert reopened["page_state"] == "REVIEW_REQUIRED"
    assert reopened["delivery_counts"]["ai_not_recovered"] == 1
    assert reopened["published_delivery_binding"] == ready["published_delivery_binding"]
    assert reopened["review_history_present"] and not reopened["operational_queue_eligible"]


def test_exact_gap_confirmation_preserves_limitations_and_reopens_on_revoke(tmp_path, monkeypatch):
    from core.semantic import convert

    monkeypatch.setattr(convert, "ocr_issues", lambda *_: [
        dict(reason="low_confidence_date_or_clock", word_indices=[10], line_id="l1",
             text="12", confidence=35),
        dict(reason="low_confidence_date_or_clock", word_indices=[30], line_id="l1",
             text="U14:00", confidence=40),
    ])
    root = tmp_path / "artifacts"
    publish(root, resolved=True)
    publish_parsed(root)
    ws = Workspace(tmp_path / "confirm-shadow.sqlite")
    ws.initialize()
    ws.import_lot("lot", root)
    revision = ws.pages("lot")["revision"]
    ledger = dict(schema="nursind.delivery_review_history_scope.v1", revision=revision, records=[])
    reconcile_shadow(ws.path, revision, ledger, tmp_path / "confirm-report.json")
    ref = ws.pages("lot")["rows"][0]["ref"]
    before = ws.page("lot", ref)
    gaps = [g["gap_id"] for g in before["page"]["gaps"] if g["type"] == "ocr_quality"]
    assert len(gaps) == 2
    with sqlite3.connect(ws.path) as db:
        original_events = db.execute("SELECT * FROM ready_projection ORDER BY entity_id").fetchall()
    one = ws.confirm_gap("lot", ref, gaps[0], "Exact text checked", expected=revision)
    assert ws.pages("lot")["rows"][0]["state"] == "REVIEW_REQUIRED"
    both = ws.confirm_gap("lot", ref, gaps[1], "Exact clock checked", expected=one["revision"])
    row = ws.pages("lot")["rows"][0]["detail"]
    assert row["page_state"] == "CLOSED_WITH_LIMITATIONS"
    assert {g["id"] for g in row["gap_evidence"] if g.get("disposition_revision")} == set(gaps)
    assert row["review_history_present"] and not row["operational_queue_eligible"]
    source = next(s for s in both["sources"] if s["payload"].get("gap_id") == gaps[1])
    ws.delete_manual_sources("lot", ref, source["id"], expected=both["revision"])
    assert ws.pages("lot")["rows"][0]["state"] == "REVIEW_REQUIRED"
    with sqlite3.connect(ws.path) as db:
        assert db.execute("SELECT * FROM ready_projection ORDER BY entity_id").fetchall() == original_events


def test_publication_binding_tracks_layout_and_source():
    row = dict(source_sha256="source", page=7)
    page = dict(page_record=dict(source_digest="source", page_no="7"),
                geometry=dict(layout_revision="first", rotation_ccw=0))
    binding = publication_binding(row, {"page": page})
    assert binding == ["source", 7, "first", 0]
    page["geometry"]["layout_revision"] = "second"
    assert publication_binding(row, {"page": page}) != binding
    page["page_record"]["source_digest"] = "different"
    assert publication_binding(row, {"page": page}) is None
