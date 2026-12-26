"""Live inspector reloads published outputs without restarting its catalog."""
import csv
from conftest import detached_fixture_catalog
import json

import pytest

from api import inspector as server
from api.server import create_app, logger as api_logger
from fastapi.testclient import TestClient


def replace_csv(path, row):
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(row))
        writer.writeheader()
        writer.writerow(row)
    tmp.replace(path)


def publish(base, decision, time):
    events = base / "events"
    events.mkdir(exist_ok=True)
    replace_csv(events / "pages.csv", dict(source_doc_json="doc.json", page_no=1,
                                           page_ref="doc.json#p1", decision=decision))
    replace_csv(events / "events.csv", dict(source_doc_json="doc.json", source_page_no=1,
                                            event_time_hhmm=time))
    tmp = events / "evidence.tmp"
    tmp.write_text(json.dumps(dict(page_ref="doc.json#p1", parser_trace=[
        dict(direction="E", time=time, bbox=[1, 1, 2, 2])])) + "\n", encoding="utf-8")
    tmp.replace(events / "page_evidence.jsonl")


def test_catalog_refreshes_all_artifacts(tmp_path):
    base = tmp_path / "lot"
    docs = base / "documents/docs"
    docs.mkdir(parents=True)
    (docs / "doc.json").write_text(json.dumps(dict(source={}, document=dict(page_count=1),
        layout=dict(pages=[dict(page_no=1, width=100, height=100)]))), encoding="utf-8")
    publish(base, "old", "08:00")
    catalog = detached_fixture_catalog(tmp_path)
    old_revision = catalog.revision("lot")
    old = catalog.page("lot", "doc.json", 1)
    assert old["diagnostic"]["decision"] == "old"
    assert old["events"][0]["event_time_hhmm"] == "08:00"
    publish(base, "new", "09:00")
    assert catalog.revision("lot") != old_revision
    assert catalog.documents("lot")["doc.json"]["pages"][1]["decision"] == "new"
    new = catalog.page("lot", "doc.json", 1)
    assert new["events"][0]["event_time_hhmm"] == "09:00"
    assert any(o["label"] == "E 09:00" for o in new["overlays"])
    journal = base / ".publication/pending.json"
    journal.parent.mkdir()
    journal.write_text("[]", encoding="utf-8")
    with pytest.raises(server.PublicationChanged):
        catalog.page("lot", "doc.json", 1)
    journal.unlink()
    assert catalog.page("lot", "doc.json", 1)["diagnostic"]["decision"] == "new"


def test_catalog_marks_legacy_and_obsolete(tmp_path):
    base = tmp_path / "lot"
    docs = base / "documents/docs"
    docs.mkdir(parents=True)
    (docs / "doc.json").write_text(json.dumps(dict(source={}, document=dict(page_count=1),
        layout=dict(pages=[dict(page_no=1, width=100, height=100)]))), encoding="utf-8")
    publish(base, "old", "08:00")
    catalog = detached_fixture_catalog(tmp_path)
    assert catalog.page("lot", "doc.json", 1)["parser_provenance"]["status"] == "legacy"
    current = server.current_parser()
    manifest = dict(current, run_id="run1", parser_fingerprint="fp", status="complete")
    path = base / "events" / server.MANIFEST_NAME
    path.write_text(json.dumps(manifest), encoding="utf-8")
    assert catalog.page("lot", "doc.json", 1)["diagnostic"]["parser_run_id"] == "run1"
    assert catalog.parser_version("lot")["status"] == "current"
    path.write_text(json.dumps(dict(manifest, code_fingerprint="old")), encoding="utf-8")
    assert catalog.parser_version("lot")["status"] == "obsolete"


def test_validation_issues_with_and_without_coordinates(tmp_path):
    base = tmp_path / "lot"
    docs = base / "documents/docs"
    docs.mkdir(parents=True)
    (docs / "doc.json").write_text(json.dumps(dict(source={}, document=dict(page_count=1),
        layout=dict(pages=[dict(page_no=1, width=100, height=100)]))), encoding="utf-8")
    publish(base, "parsed", "08:00")
    evidence = {"page_ref": "doc.json#p1", "validation": {"metrics": {"daily_rows": {"matched": 0, "total": 1}},
        "issues": [{"kind": "unmatched_daily_row", "text": "01 LU", "bbox": [1, 1, 20, 4], "reason": "unmatched_daily_rows"},
                   {"kind": "output_event_validation", "event_id": "e1", "reason": "unsupported_output_event", "bbox": None}]}}
    (base / "events/page_evidence.jsonl").write_text(json.dumps(evidence)+"\n", encoding="utf-8")
    catalog = detached_fixture_catalog(tmp_path)
    page = catalog.page("lot", "doc.json", 1)
    assert page["validation_available"]
    assert [issue["kind"] for issue in page["validation_issues"]] == ["unmatched_rows", "unsupported_events"]
    assert any(o["kind"] == "unmatched_rows" for o in page["overlays"])
    assert page["validation_issues"][1]["bbox"] is None


def test_uncertain_signals_keep_identity_and_fallback_geometry(tmp_path):
    base = tmp_path / "lot"
    docs = base / "documents/docs"
    docs.mkdir(parents=True)
    (docs / "doc.json").write_text(json.dumps(dict(source={}, document=dict(page_count=1),
        layout=dict(pages=[dict(page_no=1, width=100, height=100, lines=[
            dict(line_id="l1", text="01 E 08:00", x0=1, y0=2, x1=40, y1=5)
        ])]))), encoding="utf-8")
    publish(base, "parsed", "08:00")
    evidence = dict(page_ref="doc.json#p1", uncertain=[
        dict(text="E08:00", line_id="l1", bbox=None, reason="incompatible_source_anchor"),
        dict(text="U1?:00", line_id="l1", bbox=[10, 2, 20, 5]),
        dict(text="E09:00", line_id="missing", bbox=None)])
    (base / "events/page_evidence.jsonl").write_text(json.dumps(evidence)+"\n", encoding="utf-8")
    page = detached_fixture_catalog(tmp_path).page("lot", "doc.json", 1)
    first, second, third = page["ambiguities"]
    assert first["bbox"] == [1, 2, 40, 5]
    assert first["detail"]["bbox"] is None
    assert first["origin"] == "source line fallback"
    assert second["bbox"] == [10, 2, 20, 5]
    assert third["bbox"] is None
    assert [o for o in page["overlays"] if o["kind"] == "ambiguities"] == [first, second]
    assert len({issue["id"] for issue in page["ambiguities"]}) == 3


def test_http_logging_and_error_diagnostics(tmp_path, caplog, monkeypatch):
    import logging

    base = tmp_path / "lot"
    docs = base / "documents/docs"
    docs.mkdir(parents=True)
    (docs / "doc.json").write_text(json.dumps(dict(source={}, document=dict(page_count=1),
        layout=dict(pages=[dict(page_no=1, width=100, height=100)]))), encoding="utf-8")
    publish(base, "parsed", "08:00")
    catalog = detached_fixture_catalog(tmp_path)
    with TestClient(create_app(tmp_path, tmp_path / "state", catalog=catalog), base_url="http://localhost") as client:
        def request(path):
            route = path.split("?", 1)[0]
            before = len(caplog.records)
            response = client.get(path)
            status = response.status_code
            if route != "/api/revision" or api_logger.isEnabledFor(logging.DEBUG):
                assert any("http_request" in record.message and f"route={route} | status={status}" in record.message
                           for record in caplog.records[before:]), "Missing HTTP request log"
            return status

        caplog.set_level(logging.INFO, logger=api_logger.name)
        assert request("/api/lots") == 200
        assert request("/api/revision?lot=lot") == 200
        assert "route=/api/lots | status=200" in caplog.text
        assert "route=/api/revision" not in caplog.text
        assert request("/api/page?lot=lot&doc=PRIVATE_EMPLOYEE&page=1") == 404
        assert "route=/api/page | status=404" in caplog.text
        assert "PRIVATE_EMPLOYEE" not in caplog.text

        caplog.set_level(logging.DEBUG, logger=api_logger.name)
        assert request("/api/revision?lot=lot") == 200
        assert "route=/api/revision | status=200" in caplog.text
        journal = base / ".publication/pending.json"
        journal.parent.mkdir()
        journal.write_text("[]", encoding="utf-8")
        assert request("/api/documents?lot=lot") == 503
        assert "outcome=publishing" in caplog.text
        journal.unlink()

        def fail(*args):
            raise RuntimeError("PRIVATE_EXCEPTION_CONTENT")

        monkeypatch.setattr(catalog, "page", fail)
        assert request("/api/page?lot=lot&doc=doc.json&page=1") == 500
        assert "error=RuntimeError" in caplog.text
        assert "stack=" in caplog.text
        assert "route=/api/page | status=500" in caplog.text
        assert "PRIVATE_EXCEPTION_CONTENT" not in caplog.text
        assert "duration_ms=" in caplog.text


def test_catalog_uses_adopted_semantic_projections_without_events(tmp_path):
    import shutil
    from core.semantic.parsing import publish_parsed
    from core.semantic.source import adopt_existing, pending_path
    from core.semantic.merge import merge_integrations
    from test_semantic_pipeline import publish as fixture
    base = tmp_path / "lot"
    fixture(base)
    info = publish_parsed(base)
    adopt_existing(base)
    merge_integrations(base)
    catalog = detached_fixture_catalog(tmp_path)
    before = catalog.page("lot", "card.json", 1)
    assert before["semantic"]["parsed"]["generation"] == info["generation"]
    assert before["trace_available"] and before["events"]
    shutil.rmtree(base / "events")
    after = catalog.page("lot", "card.json", 1)
    assert after == before
    assert after["parser_provenance"]["run"]["run_id"] == catalog.parser_version("lot")["run"]["run_id"]
    assert not (base / "events").exists()
    pending_path(base).write_text('{"phase":"ready"}')
    with pytest.raises(server.PublicationChanged):
        catalog.page("lot", "card.json", 1)


def test_scoped_sqlite_revision_does_not_require_legacy_generation(tmp_path):
    base = tmp_path / "lot"
    pointer = base / "parsed/run_manifest.json"
    pointer.parent.mkdir(parents=True)
    parsed = {"storage": "sqlite", "generation": "a" * 64,
              "scoped_parser": {"documents": {"one": {}}}}
    pointer.write_text(json.dumps(parsed), encoding="utf-8")
    catalog = object.__new__(server.Catalog)
    catalog.lots = {"lot": base}
    before = catalog.revision("lot")
    parsed["generation"] = "b" * 64
    parsed["scoped_parser"]["documents"]["two"] = {}
    pointer.write_text(json.dumps(parsed), encoding="utf-8")
    assert catalog.revision("lot") != before
