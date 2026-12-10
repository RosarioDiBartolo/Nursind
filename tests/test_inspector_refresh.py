"""Live inspector reloads published outputs without restarting its catalog."""
import csv
import importlib.util
import json
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location(
    "inspector_server", Path(__file__).resolve().parents[1] / "tools/page-inspector/server.py"
)
server = importlib.util.module_from_spec(spec)
spec.loader.exec_module(server)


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
    catalog = server.Catalog(tmp_path)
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
    catalog = server.Catalog(tmp_path)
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
    catalog = server.Catalog(tmp_path)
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
    page = server.Catalog(tmp_path).page("lot", "doc.json", 1)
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
    from threading import Thread
    from time import monotonic, sleep
    from urllib.error import HTTPError
    from urllib.request import urlopen

    base = tmp_path / "lot"
    docs = base / "documents/docs"
    docs.mkdir(parents=True)
    (docs / "doc.json").write_text(json.dumps(dict(source={}, document=dict(page_count=1),
        layout=dict(pages=[dict(page_no=1, width=100, height=100)]))), encoding="utf-8")
    publish(base, "parsed", "08:00")
    catalog = server.Catalog(tmp_path)
    httpd = server.ThreadingHTTPServer(("127.0.0.1", 0), server.make_handler(catalog))
    worker = Thread(target=httpd.serve_forever, daemon=True)
    worker.start()
    root = f"http://127.0.0.1:{httpd.server_port}"

    def request(path):
        route = path.split("?", 1)[0]
        before = len(caplog.records)
        try:
            with urlopen(root + path, timeout=5) as response:
                response.read()
                status = response.status
        except HTTPError as exc:
            with exc:
                exc.read()
                status = exc.code
        if route != "/api/revision" or server.logger.isEnabledFor(logging.DEBUG):
            deadline = monotonic() + 2
            while not any("http_request" in record.message and f"route={route} | status={status}" in record.message
                          for record in caplog.records[before:]):
                assert monotonic() < deadline, "Missing HTTP request log"
                sleep(0.01)
        return status

    try:
        caplog.set_level(logging.INFO, logger=server.logger.name)
        assert request("/api/lots") == 200
        assert request("/api/revision?lot=lot") == 200
        assert "route=/api/lots | status=200" in caplog.text
        assert "route=/api/revision" not in caplog.text
        assert request("/api/page?lot=lot&doc=PRIVATE_EMPLOYEE&page=1") == 404
        assert "route=/api/page | status=404" in caplog.text
        assert "PRIVATE_EMPLOYEE" not in caplog.text

        caplog.set_level(logging.DEBUG, logger=server.logger.name)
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
    finally:
        httpd.shutdown()
        worker.join(timeout=5)
        httpd.server_close()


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
    catalog = server.Catalog(tmp_path)
    before = catalog.page("lot", "card.json", 1)
    assert before["semantic"]["parsed"]["generation"] == info["generation"]
    assert before["trace_available"] and before["events"]
    shutil.rmtree(base / "events")
    after = catalog.page("lot", "card.json", 1)
    assert after == before
    assert catalog.parser_version("lot")["run"] == before["parser_provenance"]["run"] or after["parser_provenance"]["run"]["run_id"] == catalog.parser_version("lot")["run"]["run_id"]
    assert not (base / "events").exists()
    pending_path(base).write_text('{"phase":"ready"}')
    with pytest.raises(server.PublicationChanged):
        catalog.page("lot", "card.json", 1)
