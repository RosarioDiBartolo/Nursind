import argparse
import json
from hashlib import sha256
from zipfile import ZipFile

import pymupdf
import pytest

from core.integration.review_page_identity import normalized_pdf_digest
from core.integration.review_package import SCHEMA
from core.pipeline.fingerprints import file_digest, fingerprint
from core.workspace import cli
from core.workspace.historical_review_coverage import SCOPE_SCHEMA
from core.workspace.page_state_migration import reconcile_shadow
from core.workspace.store import Workspace
from test_semantic_pipeline import DAY, publish, publish_parsed


def test_import_approved_review(tmp_path, capsys, monkeypatch):
    root = tmp_path / "artifacts"
    lot = "Blocco 1/Fixture/artifacts"
    with pymupdf.open() as document:
        document.new_page().insert_text((20, 30), "12 E07:30 U14:00")
        pdf = document.tobytes()
    sha = sha256(pdf).hexdigest()
    publish(root, resolved=False, source_digest=sha)
    publish_parsed(root)
    ws = Workspace(tmp_path / "fixture-shadow.sqlite")
    ws.initialize()
    ws.import_lot(lot, root)
    rev = ws.pages(lot)["revision"]
    ledger = dict(schema="nursind.delivery_review_history_scope.v1", revision=rev, records=[])
    reconcile_shadow(ws.path, rev, ledger, tmp_path / "migration.json")
    ref = ws.pages(lot)["rows"][0]["ref"]
    assert ws.pages(lot)["summary"]["delivery_review_pages"] == 1
    version = ws.page(lot, ref)["parsed"]["integration_context"]["revision"]
    key = dict(page_ref=ref, source_digest=sha, revision=version)
    assignment = dict(**key, original_page=1, lot=lot)
    pages = [dict(**assignment, assignments=[assignment], pdf="pages/test.pdf",
                  exported_pdf_sha256=sha, normalized_pdf_sha256=normalized_pdf_digest(pdf))]
    manifest = dict(schema=SCHEMA, run=str(tmp_path), pages=pages,
                    package_id=fingerprint([str(tmp_path), pages]))
    package = tmp_path / "package.zip"
    with ZipFile(package, "w") as archive:
        archive.writestr("pages/test.pdf", pdf)
        archive.writestr("manifest.json", json.dumps(manifest))
    obs = [dict(type="event", date=DAY, day=12, time=t, direction=d)
           for t,d in [("07:30","E"), ("14:00","U")]]
    reading = dict(**key, status="ok", observations=obs,
                   metadata=dict(notebook_page=dict(status="ok"), original_events=obs,
                                 document_classification=dict(page_type="attendance"), adapter_errors=[]))
    response = tmp_path / "response.json"
    response.write_text(json.dumps(dict(schema="nursind.observations.v2", pages=[reading],
                                       source=dict(type="ai", model="fixture", run_id="batch"))))
    receipt = dict(schema=SCOPE_SCHEMA, scope="whole_source_page", contract="period-position-v1",
                   source_digest=sha, page_no=1, page_ref=ref, review_revision=version,
                   run_id="batch", reading_sha=fingerprint(reading), response_complete=True,
                   readability_complete=True, assignment_artifact_sha256=file_digest(package),
                   response_artifact_sha256=file_digest(response))
    proof = tmp_path / "receipt.json"
    proof.write_text(json.dumps(receipt))
    parser = cli.configure(argparse.ArgumentParser())
    argv = ["integrate",lot,str(response),"--db",str(ws.path),"--run",str(tmp_path),
            "--package",str(package),"--assignment",lot,"--approved-review-scope",str(proof)]
    with pytest.raises(ValueError, match="Unbound"):
        cli.run(parser.parse_args(argv+["0"*64]))
    with monkeypatch.context() as patch:
        import time
        from core.workspace import review_scope_import
        from core.pipeline.progress import progress_operation

        patch.setattr(review_scope_import, "progress_operation",
                      lambda stage: progress_operation(stage, interval=0.01))
        def delayed_failure(*args, **kwargs):
            time.sleep(0.08)
            raise ValueError("fixture failure")
        patch.setattr(review_scope_import, "route_review", delayed_failure)
        with pytest.raises(ValueError, match="fixture failure"):
            cli.run(parser.parse_args(argv+[fingerprint(receipt)]))
        log = capsys.readouterr().err
        assert "heartbeat" in log and "stato=failed" in log
    assert ws.pages(lot)["revision"] == rev
    with monkeypatch.context() as patch:
        def fail(*args, **kwargs):
            raise RuntimeError("after projection")
        patch.setattr(Workspace, "_record", fail)
        with pytest.raises(RuntimeError, match="after projection"):
            cli.run(parser.parse_args(argv+[fingerprint(receipt)]))
    with ws.transaction() as db:
        assert not db.execute("SELECT 1 FROM metadata WHERE key LIKE ?", (SCOPE_SCHEMA+"%",)).fetchone()
        assert not db.execute("SELECT 1 FROM sources WHERE kind='ai'").fetchone()
    capsys.readouterr()
    for mode in ([], ["--verbose"], ["--json"]):
        assert cli.run(parser.parse_args(argv+[fingerprint(receipt)]+mode)) == 0
        out = capsys.readouterr().out
        if mode == ["--json"]:
            assert len(json.loads(out)["sources"]) == 1
        else:
            assert "fonti associate 1" in out
        row = ws.pages(lot)["rows"][0]
        assert row["page_state_reason"] == "AI_reviewed_success"
        assert ws.pages(lot)["summary"]["ready_events"] == 2
        assert ws.pages(lot)["summary"]["delivery_ready_pages"] == 1
    source, = json.loads(out)["sources"]
    ws.set_active(lot, source, False)
    assert ws.pages(lot)["summary"]["delivery_review_pages"] == 1
    ws.set_active(lot, source, True)
    assert ws.pages(lot)["summary"]["delivery_ready_pages"] == 1
    assert ws.pages(lot)["summary"]["ready_events"] == 2
