"""Explicit READY review is separate from the operational review queue."""
import json
from pathlib import Path
import subprocess
import sys

import fitz
import pytest

from core.documents.pdf_sources import source_store
from core.integration.review_package import package_manifest, prepare_package
from core.integration.workspace_review import preview_review, preview_run, select_review
from core.workspace.store import Workspace
from test_semantic_pipeline import publish, publish_parsed


LOT = 'A/artifacts'
CLI = Path(__file__).resolve().parents[1] / 'src/scripts/review.py'


@pytest.fixture
def ready_lot(tmp_path, review_projection):
    run = tmp_path / 'runs'
    root = run / LOT
    with fitz.open() as pdf:
        for _ in range(2):
            pdf.new_page(width=100, height=200)
        digest, _ = source_store(root).publish_bytes(pdf.tobytes())
    publish(root, resolved=True, page_count=2, source_digest=digest)
    publish_parsed(root)
    ws = Workspace(run / '.workspace.sqlite')
    ws.import_lot(LOT, root)
    review_projection(ws)
    refs = [row['ref'] for row in ws.pages(LOT)['rows'] if row['state'] == 'READY'
            and not row['operational_queue_eligible']]
    assert len(refs) == 2
    return ws, run, ws.pages(LOT)['revision'], refs


def test_ready_requires_explicit_pinned_scope(ready_lot):
    ws, run, revision, refs = ready_lot
    assert preview_run(run, ['A'])['candidates'] == 0
    with pytest.raises(ValueError, match='non ammissibili'):
        preview_review(ws, [LOT], refs=refs)
    for opts in (dict(refs=refs), dict(expected=revision),
                 dict(expected=revision, refs=refs * 2),
                 dict(expected=revision, refs=refs, filters={'state': ['READY']})):
        with pytest.raises(ValueError, match='--ready'):
            preview_review(ws, [LOT], ready=True, **opts)
    with pytest.raises(ValueError, match='--ready'):
        select_review(ws, [LOT, 'B/artifacts'], ready=True, refs=refs, expected=revision)
    with pytest.raises(ValueError, match='Workspace changed'):
        preview_review(ws, [LOT], refs=refs, ready=True, expected=revision + 1)
    with pytest.raises(ValueError, match='non ammissibili'):
        select_review(ws, LOT, refs=[refs[0], 'missing'], expected=revision, ready=True)


@pytest.mark.parametrize('bad', [
    {'page_state': 'REVIEW_REQUIRED'}, {'page_state': 'EXCLUDED'}, {'review_status': 'ok'},
    {'independent_coverage_confirmed': True}, {'ai_review_receipt_sha': 'f' * 64},
    {'page_kind': 'cover'}, {'source_sha256': None}, {'source_sha256': 'unknown'},
    {'page_state_policy': 'obsolete'},
])
def test_ready_mixed_scope_rejected_before_export(ready_lot, bad):
    ws, run, revision, refs = ready_lot
    with ws.transaction(write=True) as db:
        db.execute("UPDATE explorer_projection SET payload=json_patch(payload,?) "
                   "WHERE lot=? AND ref=? AND stage='effective'", (json.dumps(bad), LOT, refs[1]))
    with pytest.raises(ValueError):
        prepare_package(run, run / 'out.zip', lot=['A'], expected=revision,
                        refs=refs, criteria={'ready': True})
    assert not (run / 'out.zip').exists()


def test_ready_pending_assignment_is_not_silently_truncated(ready_lot, monkeypatch):
    ws, run, revision, refs = ready_lot
    assigned = select_review(ws, LOT, ready=True, refs=refs, expected=revision)['assignments'][0]
    monkeypatch.setattr('core.integration.distributed._assigned', lambda *args, **kwargs:
                        [('A', assigned['page_ref'], assigned['page_revision'])])
    opts = dict(expected=revision, refs=refs, criteria={'ready': True})
    assert preview_run(run, ['A'], **opts)['assigned'] == 1
    with pytest.raises(ValueError, match='assegnate'):
        prepare_package(run, run / 'out.zip', lot=['A'], **opts)
    assert not (run / 'out.zip').exists()


def test_ready_missing_pdf_reports_failure_without_partial_files(ready_lot, monkeypatch, caplog):
    ws, run, revision, refs = ready_lot
    monkeypatch.setattr('core.documents.pdf_sources.PDFSources.resolve', lambda self, digest: None)
    with caplog.at_level('INFO'), pytest.raises(ValueError, match='Esportazione READY incompleta'):
        prepare_package(run, run / 'missing.zip', lot=['A'], expected=revision, refs=refs,
                        criteria={'ready': True})
    assert not list(run.glob('missing.*'))
    assert any('stato=failed' in line for line in caplog.messages)
    assert ws.pages(LOT)['revision'] == revision


@pytest.mark.parametrize('mode', [[], ['--verbose'], ['--json']])
def test_ready_cli_preview_and_prepare(ready_lot, mode):
    ws, run, revision, refs = ready_lot
    before = ws.path.read_bytes()
    options = ['--run', str(run), '--lot', 'A', '--ready', '--page', refs[0],
               '--expected', str(revision), *mode]
    package = run / 'ready.zip'
    for command in (['preview'], ['prepare', '--out', str(package)]):
        result = subprocess.run([sys.executable, str(CLI), *command, *options],
                                capture_output=True, text=True, timeout=40, check=True)
        assert 'INFO' in result.stderr and 'stato=success' in result.stderr
        if mode == ['--json']:
            report = json.loads(result.stdout)
            if command[0] == 'preview':
                assert report['selection'] == 'ready' and report['candidates'] == 1
                assert report['lots'][LOT]['filtered_ready_pages'] == 1
            else:
                assert report['pages'] == report['assignments'] == 1
        else:
            assert len(result.stdout.splitlines()) == 1 and command[0] in result.stdout
        if command[0] == 'preview':
            assert not package.exists()
    manifest = package_manifest(package)
    page, = manifest['pages']
    assert manifest['selection'] == 'ready' and page['status'] == 'READY'
    assert page['page_ref'] == refs[0] and page['workspace_revision'] == revision
    assert ws.path.read_bytes() == before
