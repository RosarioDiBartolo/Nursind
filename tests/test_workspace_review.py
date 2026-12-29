import json
from pathlib import Path
from shutil import copytree
import subprocess
import sys
from zipfile import ZipFile

import pytest

from core.documents.pdf_sources import source_store
from core.integration.distributed import collect, generate
from core.integration.review_package import package_manifest, prepare_package
from core.integration.review_receive import receive_review
from core.integration.workspace_review import preview_run
from core.semantic.workspace_diagnostic import diagnose_workspace
from core.workspace.store import Workspace
from test_distributed_review import setup_lot


@pytest.fixture
def imported_review(tmp_path):
    root, _ = setup_lot(tmp_path, 'A')
    duplicate = tmp_path / 'B' / 'artifacts'
    copytree(root, duplicate)
    ws = Workspace(tmp_path / '.workspace.sqlite')
    ws.import_lot('A/artifacts', root)
    ws.import_lot('B/artifacts', duplicate)
    source_store(root).publish_file(root.parent / 'source.pdf')
    return ws, tmp_path


def project_fixture(ws, scope):
    """Provide canonical synthetic rows, without relaxing the production selector."""
    from core.workspace.canonical_page_state import POLICY
    from core.workspace.canonical_projection_materializer import project_state_row
    with ws.transaction(write=True) as db:
        db.execute("INSERT INTO metadata VALUES('canonical_page_state',?)", (POLICY,))
        db.execute("CREATE TABLE canonical_review_history(lot,ref,status,digest,page,reasons)")
        for lot, ref, stage, raw in db.execute("SELECT lot,ref,stage,payload FROM explorer_projection").fetchall():
            row = project_state_row(json.loads(raw), stage, history_scope=scope)
            db.execute("UPDATE explorer_projection SET payload=? WHERE lot=? AND ref=? AND stage=?",
                       (json.dumps(row), lot, ref, stage))


@pytest.fixture
def registered_review(imported_review):
    project_fixture(imported_review[0], 'verified_clear')
    return imported_review


def test_unknown_history_never_generates_a_package(imported_review):
    ws, run = imported_review
    assert preview_run(run)['candidates'] == 0
    project_fixture(ws, 'unknown')
    assert preview_run(run)['candidates'] == 0
    with pytest.raises(ValueError, match='Nessuna pagina'):
        prepare_package(run, run / 'hold.zip')
    assert not (run / 'hold.zip').exists()
    with pytest.raises(ValueError,match='clearance'):
        ws.stage_ai('A/artifacts',dict(pages=[dict(page_ref='docs/card.json#p1')]),ingest=True)


def test_diagnostic_proposal_cannot_be_staged_or_imported(registered_review):
    ws, run = registered_review
    package = run / 'review.zip'
    prepare_package(run, package, limit=1)
    page, = package_manifest(package)['pages']
    payload = reading(page)
    payload['pages'][0]['metadata'] = {'diagnostic_only':True}
    before = preview_run(run)['revision']
    with pytest.raises(ValueError, match='diagnostica'):
        ws.stage_ai('A/artifacts',payload,ingest=True)
    with pytest.raises(ValueError, match='diagnostica'):
        ws.import_ai('A/artifacts',payload,expected=before)
    assert preview_run(run)['revision'] == before


def reading(page):
    identity = {key: page[key] for key in ('page_ref', 'revision', 'source_digest')}
    return dict(schema='nursind.observations.v2', source={'type':'ai','model':'synthetic'},
                pages=[dict(identity, status='ok', observations=[])])


def test_workspace_review_roundtrip(registered_review):
    ws, run = registered_review
    preview = preview_run(run)
    assert preview['candidates'] == 2 and preview['known_duplicates'] == 1
    assert not list(run.glob('*/review'))
    package = run / 'review.zip'
    with pytest.raises(ValueError, match='Workspace changed'):
        prepare_package(run, package, expected=preview['revision'] + 1)
    assert not package.exists()
    result = prepare_package(run, package, expected=preview['revision'], limit=1)
    assert result['pages'] == 1 and result['assignments'] == 2
    with ZipFile(package) as archive:
        assert archive.testzip() is None
    page, = package_manifest(package)['pages']
    assert page['workspace_revision'] == preview['revision']
    answer = run / 'observations.json'
    answer.write_text(json.dumps(reading(page)))
    assert receive_review(run, package, answer, ingest=False)['persisted'] == 0
    assert receive_review(run, package, answer)['persisted'] == 2
    revision = preview_run(run)['revision']
    assert receive_review(run, package, answer)['persisted'] == 0
    assert preview_run(run)['revision'] == revision
    for lot in ('A/artifacts', 'B/artifacts'):
        source, = ws.sources(lot)
        assert source['kind'] == 'ai' and not source['active']


def test_workspace_generate_assignments_and_collect(registered_review):
    _, run = registered_review
    batch, = generate(run, lot='A', observations=True)['batches']
    preview = preview_run(run)
    assert preview['assigned'] == 1 and preview['lots']['A/artifacts']['pending'] == 0
    assert generate(run, lot='A', observations=True)['added'] == 0
    assert prepare_package(run, run / 'unassigned.zip')['assignments'] == 1
    folder = Path(batch['zip']).parent
    page, = json.loads((folder / 'manifest.json').read_text())['pages']
    (folder / batch['response']).write_text(json.dumps(reading(page)))
    assert collect(run, lot='A')['persisted'] == 1
    assert collect(run, lot='A')['skipped'] == 1


def test_missing_cached_pdf_reports_partial_without_publishing_zip(registered_review, monkeypatch):
    from core.documents.pdf_sources import PDFSources

    _, run = registered_review
    monkeypatch.setattr(PDFSources, 'resolve', lambda self, digest: None)
    package = run / 'missing.zip'
    with pytest.raises(ValueError, match='Esportazione incompleta'):
        prepare_package(run, package)
    assert not package.exists()
    errors = json.loads(package.with_suffix('.errors.json').read_text())['errors']
    assert len(errors) == 2 and {row['code'] for row in errors} == {'verified_pdf_missing'}
    result = generate(run, lot='A', observations=True)
    assert result['added'] == 0 and result['export_errors'][0]['code'] == 'verified_pdf_missing'


def test_workspace_diagnostic_counts_and_compare(registered_review):
    ws, run = registered_review
    lots = ['A/artifacts', 'B/artifacts']
    baseline = run / 'report.json'
    before = diagnose_workspace(ws, lots, stage='effective', out=baseline, identities=True)
    assert before['metrics']['functional_review_pages'] == preview_run(run)['candidates']
    assert before['gap_reasons']
    ref = ws.pages(lots[0])['rows'][0]['ref']
    state = ws.set_page_state(lots[0], ref, 'COMPLETE')['page']['quality']['effective_state']
    assert state != 'REVIEW_REQUIRED'
    after = diagnose_workspace(ws, lots, stage='effective', out=run / 'next.json', baseline=baseline, identities=True)
    assert after['comparison']['delta']['pages'] == 0
    assert after['comparison']['delta']['functional_review_pages'] == -1
    assert after['comparison']['page_transitions'] == {'REVIEW_REQUIRED->REVIEW_REQUIRED': 1,
                                                       f'REVIEW_REQUIRED->{state}': 1}
    aggregate = diagnose_workspace(ws, lots, stage='effective', out=run / 'aggregate.json', baseline=baseline)
    assert aggregate['comparison']['page_transitions'] is None
    with pytest.raises(ValueError, match='stage'):
        diagnose_workspace(ws, lots, stage='parsed', out=run / 'invalid.json', baseline=baseline)


def test_workspace_review_export_matches_explorer_and_cli_diagnostic(registered_review):
    from fastapi.testclient import TestClient
    from api.security import SecuritySettings
    from api.server import create_app

    ws, run = registered_review
    revision = preview_run(run, ['A'])['revision']
    scripts = Path(__file__).resolve().parents[1] / 'src' / 'scripts'
    command = [sys.executable, str(scripts / 'review.py'), 'export', '--run', str(run),
               '--lot', 'A', '--expected', str(revision), '--json']
    proc = subprocess.run(command, capture_output=True, check=True, text=True, timeout=30)
    export = json.loads(proc.stdout)
    assert export['workspace_revision'] == revision
    assert 'stato=success' in proc.stderr
    with TestClient(create_app(run, run / 'state', SecuritySettings()), base_url='http://localhost') as client:
        response = client.get('/api/explorer', params=dict(lot='A/artifacts', stage='effective'))
        assert response.status_code == 200
        listing = response.json()
    expected = {r['ref'] for r in listing['rows'] if r['state'] == 'REVIEW_REQUIRED'}
    assert {v['page']['page_ref'] for v in export['pages']} == expected
    assert ws.pages('A/artifacts')['revision'] == revision
    diagnostic = [sys.executable, str(scripts / 'diagnose.py'), '--db', str(ws.path), '--lot',
                  'A/artifacts']
    for index, mode in enumerate(([], ['--verbose'], ['--json'])):
        proc = subprocess.run(diagnostic + ['--out', str(run / f'diagnostic-{index}.json')] + mode,
                              capture_output=True, check=True, text=True, timeout=30)
        assert 'stato=success' in proc.stderr
        if mode == ['--json']:
            assert json.loads(proc.stdout)['revision'] == revision
        else:
            assert len(proc.stdout.splitlines()) == 1
