"""S2.1A acceptance. Drive doubles exercise real archive and store publication."""
import json
from io import BytesIO
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace
from zipfile import ZipFile

import pytest

from core.config import load_lot_config
from core.documents import acquisition
from core.documents.collection.runtime import collect_pdfs
from core.documents.pdf_sources import source_store
from core.drive import auth_service
from core.drive.archive_utils import build_archive_member_id
from core.drive.io_json import write_json
from core.drive.scan.inventory import location
from core.drive.scan.scan_service import revision
from core.pipeline.checkpoint_modes import CHECKPOINT_ACTIONS, ExecutionMode
from core.pipeline.fingerprints import file_digest
from tests.conftest import declare_lot
from tests.test_document_tasks import make_pdf


@pytest.fixture
def cli(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[1] / 'src/scripts'))
    import run_pipeline
    from core.documents import ocr, rapid_ocr, page_extraction
    from core.semantic import parse_runtime

    def unexpected(*args, **kwargs):
        pytest.fail('OCR, text or parser invoked')

    monkeypatch.setattr(ocr, 'check_ocr', unexpected)
    monkeypatch.setattr(rapid_ocr, 'make_engine', unexpected)
    monkeypatch.setattr(page_extraction, 'extract_document_pages', unexpected)
    monkeypatch.setattr(parse_runtime, 'parse_config', unexpected)
    for stage in ('extract_documents', 'parse_documents'):
        monkeypatch.setitem(CHECKPOINT_ACTIONS, stage, lambda *a, **k: pytest.fail('downstream stage'))
    monkeypatch.setattr(acquisition.DiskAcquisition, 'acquire', lambda *a: pytest.fail('extraction'))
    monkeypatch.setattr(auth_service, 'load_creds', lambda: pytest.fail('unexpected Drive'))
    return lambda *args: run_pipeline.main(['--run', str(tmp_path/'runs/block'), *args])


def inventory(tmp_path, files, lot='A', *, failed=0, root_id='test'):
    root = declare_lot(tmp_path/'runs/block', lot)
    write_json(str(root/'scan/included.index.json'), dict(root_id=root_id, files=files))
    write_json(str(root/'scan/filtered.index.json'), dict(files={'excluded': {}}))
    write_json(str(root/'scan/scan_directory.report.json'), dict(employee_failed=failed))
    return load_lot_config(root.parent)


def local(path):
    return dict(local=True, drive_path=str(path), employee='private')


def report(tmp_path):
    return json.loads((tmp_path/'runs/block/collect_pdfs/report.json').read_text(encoding='utf-8'))


def test_cli_scopes_dedup_empty_and_repeated_resume(tmp_path, cli, capsys, monkeypatch, caplog):
    caplog.set_level('INFO')
    pdf = tmp_path/'s.pdf'
    pdf.write_bytes(make_pdf(1, rows=2))
    for lot in 'AB':
        inventory(tmp_path, {'local::one': local(pdf)}, lot)
    inventory(tmp_path, {}, 'C')
    assert cli('--through', 'collect_pdfs', '--dry-run') == 0
    assert 'scan, collect_pdfs' in capsys.readouterr().out
    assert not (tmp_path/'runs/.workspace.sqlite').exists()
    assert cli('--through', 'collect_pdfs') == 0
    output = capsys.readouterr().out
    assert '2/2' in output and 'report.json' in output and 'private' not in output
    assert 'progress.json' in caplog.text and 'Collect PDF' in caplog.text
    assert 'private' not in caplog.text and 'heartbeat' not in output
    result = report(tmp_path)
    assert result['stats']['unique_pdfs'] == 1
    assert result['stats']['bytes_on_disk'] == pdf.stat().st_size
    assert result['stats']['reused'] == result['stats']['new'] == 1
    assert result['lots']['C']['empty'] and result['lots']['C']['coverage'] is None
    pdf.unlink()
    monkeypatch.setattr(acquisition.DiskAcquisition, 'collect', lambda *a, **k: pytest.fail('completed'))
    assert cli('--lot', 'B', '--steps', 'collect_pdfs', '--verbose') == 0
    verbose = capsys.readouterr().out
    assert 'riusi=1' in verbose and 'progress.json' in verbose
    assert 'private' not in verbose and not verbose.startswith("{")
    assert list(report(tmp_path)['lots']) == ['B']
    assert cli('--from', 'collect_pdfs', '--through', 'collect_pdfs', '--json') == 0
    assert json.loads(capsys.readouterr().out)['collect_pdfs']['stats']['reused'] == 2


@pytest.mark.parametrize('failed,root_id', [(1, 'test'), (0, 'other')])
def test_untrusted_scan_blocks_coverage(tmp_path, cli, failed, root_id):
    cfg = inventory(tmp_path, {'remote': {}}, failed=failed, root_id=root_id)
    assert cli('--steps', 'collect_pdfs') == 2
    data = report(tmp_path)
    assert data['coverage'] is None and not data['empty']
    assert data['stats']['included'] is None
    state = progress_state(cfg)
    assert state['status'] == 'partial'
    assert state['documents']['total'] is state['documents']['percent'] is state['eta_seconds'] is None


def test_partial_local_verify_bound_to_original_and_no_downstream_changes(tmp_path, cli):
    source = tmp_path/'s.pdf'
    source.write_bytes(make_pdf(1, rows=1))
    digest = file_digest(source)
    missing = tmp_path/'missing.pdf'
    cfg = inventory(tmp_path, {'local::a': local(source), 'local::b': local(missing)})
    root = cfg.paths.pipeline_root
    assert cli('--steps', 'collect_pdfs') == 2
    assert report(tmp_path)['coverage'] == 0.5
    assert report(tmp_path)['errors'] == {'source_missing': 1}
    stored = source_store(root).resolve(digest)
    stored.write_bytes(b'broken')
    missing.write_bytes(make_pdf(1, rows=2))
    original = source.read_bytes()
    source.write_bytes(missing.read_bytes())
    assert cli('--steps', 'collect_pdfs', '--verify') == 2
    data = report(tmp_path)
    assert data['lots']['A']['verification']['invalid'] == 1
    assert data['stats']['repaired'] == 0 and data['errors'] == {'source_pdf_hash_mismatch': 1}
    source.write_bytes(original)
    assert cli('--steps', 'collect_pdfs', '--verify') == 0
    stored.unlink()
    assert cli('--steps', 'collect_pdfs', '--verify') == 0
    assert report(tmp_path)['stats']['repaired'] == 1 and stored.read_bytes() == original
    assert not (root/'documents').exists()


def test_historical_hash_and_ledger_are_preserved(tmp_path, cli):
    source = tmp_path/'s.pdf'
    source.write_bytes(make_pdf(1, rows=1))
    cfg = inventory(tmp_path, {'local::a': local(source)})
    paths = cfg.paths
    write_json(str(paths.documents_included_index), {'files': {'local::a': {'outputs': {'doc_json': 'docs/old.json'}}}})
    doc = paths.documents_dir/'docs/old.json'
    write_json(str(doc), dict(source=dict(file_id='local::a'), extraction=dict(source_sha256='0'*64)))
    before = doc.read_bytes()
    assert cli('--through', 'collect_pdfs') == 2
    assert report(tmp_path)['errors'] == {'source_pdf_hash_mismatch': 1}
    path, lot = location(paths.pipeline_root)
    with sqlite3.connect(path) as db:
        db.execute("UPDATE checkpoint_units SET state='running' WHERE step='extract_documents'")
        query = "SELECT * FROM checkpoint_units WHERE step<>'collect_pdfs'"
        rows = db.execute(query).fetchall()
        db.commit()
        assert cli('--through', 'collect_pdfs', '--verify') == 2
        assert rows and db.execute(query).fetchall() == rows
    assert doc.read_bytes() == before


def remote(monkeypatch, data):
    log = []
    versions = {key: '1' for key in data}
    def metadata(fileId, **kwargs):
        return SimpleNamespace(execute=lambda **kw: dict(id=fileId, version=versions[fileId]))
    drive = SimpleNamespace(files=lambda: SimpleNamespace(get=metadata))
    def download(_, key, stream, **kwargs):
        log.append(key)
        stream.write(data[key]() if callable(data[key]) else data[key])
    monkeypatch.setattr(acquisition, 'get_drive_service', lambda _: drive)
    monkeypatch.setattr(auth_service, 'load_creds', lambda: object())
    monkeypatch.setattr(acquisition, 'download_into', download)
    return log, versions


def test_zip_revision_resume_repair_and_retirement(tmp_path, cli, monkeypatch):
    stream = BytesIO()
    with ZipFile(stream, 'w') as archive:
        for i in (1, 2):
            archive.writestr(f'{i}.pdf', make_pdf(1, rows=i))
    files = {build_archive_member_id('z', name): dict(source_revision=revision(dict(id='z', version='1'), name))
             for name in ('1.pdf', '2.pdf')}
    cfg = inventory(tmp_path, files)
    data = {'z': stream.getvalue()}
    calls, versions = remote(monkeypatch, data)
    assert cli('--steps', 'collect_pdfs') == 0
    assert calls == ['z']
    state = progress_state(cfg)
    assert state['downloads'] == 1
    assert state['bytes_transferred'] == len(stream.getvalue())
    assert state['documents']['completed'] == 2
    assert report(tmp_path)['stats']['bytes_transferred'] == len(stream.getvalue())
    with monkeypatch.context() as m:
        m.setattr(auth_service, 'load_creds', lambda: pytest.fail('credentials on resume/verify'))
        assert cli('--steps', 'collect_pdfs') == cli('--steps', 'collect_pdfs', '--verify') == 0
    assert progress_state(cfg)['documents']['reused'] == 2
    assert progress_state(cfg)['bytes_transferred'] == 0
    store = source_store(cfg.paths.pipeline_root)
    next(store.root.glob('*.pdf')).unlink()
    assert cli('--steps', 'collect_pdfs', '--verify') == 0
    assert calls == ['z', 'z'] and report(tmp_path)['stats']['repaired'] == 1
    versions['z'] = '2'
    inventory(tmp_path, {next(iter(files)): dict(source_revision=revision(dict(id='z', version='2'), '1.pdf'))})
    assert cli('--steps', 'collect_pdfs') == 0
    assert report(tmp_path)['stats']['included'] == 1 and calls == ['z']*3


def test_change_during_transfer_retries_and_interruption(tmp_path, cli, monkeypatch):
    pdf = make_pdf(1, rows=2)
    def change():
        versions['a'] = '2'
        return pdf
    def transient():
        if calls.count('b') == 1:
            raise TimeoutError()
        return pdf
    data = dict(a=change, b=transient)
    calls, versions = remote(monkeypatch, data)
    cfg = inventory(tmp_path, {k: {} for k in data})
    assert cli('--steps', 'collect_pdfs') == 2
    assert report(tmp_path)['errors'] == {'source_changed_refresh_scan': 1}
    assert calls.count('b') == 2 and calls.count('a') == 1
    assert report(tmp_path)['stats']['retries'] == 1
    state = progress_state(cfg)
    assert state['status'] == 'partial' and state['retry_attempts'] == 1
    assert state['documents']['failed'] == state['documents']['new'] == 1
    assert state['documents']['queued'] == 0
    def interrupt():
        raise KeyboardInterrupt
    data['a'] = interrupt
    inventory(tmp_path, {'a': dict(source_revision=revision(dict(id='a', version='2'))), 'b': {}})
    assert cli('--steps', 'collect_pdfs') == 2
    assert report(tmp_path)['status'] == 'interrupted'
    assert progress_state(cfg)['status'] == 'cancelled'
    assert progress_state(cfg)['documents']['queued'] == 1
    data['a'] = pdf
    assert cli('--steps', 'collect_pdfs') == 0
    assert calls.count('b') == 2
    assert collect_pdfs(cfg, mode=ExecutionMode.VERIFY)['stats']['downloads'] == 0


def progress_state(cfg):
    return json.loads((cfg.paths.pipeline_root / 'collect_pdfs/progress.json').read_bytes())


def test_stalled_worker_logs_real_wait(tmp_path, cli, monkeypatch, caplog, capsys):
    from core.pipeline.progress_view import format_snapshot

    caplog.set_level('INFO')
    pdf = make_pdf(1, rows=1)
    cfg = inventory(tmp_path, {'a': {}})
    observed = []

    def slow():
        time.sleep(15.1)
        observed.append(progress_state(cfg))
        return pdf

    remote(monkeypatch, {'a': slow})
    assert cli('--steps', 'collect_pdfs') == 0
    state, = observed
    assert 0 < state['elapsed_seconds'] <= 15
    assert state['documents']['completed'] == 0 and state['documents']['active'] == 1
    assert state['waits'] == {'rete': 1}
    assert state['eta_seconds'] is None
    assert any('heartbeat' in msg and format_snapshot(state) in msg for msg in caplog.messages)
    assert any('disponibili=1/1' in msg and 'report.json' in msg for msg in caplog.messages)
    assert 'heartbeat' not in capsys.readouterr().out
    assert progress_state(cfg)['status'] == 'success'


def test_corrupt_pdf_and_exhausted_retry_budget(tmp_path, cli, monkeypatch):
    def offline():
        raise TimeoutError()
    calls, _ = remote(monkeypatch, {'slow': offline, 'bad': b'broken'})
    cfg = inventory(tmp_path, {'bad': {}, 'slow': {}})
    assert cli('--steps', 'collect_pdfs') == 2
    assert calls.count('bad') == 1 and calls.count('slow') == 3
    assert report(tmp_path)['stats']['retries'] == 2
    assert report(tmp_path)['stats']['missing'] == 2
    assert not list(source_store(cfg.paths.pipeline_root).root.glob('*.pdf'))
    assert cli('--steps', 'collect_pdfs') == 2
    assert len(calls) == 4


def test_blocked_scan_replaces_old_coverage(tmp_path, cli, monkeypatch):
    cfg = inventory(tmp_path, {})
    assert cli('--through', 'collect_pdfs') == 0
    monkeypatch.setitem(CHECKPOINT_ACTIONS, 'scan', lambda *a, **k: dict(status='warning'))
    assert cli('--through', 'collect_pdfs') == 2
    assert report(tmp_path)['errors'] == {'scan_incomplete': 1}
    path = cfg.paths.pipeline_root/'collect_pdfs/report.json'
    assert json.loads(path.read_text())['coverage'] is None
