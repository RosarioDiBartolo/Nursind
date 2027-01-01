"""S2.1B acceptance on independent synthetic workspaces."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from io import BytesIO
import json
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import time
from zipfile import ZipFile

import pytest

from core.documents import acquisition, runtime, task_runtime
from core.documents.checkpoint_runtime import resolve_document, run_checkpoint_extract
from core.documents.collection.runtime import collect_pdfs
from core.documents.pdf_sources import source_store
from core.drive import auth_service, drive_client, downloads
from core.drive.archive_utils import build_archive_member_id
from core.drive.scan.inventory import extract_plan, location, publish, read_inventory
from core.drive.scan.scan_service import revision
from core.pipeline.checkpoint_modes import ExecutionMode
from core.pipeline.fingerprints import file_digest
from tests.conftest import declare_block
from tests.test_collect_pdfs import inventory, local, remote
from tests.test_document_ocr import fake_tesseract as mock_ocr, make_pdf as mixed_pdf
from tests.test_document_tasks import make_pdf


fake_tesseract = mock_ocr


@pytest.fixture
def cli(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[1] / 'src/scripts'))
    import run_pipeline
    monkeypatch.setattr(task_runtime, 'ProcessPoolExecutor', ThreadPoolExecutor)
    return lambda *args: run_pipeline.main(['--run', str(tmp_path/'runs/block'), '--offline', *args])


def disconnect(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail('Offline authentication, network or download attempted')

    for module, name in ((auth_service, 'load_creds'), (runtime, 'load_creds'),
                         (acquisition, 'get_drive_service'), (drive_client, 'get_drive_service'),
                         (acquisition, 'download_into'), (downloads, 'download_file_bytes'),
                         (acquisition.DiskAcquisition, '_snapshot'), (socket.socket, 'connect'),
                         (socket, 'getaddrinfo')):
        monkeypatch.setattr(module, name, forbidden)


def snapshot(cfg, key):
    result = resolve_document(cfg.paths.pipeline_root, key)
    doc = json.loads(result['document'].read_bytes())
    return (result['source_sha256'], result['pages'], doc['document']['full_text'],
            doc['layout']['pages'], doc['extraction']['ocr_pages'])


def test_offline_matches_direct_and_resumes(tmp_path, cli, monkeypatch, fake_tesseract, capsys):
    stream = BytesIO()
    with ZipFile(stream, 'w') as archive:
        archive.writestr('folder/a.pdf', make_pdf(2, rows=4))
    member = build_archive_member_id('z', 'folder/a.pdf')
    data = {'native': make_pdf(1, rows=8), 'scan': mixed_pdf('scan'), 'z': stream.getvalue()}
    calls, _ = remote(monkeypatch, data)
    monkeypatch.setattr(runtime, 'load_creds', auth_service.load_creds)
    items = {key: dict(employee='private', file_name='sample.pdf',
                       source_revision=revision(dict(id=source, version='1'), name))
             for key, source, name in [('native', 'native', None), ('scan', 'scan', None),
                                       (member, 'z', 'folder/a.pdf')]}
    settings = {'extract_documents': {'ocr': {'enabled': True, 'engine': 'tesseract'}}}
    for directory in (tmp_path/'direct', tmp_path):
        declare_block(directory/'runs/block', steps=settings)
    direct = inventory(tmp_path/'direct', items)
    assert run_checkpoint_extract(direct)['status'] == 'ok'
    assert sorted(calls) == ['native', 'scan', 'z']
    reference = {key: snapshot(direct, key) for key in items}
    assert reference['scan'][-1] == 1 and '07:58' in reference['scan'][2]
    assert reference[member][1] == 2 and reference['native'][-1] == 0
    first = inventory(tmp_path, items)
    second = inventory(tmp_path, {'native': items['native']}, 'B')
    for cfg in (first, second):
        assert collect_pdfs(cfg)['status'] == 'ok'
    disconnect(monkeypatch)
    assert cli('--steps', 'extract_documents') == 0
    out = capsys.readouterr().out
    assert 'available=4' in out and 'blocked=0' in out and 'private' not in out
    assert {key: snapshot(first, key) for key in items} == reference
    assert snapshot(second, 'native') == reference['native']
    assert len(list((tmp_path/'runs/sources').glob('*.pdf'))) == 3
    assert len(fake_tesseract) == 2
    monkeypatch.setattr(runtime, 'check_ocr', lambda *_: pytest.fail('unexpected OCR'))
    assert cli('--steps', 'extract_documents', '--verbose') == 0
    assert 'documents_reused=4' in capsys.readouterr().out
    assert cli('--steps', 'extract_documents', '--verify', '--json') == 0
    lots = json.loads(capsys.readouterr().out)['lots']
    assert all(lot['outcomes'][0]['stats']['ocr_pages_executed'] == 0 for lot in lots.values())
    for lot, total in [('A', 3), ('B', 1)]:
        outcome = lots[lot]['outcomes'][0]
        state = json.loads(Path(outcome['progress']).read_bytes())
        assert state['coverage'] == {'total': total, 'available': total}
        assert state['documents']['total'] == state['downloads'] == state['pages']['ocr'] == 0
        assert state['status'] == 'success' and outcome['stats']['documents_reused'] == total
    assert len(fake_tesseract) == 2


def test_offline_partial_repair_and_moved_local(tmp_path, cli, monkeypatch, capsys, caplog):
    caplog.set_level('INFO')
    files = {}
    for key in ('ok', 'missing', 'corrupt'):
        path = tmp_path / (key + '.pdf')
        path.write_bytes(make_pdf(1, rows=4, title=key))
        files['local::'+key] = local(path)
    cfg = inventory(tmp_path, files)
    root = cfg.paths.pipeline_root
    assert collect_pdfs(cfg)['status'] == 'ok'
    store = source_store(root)
    store.resolve(file_digest(tmp_path/'missing.pdf')).unlink()
    bad = store.resolve(file_digest(tmp_path/'corrupt.pdf'))
    bad.write_bytes(b'x' * bad.stat().st_size)
    (tmp_path/'ok.pdf').rename(tmp_path/'moved.pdf')
    with monkeypatch.context() as m:
        disconnect(m)
        for _ in range(4):
            assert cli('--steps', 'extract_documents', '--json') == 2
            outcome = json.loads(capsys.readouterr().out)['lots']['A']['outcomes'][0]
            assert outcome['blocked_reasons'] == {'pdf_missing': 1, 'pdf_corrupt': 1}
            assert outcome['stats']['blocked'] == outcome['stats']['pending'] == 2
            report = json.loads(Path(outcome['report']).read_bytes())
            assert report['status'] == 'warning' and report['stats']['available'] == 1
            state = json.loads(Path(outcome['progress']).read_bytes())
            assert state['status'] == 'partial' and state['report'] == outcome['report']
            assert state['documents']['skipped'] == 2 and state['documents']['queued'] == 0
            assert state['coverage'] == {'total': 3, 'available': 1}
            assert state['downloads'] == 0
            assert set(report['blocked']) == {'local::missing', 'local::corrupt'}
    assert any('Collect --verify' in msg for msg in caplog.messages)
    saved = resolve_document(root, 'local::ok')['document']
    before = saved.stat().st_mtime_ns
    assert collect_pdfs(cfg, mode=ExecutionMode.VERIFY)['stats']['repaired'] == 2
    disconnect(monkeypatch)
    assert cli('--steps', 'extract_documents') == 0
    assert 'documents_reused=1' in capsys.readouterr().out
    assert saved.stat().st_mtime_ns == before
    assert cli('--steps', 'extract_documents', '--refresh') == 0


def test_offline_rejects_stale_revision_and_swapped_zip_member(tmp_path, cli, monkeypatch):
    stream = BytesIO()
    with ZipFile(stream, 'w') as archive:
        archive.writestr('a.pdf', make_pdf(1, rows=3))
    key = build_archive_member_id('z', 'a.pdf')
    remote(monkeypatch, {'z': stream.getvalue()})
    item = dict(employee='private', source_revision=revision(dict(id='z', version='1'), 'a.pdf'))
    cfg = inventory(tmp_path, {key: item})
    assert collect_pdfs(cfg)['status'] == 'ok'
    root = cfg.paths.pipeline_root
    path, _ = location(root)
    disconnect(monkeypatch)
    with closing(sqlite3.connect(path)) as db:
        raw = db.execute("SELECT result FROM checkpoint_units WHERE step='collect_pdfs'").fetchone()[0]
        for field, value, reason in [('archive_member_path', 'other.pdf', 'collect_invalid'),
                                     ('source_revision', 'other', 'source_changed_refresh_scan')]:
            receipt = json.loads(raw)
            receipt['result'][field] = value
            db.execute("UPDATE checkpoint_units SET result=? WHERE step='collect_pdfs'", (json.dumps(receipt),))
            db.commit()
            report = run_checkpoint_extract(cfg, offline=True)
            assert report['status'] == 'warning' and report['blocked_reasons'] == {reason: 1}
            assert not list((root/'documents/docs').glob('*.json'))
        db.execute("UPDATE checkpoint_units SET result=? WHERE step='collect_pdfs'", (raw,))
        db.commit()
    assert run_checkpoint_extract(cfg, offline=True)['status'] == 'ok'
    assert snapshot(cfg, key)[1] == 1


def test_changed_inventory_blocks_old_ocr_until_recollected(tmp_path, cli, monkeypatch):
    data = {'a': make_pdf(1, rows=3), 'b': make_pdf(1, rows=4)}
    calls, versions = remote(monkeypatch, data)
    cfg = inventory(tmp_path, {key: dict(employee='private', source_revision=revision(
        dict(id=key, version='1'))) for key in data})
    root = cfg.paths.pipeline_root
    assert collect_pdfs(cfg)['status'] == 'ok'
    assert run_checkpoint_extract(cfg, offline=True)['status'] == 'ok'
    original = snapshot(cfg, 'a')
    control = snapshot(cfg, 'b')
    # Publish a new Scan generation with just one changed assignment.
    path, lot = location(root)
    current = read_inventory(root)
    data['a'] = make_pdf(2, rows=4, title='APRILE 2024')
    versions['a'] = '2'
    current['included']['a']['source_revision'] = revision(dict(id='a', version='2'))
    with closing(sqlite3.connect(path)) as db, db:
        publish(db, lot, current)
        extract_plan(db, lot, current)
    with monkeypatch.context() as m:
        disconnect(m)
        report = run_checkpoint_extract(cfg, offline=True)
        assert report['blocked_reasons'] == {'source_changed_refresh_scan': 1}
        assert report['status'] == 'warning'
        with pytest.raises(KeyError):
            resolve_document(root, 'a')
        assert snapshot(cfg, 'b') == control
    assert collect_pdfs(cfg)['status'] == 'ok'
    disconnect(monkeypatch)
    result = run_checkpoint_extract(cfg, offline=True)
    assert result['status'] == 'ok' and result['stats']['pages_executed'] == 2
    fresh = snapshot(cfg, 'a')
    assert fresh[0] != original[0] and fresh[1] == 2 and 'APRILE' in fresh[2]
    assert snapshot(cfg, 'b') == control and sorted(calls) == ['a', 'a', 'b']


def test_verify_repaired_pdf_reuses_ocr_without_inference(tmp_path, cli, monkeypatch, fake_tesseract):
    settings = {'extract_documents': {'ocr': {'enabled': True, 'engine': 'tesseract'}}}
    declare_block(tmp_path/'runs/block', steps=settings)
    key = 'scan'
    calls, _ = remote(monkeypatch, {key: mixed_pdf('scan')})
    cfg = inventory(tmp_path, {key: dict(employee='private', file_name='scan.pdf')})
    assert collect_pdfs(cfg)['status'] == 'ok'
    with monkeypatch.context() as m:
        disconnect(m)
        assert run_checkpoint_extract(cfg, offline=True)['status'] == 'ok'
        original = snapshot(cfg, key)
        source_store(cfg.paths.pipeline_root).resolve(original[0]).write_bytes(b'truncated')
        report = run_checkpoint_extract(cfg, offline=True, mode=ExecutionMode.VERIFY)
        assert report['status'] == 'warning' and report['blocked_reasons'] == {'pdf_corrupt': 1}
    assert collect_pdfs(cfg, mode=ExecutionMode.VERIFY)['stats']['repaired'] == 1
    disconnect(monkeypatch)
    repaired = run_checkpoint_extract(cfg, offline=True)
    assert repaired['status'] == 'ok' and repaired['stats']['documents_reused'] == 1
    assert snapshot(cfg, key) == original and len(fake_tesseract) == 1 and calls == [key, key]


def test_offline_missing_model_never_starts_workers(tmp_path, cli, monkeypatch):
    pytest.importorskip('rapidocr')
    monkeypatch.setenv('NURSIND_OCR_WEIGHTS', str(tmp_path))
    declare_block(tmp_path/'runs/block', steps={'extract_documents': {'ocr': {'enabled': True}}})
    pdf = tmp_path/'s.pdf'
    pdf.write_bytes(mixed_pdf('scan'))
    cfg = inventory(tmp_path, {'local::s': local(pdf)})
    assert collect_pdfs(cfg)['status'] == 'ok'
    disconnect(monkeypatch)
    monkeypatch.setattr(runtime, 'task_document_results', lambda *a, **k: pytest.fail('started workers'))
    with pytest.raises(RuntimeError, match='valid local RapidOCR model'):
        run_checkpoint_extract(cfg, offline=True)


def test_offline_missing_receipt_and_slow_verification(tmp_path, cli, monkeypatch, caplog):
    from core.documents import offline_sources
    from core.pipeline import stage_monitor

    caplog.set_level('INFO')
    pdf = tmp_path/'s.pdf'
    pdf.write_bytes(make_pdf(1, rows=4))
    cfg = inventory(tmp_path, {'local::s': local(pdf)})
    assert cli('--through', 'extract_documents') == 1
    assert run_checkpoint_extract(cfg, offline=True)['blocked_reasons'] == {'collect_missing': 1}
    assert collect_pdfs(cfg)['status'] == 'ok'
    disconnect(monkeypatch)
    monkeypatch.setattr(stage_monitor, 'HEARTBEAT_SECONDS', .02)
    resolve = offline_sources.OfflineSources.resolve

    def slow(*args):
        time.sleep(.15)
        return resolve(*args)

    monkeypatch.setattr(offline_sources.OfflineSources, 'resolve', slow)
    assert cli('--steps', 'extract_documents') == 0
    assert any('heartbeat' in msg and '0/1' in msg and 'verifica PDF' in msg for msg in caplog.messages)
    assert any('stato=ok' in msg and 'offline.report.json' in msg for msg in caplog.messages)


def test_local_rapidocr_offline_cli(tmp_path, monkeypatch):
    """Exercise spawned workers when the optional local weights are installed."""
    import pymupdf
    pytest.importorskip('rapidocr')
    from core.documents.offline_sources import medium_paths, require_local_models
    if not all(path.is_file() for path in medium_paths().values()):
        pytest.skip('Local RapidOCR weights required')
    require_local_models()
    pdf = tmp_path/'raster.pdf'
    with pymupdf.open() as original, pymupdf.open() as scan:
        page = original.new_page(width=340, height=120)
        page.insert_text((20, 40), 'MARZO 2024', fontsize=20)
        page.insert_text((20, 80), '01/03/2024   08:00   14:00', fontsize=18)
        raster = scan.new_page(width=340, height=120)
        raster.insert_image(raster.rect, pixmap=page.get_pixmap(dpi=180))
        scan.save(pdf)
    options = dict(enabled=True, fallback=False, dpi=180, auto_orient=False, region_ocr=False)
    key = 'local::scan'
    for folder in (tmp_path/'direct', tmp_path):
        declare_block(folder/'runs/block', steps={'extract_documents': {'ocr': options}})
    direct = inventory(tmp_path/'direct', {key: local(pdf)})
    assert run_checkpoint_extract(direct)['status'] == 'ok'
    expected = snapshot(direct, key)
    assert expected[-1] == 1 and '2024' in expected[2]
    cfg = inventory(tmp_path, {key: local(pdf)})
    assert collect_pdfs(cfg)['status'] == 'ok'
    pdf.unlink()
    for name in ('GOOGLE_CLIENT_ID', 'GOOGLE_CLIENT_SECRET', 'GOOGLE_TOKEN_PATH'):
        monkeypatch.delenv(name, raising=False)
    script = Path(__file__).parents[1]/'src/scripts/run_pipeline.py'
    cmd = [sys.executable, str(script), '--run', str(tmp_path/'runs/block'), '--lot', 'A',
           '--steps', 'extract_documents', '--offline']
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
    assert result.returncode == 0, result.stderr[-1000:]
    assert 'INFO Extract offline' in result.stderr and 'private' not in result.stderr
    assert 'ocr_pages_executed=1' in result.stdout and len(result.stdout.splitlines()) == 1
    state = json.loads((cfg.paths.pipeline_root/'extract_documents/progress.json').read_bytes())
    assert state['pages']['ocr'] == state['documents']['new'] == 1
    assert state['downloads'] == state['bytes_transferred'] == 0
    assert snapshot(cfg, key) == expected

def test_metadata_only_revision_rebinds_relocated_ocr_without_inference(tmp_path, cli, monkeypatch):
    from core.documents import checkpoint_runtime
    key='same_pdf'
    data={key:make_pdf(1, rows=4)}
    calls,versions=remote(monkeypatch,data)
    monkeypatch.setattr(runtime, 'load_creds', auth_service.load_creds)
    cfg=inventory(tmp_path,{key:dict(employee='private',file_name='same.pdf',
                                    source_revision=revision(dict(id=key,version='1')))})
    assert collect_pdfs(cfg)['status']=='ok'
    assert run_checkpoint_extract(cfg)['status']=='ok'
    root=cfg.paths.pipeline_root
    before=resolve_document(root,key)
    image=before['document'].read_bytes()
    old_rev=before['source_revision']
    # Model the Blocco 2 -> Blocco 2-input relocation without altering OCR bytes.
    journal=root/'documents/.tasks/tasks.sqlite'
    with closing(sqlite3.connect(journal)) as d, d:
        old_path=str(before['document'])
        relocated=str(before['document'].parents[3]/'old_block'/root.parent.name/'artifacts'/'documents'/before['document'].relative_to(root/'documents'))
        assert d.execute("UPDATE tasks SET artifact=? WHERE artifact=? AND kind='assemble'",(relocated,old_path)).rowcount
    path,lot=location(root)
    current=read_inventory(root)
    versions[key]='2'
    new_rev=revision(dict(id=key,version='2'))
    current['included'][key]['source_revision']=new_rev
    with closing(sqlite3.connect(path)) as db,db:
        publish(db,lot,current)
        extract_plan(db,lot,current)
    assert collect_pdfs(cfg)['status']=='ok'
    monkeypatch.setattr(checkpoint_runtime,'run_extraction',lambda *a,**k:pytest.fail('Unnecessary OCR on identical PDF'))
    result=run_checkpoint_extract(cfg)
    assert result['status']=='ok' and result['stats']['ocr_pages_executed']==0
    after=resolve_document(root,key)
    assert after['source_revision']==new_rev and after['artifact_source_revision']==old_rev
    assert after['document'].read_bytes()==image
    assert after['source_sha256']==before['source_sha256']

def test_relocated_receipt_is_not_a_blanket_artifact_integrity_bypass(tmp_path):
    from core.pipeline.task_store import TaskStore, published_artifact_valid
    root=tmp_path/'new'/'artifacts'/'documents'
    doc=root/'docs'/'card.json'
    doc.parent.mkdir(parents=True)
    doc.write_bytes(b'old proven bytes')
    db=root/'.tasks'/'tasks.sqlite'
    journal=TaskStore(db)
    old=tmp_path/'old'/'artifacts'/'documents'/'docs'/'card.json'
    with journal.db:
        journal.db.execute("INSERT INTO tasks(task_id,kind,dependencies,inputs,state,artifact,digest,updated) VALUES(?,?,?,?,?,?,?,?)",
                           ('id','assemble','[]','{}','completed',str(old),file_digest(doc),0))
    journal.db.close()
    assert not published_artifact_valid(db,doc)
    assert published_artifact_valid(db,doc,allow_relocated=True)
    other=doc.with_name('other.json');other.write_bytes(doc.read_bytes())
    assert not published_artifact_valid(db,other,allow_relocated=True)
    doc.write_bytes(b'tampered')
    assert not published_artifact_valid(db,doc,allow_relocated=True)


def test_sealed_parser_receipt_adopts_legacy_ocr_without_dag(tmp_path, cli, monkeypatch):
    from core.documents import checkpoint_runtime
    from core.documents.legacy_parser_receipt import legacy_parser_validator
    from core.drive.text_extraction_csv import load_text_extraction_rows
    from core.events.extraction.source_context import resolve_source_context
    from core.pipeline.fingerprints import fingerprint
    from core.semantic.source import seal_source
    from core.semantic.publication import parser_input_digests

    key = 'legacy_pdf'
    calls, versions = remote(monkeypatch, {key: make_pdf(1, rows=4)})
    monkeypatch.setattr(runtime, 'load_creds', auth_service.load_creds)
    cfg = inventory(tmp_path, {key: dict(employee='private', file_name='same.pdf',
                                         source_revision=revision(dict(id=key, version='1')))})
    assert collect_pdfs(cfg)['status'] == 'ok'
    assert run_checkpoint_extract(cfg)['status'] == 'ok'
    root = cfg.paths.pipeline_root
    before = resolve_document(root, key)
    payload = json.loads(before['document'].read_bytes())
    row = load_text_extraction_rows(root/'documents')[key]
    context = resolve_source_context(row, payload, input_dir=str(root/'documents'))
    context.pop('source_employee_id')
    prior = dict(status='incomplete', document_fingerprints={
        context['source_doc_json']: fingerprint([context, payload])})
    work = root/'events'
    work.mkdir(exist_ok=True)
    for name in ('events.csv', 'pages.csv', 'page_evidence.jsonl'):
        (work/name).write_text('fixture', encoding='utf-8')
    (work/'run_manifest.json').write_text(json.dumps(prior), encoding='utf-8')
    info = dict(generation='a'*64, parser_revision=fingerprint(parser_input_digests(work)),
                document_hashes={context['source_doc_json']: 'b'*64})
    (root/'parsed/generations'/info['generation']).mkdir(parents=True)
    (root/'parsed/run_manifest.json').write_text(json.dumps(info), encoding='utf-8')
    seal_source(root, info, work)
    verify = legacy_parser_validator(root)
    assert verify(row['doc_json'], payload)
    assert not verify(row['doc_json'], {**payload, 'document': {**payload['document'], 'full_text': 'changed'}})
    assert not verify('docs/another.json', payload)
    with closing(sqlite3.connect(root/'documents/.tasks/tasks.sqlite')) as db, db:
        db.execute("DELETE FROM tasks WHERE kind='assemble'")
    path, lot = location(root)
    current = read_inventory(root)
    versions[key] = '2'
    new_rev = revision(dict(id=key, version='2'))
    current['included'][key]['source_revision'] = new_rev
    with closing(sqlite3.connect(path)) as db, db:
        publish(db, lot, current)
        extract_plan(db, lot, current)
    assert collect_pdfs(cfg)['status'] == 'ok'
    monkeypatch.setattr(checkpoint_runtime, 'run_extraction', lambda *a, **k: pytest.fail('Unnecessary OCR'))
    assert run_checkpoint_extract(cfg)['stats']['ocr_pages_executed'] == 0
    assert resolve_document(root, key)['source_revision'] == new_rev
