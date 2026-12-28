"""Exercise the normal CLI, canonical parser/composition and read-only Explorer endpoint."""
from contextlib import closing
import json
import os
import subprocess
import sys
import time

import pymupdf

from core.events.extraction.service import _process_one_document
from core.events.extraction.stream_outputs import EventOutputWriter
from core.events.extraction.versioning import new_run
from core.pipeline.fingerprints import file_digest
from core.semantic.parsing import publish_parsed
from core.workspace.store import Workspace
from core.workspace.attendance_preview import build_preview
from core.workspace.global_parser_replay import ro
from api.attendance_preview import summary
from test_structural_engines import document


def workspace_fixture(tmp):
    root = tmp/'lot'/'artifacts'
    source = root/'documents'/'docs'/'card.json'
    source.parent.mkdir(parents=True)
    payload = document([[(10,'hata'),(80,'Timbrature')],
                        [(10,'|'),(20,'26'),(35,'sa'),(80,'E08:00'),(140,'U14:00')],
                        [(10,'|'),(20,'27'),(35,'do'),(80,'E08:00'),(140,'U14:00')]], title='Settembre 2020')
    pdf = tmp/'card.pdf'
    with pymupdf.open() as doc:
        page = doc.new_page(width=595,height=842)
        page.insert_text((10,12),'Settembre 2020')
        for w in payload['layout']['pages'][0]['words']:
            page.insert_text((w['x0'],w['y1']),w['text'],fontsize=8)
        pix = page.get_pixmap()
        with pymupdf.open() as scan:
            scanned = scan.new_page(width=595,height=842)
            scanned.insert_image(scanned.rect,stream=pix.tobytes('png'))
            scan.save(pdf)
    digest = file_digest(pdf)
    store = tmp/'sources'
    store.mkdir()
    pdf.rename(store/(digest+'.pdf'))
    payload['extraction'] = dict(source_sha256=digest)
    source.write_text(json.dumps(payload),encoding='utf-8')
    row = dict(doc_json=str(source),file_id='fixture',file_name='card.pdf',employee_id='fixture-person')
    result,events,pages,_,_ = _process_one_document(row,input_dir=str(root/'documents'),max_unmatched_examples_per_file=0,payload_override=payload)
    assert result['status']=='ok', result.get('error', result)
    with EventOutputWriter(root/'events','events.csv','pages.csv',versioned=True) as writer:
        writer.append(events,pages)
        writer.set_manifest(new_run({'max_unmatched_examples_per_file':0}))
    publish_parsed(root)
    ws = Workspace(tmp/'workspace.sqlite')
    ws.initialize()
    ws.import_lot('lot',root)
    with closing(ro(ws.path)) as db:
        doc,ref = db.execute('select doc,ref from pages').fetchone()
    return ws, doc, ref, source


def test_real_parser_preview_keeps_workspace_and_inputs_unchanged(tmp_path):
    ws,doc,ref,source = workspace_fixture(tmp_path)
    before = ws.page('lot',ref)
    original = source.read_bytes()
    report, path = build_preview(ws.path,'lot',doc,[ref])
    assert path.is_file() and report['status']=='COMPLETE'
    assert report['pages'][0]['delta']['after']==4
    assert report['publication']=='PROPOSAL_ONLY'
    assert source.read_bytes()==original and ws.page('lot',ref)==before
    from core.workspace.attendance_report import write_index
    index = write_index(report,path)
    compact = json.loads(index.read_bytes())
    assert 'candidate' not in compact and 'effective_candidate' not in compact
    assert compact['source_report_sha256']==file_digest(path)
    with closing(ro(ws.path)) as db:
        visible = summary(ws.path,db,report['revision'],'lot',doc)
        assert visible['status']=='COMPLETE' and visible['pages'][0]['after']==4
    # A direct report mutation of the baseline is rejected, not rendered.
    report['baseline'][ref]='stale'
    path.write_text(json.dumps(report),encoding='utf-8')
    with closing(ro(ws.path)) as db:
        assert summary(ws.path,db,report['revision'],'lot',doc)['status']=='STALE'


def test_cli_normal_verbose_json_and_partial(tmp_path):
    ws,doc,ref,source = workspace_fixture(tmp_path)
    command = [sys.executable,'src/scripts/preview_attendance.py','--workspace',str(ws.path),
               '--lot','lot','--document',doc,'--ref',ref]
    for mode in ([],['--verbose'],['--json']):
        run = subprocess.run(command+mode,capture_output=True,text=True,timeout=60,env=dict(os.environ,PYTHONIOENCODING='utf-8'))
        assert run.returncode==0, run.stderr
        assert 'INFO' in run.stderr and ('publish diagnostic report' in run.stderr or 'reused=1' in run.stderr)
        if mode==['--json']:
            assert json.loads(run.stdout)['status']=='COMPLETE'
        else:
            assert len(run.stdout.splitlines())==1 and 'Report:' in run.stdout
            assert 'gaps_before' not in run.stdout
        index_command = [sys.executable,'src/scripts/preview_attendance.py','--workspace',str(ws.path),'--index-existing']
        indexed = subprocess.run(index_command+mode,capture_output=True,text=True,timeout=60)
        assert indexed.returncode==0 and 'Attendance indexes' in indexed.stderr
        if mode==['--json']:
            assert json.loads(indexed.stdout)['counts']['reused']==1
        else:
            assert len(indexed.stdout.splitlines())==1 and 'Report:' in indexed.stdout
    next((tmp_path/'sources').glob('*.pdf')).unlink()
    run = subprocess.run(command+['--json'],capture_output=True,text=True,timeout=60)
    assert run.returncode==2 and json.loads(run.stdout)['status']=='PARTIAL'
    assert 'partial' in run.stderr.lower()


def test_index_partial_failure_preserves_good_results(tmp_path):
    from core.workspace.attendance_report import index_existing
    ws,doc,ref,_ = workspace_fixture(tmp_path)
    _,path = build_preview(ws.path,'lot',doc,[ref])
    (path.parent/('a'*64+'.json')).write_text('{broken')
    report,_ = index_existing(ws.path)
    assert report['status']=='PARTIAL' and report['counts']['failed']==1
    assert report['counts']['processed']==1
    assert path.with_suffix('.index.json').is_file()


def test_stalled_phase_reports_wait_without_fake_progress(tmp_path,monkeypatch,caplog):
    from core.workspace import attendance_preview as service
    from core.pipeline.progress import progress_operation
    ws,doc,ref,_ = workspace_fixture(tmp_path)
    real = service.compose_candidate
    def slow(*args,**kwargs):
        time.sleep(.09)
        return real(*args,**kwargs)
    monkeypatch.setattr(service,'compose_candidate',slow)
    monkeypatch.setattr(service,'progress_operation',lambda *a,**kw:progress_operation(*a,interval=.02,**kw))
    with caplog.at_level('INFO'):
        service.build_preview(ws.path,'lot',doc,[ref])
    waits = [r.message for r in caplog.records if 'canonical parse and Effective simulation' in r.message and 'trascorso' in r.message]
    assert any('0/1 (0%)' in message for message in waits)
    assert any('stato=success' in r.message and 'report=' in r.message for r in caplog.records)
