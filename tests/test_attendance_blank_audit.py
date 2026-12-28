from io import BytesIO
import json
import logging
import sqlite3
import subprocess
import sys
import time

from PIL import Image
import pymupdf

from core.pipeline.fingerprints import file_digest
from core.pipeline.progress import progress_operation
from core.workspace import attendance_blank_audit as module
from core.workspace.global_parser_replay import packed
from test_attendance_discovery_summary import fixture


def test_physical_categories_include_annotations_and_never_ocr():
    with pymupdf.open() as pdf:
        blank=pdf.new_page(width=100,height=100)
        result=module.inspect_page(blank)
        assert result['classification']=='WHITE_RASTER' and result['nonwhite_pixels']==0
        blank.draw_rect((10,10,20,20),color=(0,0,0))
        assert module.inspect_page(blank)['classification']=='VECTOR_TEXT_OR_ANNOTATIONS'
        text=pdf.new_page(width=100,height=100);text.insert_text((10,30),'TEST')
        assert module.inspect_page(text)['native_chars']==4
        annotation=pdf.new_page(width=100,height=100);annotation.add_text_annot((10,10),'test fixture')
        assert module.inspect_page(annotation)['annotations']==1
        image=pdf.new_page(width=100,height=100)
        stream=BytesIO();Image.new('RGB',(10,10),'black').save(stream,format='PNG')
        image.insert_image((10,10,20,20),stream=stream.getvalue())
        result=module.inspect_page(image)
        assert result['classification']=='VISIBLE_CONTENT' and result['images']==1


def audit_fixture(tmp_path):
    _,journal,output=fixture(tmp_path)
    sources=tmp_path/'sources';sources.mkdir()
    pdf_path=tmp_path/'fixture.pdf'
    with pymupdf.open() as pdf:
        pdf.new_page(width=100,height=100);pdf.save(pdf_path)
    sha=file_digest(pdf_path);pdf_path.rename(sources/(sha+'.pdf'))
    with sqlite3.connect(journal) as db:
        db.execute("update source_scope set sha=?,kind='no_text_no_image',status='HOLD'",(sha,))
    visual=tmp_path/'visual.sqlite'
    with sqlite3.connect(visual) as db:
        db.execute('create table pages(lot,ref,payload)')
        db.execute('insert into pages values(?,?,?)',('Blocco 1/test/artifacts','private-person-ref',packed(dict(
            identity=dict(source_digest=sha,page_no=1),frame_bound=False,raster_status='blank_raster'))))
    return journal,sources,visual,output


def test_unbound_census_renders_once_and_verified_receipt_is_reused(tmp_path,caplog,monkeypatch):
    journal,sources,visual,output=audit_fixture(tmp_path)
    original=module.inspect_page
    def stalled(page):
        time.sleep(.04)
        return original(page)
    monkeypatch.setattr(module,'inspect_page',stalled)
    monkeypatch.setattr(module,'progress_operation',lambda stage:progress_operation(stage,interval=.01))
    before=(journal.read_bytes(),visual.read_bytes())
    with caplog.at_level(logging.INFO):
        report,path=module.audit(journal,sources,visual,output,expected_revision=7,expected_policy='frozen')
    assert report['counts']['rendered']==1 and report['all_pages_remain_hold']
    assert report['records'][0]['status']=='HOLD' and not report['coverage_complete_claimed']
    assert 'heartbeat' in caplog.text and 'nessun elemento completato' in caplog.text and 'fine | stato=success' in caplog.text
    report,_=module.audit(journal,sources,visual,output,expected_revision=7,expected_policy='frozen')
    assert report['counts']['reused']==1 and report['counts']['rendered']==0
    assert before==(journal.read_bytes(),visual.read_bytes())
    assert 'private-person' not in path.read_text()
    saved=json.loads(path.read_text());saved['records'][0]['native_chars']=999;path.write_text(json.dumps(saved))
    report,_=module.audit(journal,sources,visual,output,expected_revision=7,expected_policy='frozen')
    assert report['counts']['rendered']==1


def test_cli_modes_and_partial_source_failure(tmp_path):
    journal,sources,visual,output=audit_fixture(tmp_path)
    cmd=[sys.executable,'src/scripts/audit_attendance_blank_pages.py','--journal',str(journal),'--sources',str(sources),
         '--visual',str(visual),'--output',str(output),'--revision','7','--policy','frozen']
    for mode in ([],['--verbose'],['--json']):
        result=subprocess.run(cmd+mode,capture_output=True,text=True,timeout=30)
        assert result.returncode==0 and 'Attendance physical audit' in result.stderr
        if mode==['--json']:assert json.loads(result.stdout)['counts']['held']==1
        else:assert len(result.stdout.splitlines())==1 and '1 pagine HOLD' in result.stdout
    for path in sources.glob('*.pdf'):path.write_bytes(b'changed source')
    result=subprocess.run(cmd,capture_output=True,text=True,timeout=30)
    assert result.returncode==2 and result.stdout.startswith('PARTIAL') and 'stato=partial' in result.stderr
    saved=json.loads((output/'summary.json').read_text())
    assert saved['counts']['failed']==1 and saved['records'][0]['classification']=='RENDER_FAILURE'
