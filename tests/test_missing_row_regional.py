import json
from pathlib import Path
import pytest
import pymupdf
from core.documents.missing_row_regional import regional_proposal,_proposal
from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import file_digest
from core.workspace.missing_row_detection import detect_missing_rows
from test_missing_row_detection import page


def fixture(tmp):
    pdf=tmp/'temp.pdf'
    with pymupdf.open() as doc:doc.new_page(width=1000,height=1000);doc.save(pdf)
    digest=file_digest(pdf); store=PDFSources(tmp);pdf.rename(store.path(digest))
    p=page(raw_missing=False);p['integration_context']['page'].update(source_digest=digest,page_no=1)
    g,=detect_missing_rows(p)
    return p,g,store


def test_bound_crop_and_mocked_ocr(tmp_path):
    p,g,store=fixture(tmp_path); copies=json.dumps(p,sort_keys=True); calls=[]
    # Crop spans x=.03 to .6 and approximately y=.172 to .188; tokens safely interior.
    def read(raster,timeout):
        calls.append((raster.size,timeout));w,h=raster.size
        def item(t,x0,x1,c):return dict(text=t,x0=x0*w,y0=.25*h,x1=x1*w,y1=.75*h,confidence=c)
        return {'ocr_engine':'mock-local','words':[item('4 DOM',.005,.06,99),item('E07:01',.3,.4,98),item('U14:00',.55,.65,97)]}
    r=regional_proposal(p,g,store,read=read,timeout=5)
    assert r['status']=='proposal_requires_review' and r['proposal']['requires_review'] is True
    assert [(e['direction'],e['time']) for e in r['proposal']['events']]==[('E','07:01'),('U','14:00')]
    assert r['identity']['source_digest']==g['row_evidence']['source_digest'] and r['identity']['gap_id']==g['gap_id']
    assert len(r['raster']['sha256'])==64 and len(calls)==1 and calls[0][1]==5
    assert json.dumps(p,sort_keys=True)==copies
    store.path(r['identity']['source_digest']).write_bytes(b'changed')
    assert regional_proposal(p,g,store,read=read)['status']=='source_missing_or_invalid' and len(calls)==1


def test_proposal_vetoes_unknown_date_direction_low_score_and_duplicate(tmp_path):
    p,g,_=fixture(tmp_path); e=g['row_evidence'];
    date={'raw':'4 DOM','bbox':(.03,.175,.06,.18),'confidence':99};clock={'raw':'E07:00','bbox':(.2,.175,.25,.18),'confidence':95}
    assert _proposal([date,clock],e)
    for wrong in ('3 DOM','4 LUN','4 DOM 5'):
        assert _proposal([dict(date,raw=wrong),clock],e) is None
    for wrong in ('07:00','E29:10','E24:01','E0700'):
        assert _proposal([date,dict(clock,raw=wrong)],e) is None
    assert _proposal([date,dict(clock,confidence=89)],e) is None
    assert _proposal([date,clock,dict(clock,bbox=(.3,.175,.35,.18))],e) is None
    assert _proposal([],e) is None


def test_stale_geometry_never_calls_ocr(tmp_path):
    p,g,store=fixture(tmp_path);g['row_evidence']['bbox']=[0,0,1,1]
    with pytest.raises(ValueError,match='stale_candidate'):regional_proposal(p,g,store,read=lambda *_:pytest.fail('OCR must not run'))
    p,g,store=fixture(tmp_path); p['geometry']['rotation_ccw']=45
    with pytest.raises(ValueError,match='unsupported_rotation'):regional_proposal(p,g,store,read=lambda *_:pytest.fail('OCR must not run'))


def test_cli_regional_requires_opt_in_and_budget(tmp_path,monkeypatch):
    import sqlite3
    from contextlib import contextmanager
    import core.documents.missing_row_regional as regional
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]/'src/scripts'))
    import recover_missing_rows as cli
    p,g,_=fixture(tmp_path);g2=dict(g,gap_id='second');calls=[]
    class MockWorkspace:
        path=tmp_path/'workspace.sqlite'
        @contextmanager
        def transaction(self):
            c=sqlite3.connect(':memory:');c.execute('CREATE TABLE pages(lot,ref)');c.execute("INSERT INTO pages VALUES('lot','p1')")
            try:yield c
            finally:c.close()
        def _revision(self,db):return 42
        def _check(self,db,expected):assert expected==42
        def scan_missing_rows(self,lot,ref,**kwargs):
            assert kwargs['dry_run'] is True
            return dict(revision=42,detected=2,added=0,recovered=0,unresolved=2,skipped=0,gaps=[g,g2])
        def page(self,lot,ref):return dict(revision=42,parsed=p,page={'gaps':[]})
    def fake(*args,**kwargs):
        calls.append(kwargs['timeout']);return dict(status='proposal_requires_review',proposal={'date':'2024-02-04'})
    monkeypatch.setattr(cli,'select_lots',lambda *a:{'lot':tmp_path/'artifacts'})
    monkeypatch.setattr(cli,'registered_workspace',lambda *a:(MockWorkspace(),{'lot':'lot'}))
    monkeypatch.setattr(cli,'setup_logging',lambda *a:None)
    monkeypatch.setattr(regional,'regional_proposal',fake)
    args=['--run','block','--ref','p1']
    assert cli.main(args+['--out',str(tmp_path/'plain.json')])==0 and not calls
    assert cli.main(args+['--out',str(tmp_path/'unsafe.json'),'--regional-ocr','--apply'])==2 and not calls
    output=tmp_path/'regional.json'
    assert cli.main(args+['--out',str(output),'--regional-ocr','--regional-limit','1','--regional-timeout','5'])==2
    report=json.loads(output.read_text());assert calls==[5] and report['regional_attempts']==1 and report['regional_deferred']==1 and report['status']=='partial'
