import json
import sqlite3
import pymupdf
import pytest
from core.pipeline.fingerprints import fingerprint,file_digest
from core.workspace.orientation_binding import prove,verified_render_layout,local_plan,raster
from core.workspace.expected_punch_gaps import materialize
from core.tools.expected_punch_effective_filter import Coverage
from test_expected_punch_effective_filter import fixture


def document(tmp_path,*,wrong=False,blank=False):
    repo=tmp_path;root=repo/'runs';root.mkdir();(root/'sources').mkdir()
    pdf=root/'temp.pdf'
    with pymupdf.open() as doc:
        page=doc.new_page(width=200,height=200)
        for i in range(16):
            x=15+(i%4)*45;y=20+(i//4)*45
            page.insert_text((x,y),f'W{i:02}',fontsize=10)
        doc.save(pdf)
    with pymupdf.open(pdf) as doc:
        words=[]
        for i,w in enumerate(doc[0].get_text('words')):
            b=list(w[:4])
            if wrong:b=[200-b[2],200-b[3],200-b[0],200-b[1]]
            words.append(dict(word_index=i,line_id=f'l{i}',text=w[4],confidence=95,x0=b[0],y0=b[1],x1=b[2],y1=b[3]))
    if blank:
        with pymupdf.open() as doc:
            doc.new_page(width=200,height=200);doc.save(root/'blank.pdf')
        pdf=root/'blank.pdf'
    digest=file_digest(pdf);pdf.rename(root/'sources'/(digest+'.pdf'))
    layout=dict(page_no=1,width=200,height=200,words=words,lines=[dict(w,word_indices=[w['word_index']]) for w in words])
    lot='Blocco 1/test/artifacts';path=root/lot/'documents/docs/a.json';path.parent.mkdir(parents=True)
    raw=dict(schema_version='text_layout_v1',source=dict(file_id='fid'),extraction=dict(source_sha256=digest,signature='sig',source_revision='source_rev',engine='task_graph_v1',pages=[dict(page_no=1,method='ocr' if blank else 'normal')]),layout=dict(pages=[layout]))
    path.write_text(json.dumps(raw),encoding='utf-8')
    workspace=root/'.workspace.sqlite';db=sqlite3.connect(workspace)
    db.execute('CREATE TABLE checkpoint_units(lot,step,unit,state,result)')
    receipt=dict(result=dict(source_sha256=digest,file_id='fid',ocr_version='sig',doc_json='docs/a.json'),artifacts=[dict(artifact=str(path),sha256=file_digest(path))])
    db.execute('INSERT INTO checkpoint_units VALUES(?,?,?,?,?)',(lot,'extract_documents','fid','completed',json.dumps(receipt)))
    db.commit()
    ref=path.relative_to(repo).as_posix()+'#p1'
    page=dict(page_ref=ref,geometry=dict(width=200,height=200,rotation_ccw=None,layout_revision=fingerprint(layout)),
        page_record=dict(source_doc_json=path.relative_to(repo).as_posix()),integration_context=dict(page=dict(source_digest=digest,source_file_id='fid',page_no='1'),spatial_context=layout))
    return workspace,db,lot,page,path


@pytest.mark.parametrize('wrong,angle', [(False, 0), (True, 180)])
def test_display_registration_uses_exact_pdf_without_mutating_layout(tmp_path,wrong,angle):
    from core.workspace.inspector_orientation import display_angle
    ws,db,lot,page,path=document(tmp_path,wrong=wrong)
    db.close()
    layout=page['integration_context']['spatial_context']
    digest=page['integration_context']['page']['source_digest']
    assert display_angle(ws,digest,1,layout)==angle
    assert 'rotation_ccw' not in layout
    (ws.parent/'sources'/(digest+'.pdf')).write_bytes(b'changed')
    assert display_angle(ws,digest,1,layout) is None


def test_native_exact_zero_and_overlay(tmp_path):
    ws,db,lot,page,path=document(tmp_path)
    proof=prove(ws,db,lot,page)
    assert proof['status']=='NATIVE_EXACT_ZERO' and proof['rotation_ccw_resolved']==0
    copy=verified_render_layout(ws,db,lot,page,proof)
    assert copy['rotation_ccw']==0 and 'rotation_ccw' not in page['integration_context']['spatial_context']
    page['integration_context']['spatial_context']['words'][0]['text']='changed'
    page['geometry']['layout_revision']=fingerprint(page['integration_context']['spatial_context'])
    with pytest.raises(ValueError):verified_render_layout(ws,db,lot,page,proof)
    rebound=prove(ws,db,lot,page)
    assert rebound['status']=='NATIVE_EXACT_ZERO' and rebound['witness']['text_overlay']
    page['integration_context']['spatial_context']['words'][0]['x0']+=1
    page['geometry']['layout_revision']=fingerprint(page['integration_context']['spatial_context'])
    assert prove(ws,db,lot,page)['status']=='HOLD_EXACT_INPUT'
    db.close()


def test_wrong_orientation_not_zero(tmp_path):
    ws,db,lot,page,_=document(tmp_path,wrong=True)
    proof=prove(ws,db,lot,page)
    assert proof['status']=='HOLD_ORIENTATION_AMBIGUITY' and proof['rotation_ccw_resolved'] is None
    assert proof['evidence']['rotation_ccw']==180
    db.close()


def test_blank_and_receipt_change(tmp_path):
    ws,db,lot,page,path=document(tmp_path,blank=True)
    assert prove(ws,db,lot,page)['status']=='HOLD_ORIENTATION_AMBIGUITY'
    path.write_text(path.read_text()+' ',encoding='utf-8')
    assert prove(ws,db,lot,page)['status']=='HOLD_EXACT_INPUT'
    db.close()


def test_inspector_scan_registration_without_text_layer(tmp_path):
    from core.workspace.inspector_orientation import display_angle
    with pymupdf.open() as doc:
        page=doc.new_page(width=320,height=400)
        words=[]
        for x in (20,60,100,180,220,260):
            for y in (20,70,120,220,270,320):
                b=[x,y,x+12,y+7]
                page.draw_rect(pymupdf.Rect(*b),color=None,fill=(0,0,0))
                words.append(dict(word_index=len(words),confidence=95,text='AA',x0=b[0],y0=b[1],x1=b[2],y1=b[3]))
        pdf=tmp_path/'scan.pdf'
        doc.save(pdf)
    digest=file_digest(pdf)
    (tmp_path/'sources').mkdir()
    pdf.rename(tmp_path/'sources'/(digest+'.pdf'))
    layout=dict(width=320,height=400,page_no=1,words=words)
    assert display_angle(tmp_path/'workspace.sqlite',digest,1,layout)==0
    layout['words']=words[:5]
    assert display_angle(tmp_path/'workspace.sqlite',digest,1,layout) is None


def test_symmetric_raster_ambiguity():
    with pymupdf.open() as doc:
        page=doc.new_page(width=200,height=200)
        words=[]
        for x in (20,50,80,120,150,180):
            for y in (20,50,80,120,150,180):
                b=[x-3,y-2.5,x+3,y+2.5]
                page.draw_rect(pymupdf.Rect(*b),color=(0,0,0),fill=(0,0,0))
                words.append(dict(word_index=len(words),confidence=95,text='AA',x0=b[0],y0=b[1],x1=b[2],y1=b[3]))
        r=raster(dict(width=200,height=200,page_no=1,words=words),page,[0,180])
        assert r['status']=='HOLD_RASTER_AMBIGUITY'


def test_unknown_direction_local_proposal_not_event(monkeypatch):
    layout,page,candidate=fixture()
    layout['words'][2]['text']='19S5';layout['words'][2]['confidence']=40
    rev=fingerprint(layout);page['geometry']['layout_revision']=rev
    page['integration_context']['revision']='base'
    page['integration_context']['page']['page_no']=1
    page['page_ref']='p';page['quality']=dict(functional_state='READY')
    for e in page['entities']:
        if 'anchor' in e:e['anchor']['layout_revision']=rev
    candidate.update(text='19S5',word_indices=[3],bbox=[50,20,60,23],possible_direction=None,possible_clock_cores=[],confidence=40)
    source=page['integration_context']['page']['source_digest']
    d=Coverage(layout,page,source,rev).classify(candidate)
    assessment=dict(status='SHADOW',effective_page_sha256=fingerprint(page),candidates=[dict(candidate=candidate,disposition=d)])
    gaps=materialize(page,assessment)
    monkeypatch.setattr('core.workspace.orientation_binding.verified_render_layout',lambda *args:{**layout,'rotation_ccw':0})
    hist=dict(source_digest=source,layout_revision=rev,candidates=[dict(candidate=candidate,recovery=dict(prior_token_receipts=[]))])
    plan=local_plan(None,None,'lot',page,{'checksum':'proof'},gaps,hist)
    assert plan['tasks'][0]['status']=='queued' and plan['tasks'][0]['direction'] is None
    assert plan['tasks'][0]['requires_explicit_direction'] and plan['tasks'][0]['admission']=='HOLD_EXPLICIT_VISUAL_EU_REQUIRED'



def test_unknown_direction_literal_requires_explicit_observed_marker():
    from core.workspace.orientation_binding import literal_proposal
    task=dict(direction=None,printed_date='2024-01-01')
    reads=[dict(variant='raw',text='E19:55',score=.99),dict(variant='contrast',text='E19:55',score=.99)]
    result=literal_proposal(task,reads)
    assert result['suggested_event']==dict(date='2024-01-01',time='19:55',direction='E') and result['approval_required']
    assert literal_proposal(task,[dict(r,text='19:55') for r in reads])['suggested_event'] is None
    assert literal_proposal(dict(task,direction='U'),reads)['suggested_event'] is None
    assert literal_proposal(task,[dict(r,text='E19:55p') for r in reads])['suggested_event'] is None
