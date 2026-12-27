import json
import sqlite3
import zlib
import pymupdf
import pytest
from core.pipeline.fingerprints import fingerprint,file_digest
from core.workspace.expected_punch_gaps import materialize,producer
from core.workspace.geometry_recovery import build,execute,proposal,region_tasks,seal
from test_expected_punch_effective_filter import fixture


def case(tmp_path,*,rotation=0,confidence=40,raw='19S5',historical=False):
    pdf=tmp_path/'source.pdf'
    with pymupdf.open() as doc:
        doc.new_page(width=100,height=100);doc.save(pdf)
    source=file_digest(pdf)
    folder=tmp_path/'sources';folder.mkdir()
    pdf.rename(folder/(source+'.pdf'))
    layout,page,candidate=fixture()
    layout['rotation_ccw']=rotation
    layout['words'][2]['text']=raw
    layout['words'][2]['confidence']=confidence
    rev=fingerprint(layout)
    page.update(page_ref='runs/lot/documents/docs/a.json#p1',quality=dict(functional_state='READY'),page_record=dict(quality_state='READY'))
    page['geometry'].update(layout_revision=rev,rotation_ccw=rotation)
    page['integration_context']['page'].update(source_digest=source,page_no='1')
    page['integration_context']['revision']='base'
    for e in page['entities']:
        if 'anchor' in e:e['anchor']['layout_revision']=rev
    candidate.update(word_indices=[3],bbox=[50,20,60,23],text=raw,confidence=confidence,possible_clock_cores=[])
    from core.tools.expected_punch_effective_filter import Coverage
    disposition=Coverage(layout,page,source,rev).classify(candidate)
    record=dict(status='SHADOW',effective_page_sha256=fingerprint(page),
        candidates=[dict(candidate=candidate,disposition=disposition)])
    prior_dir=tmp_path/'history';prior_dir.mkdir()
    readings=[dict(variant='raw',dpi=300,text='E09:23',score=.98),dict(variant='contrast',dpi=450,text='E09:23',score=.97)]
    if historical:
        ident=dict(lot='lot',document='docs/a.json',source_digest=source,page_no=1,layout_digest=rev,policy='old')
        old=seal(dict(status='complete',identity=ident,results=[dict(word_index=3,original=raw,bbox=candidate['bbox'],status='review_changed_text',readings=readings)]))
        historical_receipt=dict(selection_identity=dict(identity=ident,plan_layout_revision=rev),result=old)
        mark=fingerprint(historical_receipt);historical_receipt['checkpoint_sha256']=mark
        (prior_dir/'one.json').write_text(json.dumps(historical_receipt),encoding='utf-8')
        record['candidates'][0]['recovery']=dict(prior_token_receipts=[dict(word_index=3,checkpoint_sha256=mark)])
    gaps=materialize(page,record)
    workspace=tmp_path/'workspace.sqlite';cache=tmp_path/'cache.sqlite';census=tmp_path/'census.sqlite'
    with sqlite3.connect(workspace) as db:
        db.executescript('CREATE TABLE pages(lot,ref,doc,payload); CREATE TABLE parsed_entities(lot,ref,ordinal,payload); CREATE TABLE parsed_gaps(lot,ref,ordinal,payload); CREATE TABLE lots(id,manifest); CREATE TABLE sources(id,lot,ref,kind,origin,payload,active); CREATE TABLE ready_projection(lot,ref,entity_id,payload);')
        db.execute('INSERT INTO pages VALUES(?,?,?,?)',('lot',page['page_ref'],'doc',json.dumps(page)))
        db.execute('INSERT INTO lots VALUES(?,?)',('lot','{}'))
        db.executescript('CREATE TABLE metadata(key,value); INSERT INTO metadata VALUES("revision","7"); CREATE TABLE detail_projection(lot,ref,payload);')
        db.execute('INSERT INTO detail_projection VALUES(?,?,?)',('lot',page['page_ref'],zlib.compress(json.dumps(dict(page=page)).encode())))
    with sqlite3.connect(cache) as db:
        db.executescript('CREATE TABLE metadata(key,value); CREATE TABLE candidate_pages(lot,ref,page_sha,gaps,count);')
        db.executemany('INSERT INTO metadata VALUES(?,?)',[('schema','nursind.geometry_gaps.v1'),('producer',producer()),('revision','7'),('identity','fixture')])
        db.execute('INSERT INTO candidate_pages VALUES(?,?,?,?,?)',('lot',page['page_ref'],fingerprint(page),json.dumps(gaps),len(gaps)))
    with sqlite3.connect(census) as db:
        db.executescript('CREATE TABLE meta(key,value); CREATE TABLE page_results(lot,ref,record);')
        db.execute('INSERT INTO meta VALUES(?,?)',('identity',json.dumps(dict(revision=7,total=1))))
        db.execute('INSERT INTO page_results VALUES(?,?,?)',('lot',page['page_ref'],json.dumps(record)))
    return workspace,cache,census,page,gaps,record,prior_dir,readings


def test_one_roi_checkpoint_and_exact_source(tmp_path):
    ws,cache,census,p,gaps,record,history,readings=case(tmp_path)
    plan=build(ws,cache,census,7)
    assert plan['counts']=={'queued':1}
    calls=[]
    def reader(*args):
        calls.append(1)
        return readings
    before=file_digest(ws)
    out=tmp_path/'out'
    result=execute(ws,cache,census,plan,out,max_reads=1,reader=reader)
    assert result['counts']['new_reads']==1 and calls==[1]
    result=execute(ws,cache,census,plan,out,max_reads=1,reader=reader)
    assert result['counts']['reused_checkpoint']==1 and calls==[1] and file_digest(ws)==before
    saved=json.loads((out/result['regions'][0]['path']).read_bytes())
    assert saved['readings']==readings and saved['proposal']['approval_required']
    assert saved['proposal']['suggested_event']=={'date':'2024-01-01','time':'09:23','direction':'E'}
    assert saved['proposal']['admission']=='HOLD_VISUAL_OR_INDEPENDENT_PROOF'


def test_historical_exact_no_call(tmp_path):
    ws,cache,census,p,gaps,record,history,readings=case(tmp_path,historical=True)
    plan=build(ws,cache,census,7)
    assert plan['counts']=={'reuse_historical':1}
    def never(*args):raise AssertionError('OCR called')
    out=tmp_path/'out'
    result=execute(ws,cache,census,plan,out,max_reads=1,history_paths=[history],reader=never)
    assert result['counts']['reused_historical']==1 and not result['counts'].get('new_reads')
    saved=json.loads((out/result['regions'][0]['path']).read_bytes())
    assert saved['readings']==readings and saved['historical']['historical_policy']=='old'


def test_unknown_rotation_and_semantic_hold(tmp_path):
    ws,cache,census,p,gaps,record,_,_=case(tmp_path,rotation=None)
    assert build(ws,cache,census,7)['counts']=={'HOLD_ROTATION':1}
    p['geometry']['rotation_ccw']=0
    # Native/qualified examples are semantic HOLD, regardless of rotation.
    gaps[0]['geometry_evidence']['effective_page_sha256']=fingerprint(p)
    gaps[0]['geometry_evidence']['candidate']['confidence']=99
    assert region_tasks('lot',p,gaps,record)[0]['state']=='HOLD_SEMANTIC'


def test_changed_plan_rejected_even_with_new_checksum(tmp_path):
    ws,cache,census,*_=case(tmp_path)
    plan=build(ws,cache,census,7)
    plan['tasks'][0]['candidate']['date']='2024-01-02'
    modified=seal({k:v for k,v in plan.items() if k!='checksum'})
    with pytest.raises(ValueError,match='plan_task_not_canonical'):
        execute(ws,cache,census,modified,tmp_path/'out',max_reads=1)
    assert not (tmp_path/'out'/'regions').exists()


def test_stale_revision_and_direction_disagreement(tmp_path):
    ws,cache,census,p,gaps,record,history,readings=case(tmp_path)
    plan=build(ws,cache,census,7)
    task=plan['tasks'][0]
    assert proposal(task,[dict(x,text='U09:23') for x in readings])['suggested_event'] is None
    with sqlite3.connect(ws) as db:db.execute('update metadata set value=8 where key="revision"')
    with pytest.raises(ValueError,match='workspace_revision_changed'):
        execute(ws,cache,census,plan,tmp_path/'out',max_reads=1)



def test_direct_cli_and_budget(tmp_path,monkeypatch):
    from pathlib import Path
    root=Path(__file__).parents[1]
    monkeypatch.syspath_prepend(str(Path.cwd()/'src/scripts'))
    monkeypatch.syspath_prepend(str(root/'src/scripts'))
    from recover_geometry_regions import main
    ws,cache,census,*_=case(tmp_path)
    out=tmp_path/'diagnostics'/'pilot'
    calls=[]
    def reader(*args):
        calls.append(1)
        return [dict(variant='raw',text='E09:23',score=.99),dict(variant='contrast',text='E09:23',score=.98)]
    monkeypatch.setattr('core.workspace.geometry_recovery.CellReader',lambda:reader)
    args=['--workspace',str(ws),'--cache',str(cache),'--cache-sha',file_digest(cache),'--census',str(census),'--census-sha',file_digest(census),'--revision','7','--out',str(out)]
    assert main(args)==0 and not calls
    assert main([*args,'--execute','--max-reads','1'])==0 and calls==[1]
    assert main([*args,'--execute','--max-reads','1'])==0 and calls==[1]
    assert json.loads((out/'report.json').read_bytes())['counts']['reused_checkpoint']==1



@pytest.mark.parametrize('state',['CLOSED_WITH_LIMITATIONS','BLOCKED','EXCLUDED'])
def test_page_state_restrictions(tmp_path,state):
    ws,cache,census,p,gaps,record,_,_=case(tmp_path)
    p['quality']['functional_state']=state
    gaps[0]['geometry_evidence']['effective_page_sha256']=fingerprint(p)
    assert region_tasks('lot',p,gaps,record)[0]['state']=='HOLD_PAGE_STATE'


def test_degraded_and_low_priority_veto(tmp_path):
    ws,cache,census,p,gaps,record,_,_=case(tmp_path)
    p['page_record']['quality_reasons']='physical_clipping'
    gaps[0]['geometry_evidence']['effective_page_sha256']=fingerprint(p)
    assert region_tasks('lot',p,gaps,record)[0]['state']=='HOLD_SOURCE_LIMITATION'
    p['page_record']['quality_reasons']=''
    gaps[0]['geometry_evidence']['effective_page_sha256']=fingerprint(p)
    gaps[0]['geometry_evidence']['disposition']['priority']='MEDIUM'
    assert region_tasks('lot',p,gaps,record)[0]['state']=='HOLD_WEAK_GEOMETRY'


def test_low_confidence_percentage_scale_and_nonclock(tmp_path):
    ws,cache,census,p,gaps,record,_,_=case(tmp_path,confidence=70)
    assert build(ws,cache,census,7)['counts']=={'HOLD_CONFIDENCE':1}
    p['diagnostics']=dict(signals=dict(native_text=True))
    gaps[0]['geometry_evidence']['effective_page_sha256']=fingerprint(p)
    assert region_tasks('lot',p,gaps,record)[0]['state']=='HOLD_NATIVE'
