from core.tools.structural_ocr_crops import plan,pixel_box,global_token,dedupe,clocks,score


def test_global_geometry_and_identical_overlap_deduplication():
    box=pixel_box([.2,.3,.4,.5],1000,1000,pad=0)
    t=global_token('07:05',.9,[[10,20],[40,20],[40,50],[10,50]],box,1000,1000,'crop-a')
    u=global_token('07:05',.8,[[10,20],[40,20],[40,50],[10,50]],box,1000,1000,'crop-b')
    assert t['bbox']==[.21,.32,.24,.35]
    result=dedupe([t,u]);assert len(result)==1 and result[0]['crops']==['crop-a','crop-b']
    direct=global_token('07:05',.8,None,box,1000,1000,'direct',True)
    assert direct['bbox_kind']=='crop_only' and direct['bbox']==[.2,.3,.4,.5]


def test_no_invented_clock_and_no_partial_precision():
    tokens=[dict(text=t,bbox=[0,.1,.1,.2],bbox_kind='detected',confidence=.9,crops=['x']) for t in ('0705','07:050','24:01','07:05','06.55')]
    assert [c['time'] for c in clocks(tokens)]==['07:05','06:55']
    sections={'geometry':{'items':[{'id':'cell','bbox':[.5,.1,.6,.2]}]},'punches':{'verification':'verified','coverage':'partial','items':[dict(day=1,time='07:05',direction='E',cell_id='cell')]}}
    metrics=score(tokens,sections);assert metrics['clock_value']['matched']==1 and metrics['clock_value']['precision'] is None
    assert metrics['cell_clock']['matched']==0


def test_oracle_and_fallback_are_explicit():
    assert plan('O1_production_regional',[],None)[0]==[]
    assert plan('O8_adaptive',[],None)[1]=='no_validated_cell_geometry_full_fallback'
    assert plan('O6_cells_oracle',[dict(kind='cell',id='x',bbox=[0,0,1,1])],None)[0]==[]
    gold={'verification':'verified','items':[dict(kind='cell',id='g',bbox=[0,0,.2,.3])]}
    crops,_=plan('O7_direct_cells_oracle',[],gold);assert crops[0]['id']=='g' and crops[0]['direct']


def test_conflicting_overlapping_clock_values_not_credited():
    a=dict(text='07:05',confidence=.92,bbox=[.1,.1,.2,.2],bbox_kind='detected',crops=['a'])
    b=dict(text='07:15',confidence=.91,bbox=[.1,.1,.2,.2],bbox_kind='detected',crops=['b'])
    tokens=dedupe([a,b]);assert all(t['clock_conflict'] for t in tokens)
    sections={'punches':{'verification':'verified','coverage':'partial','items':[dict(day=1,direction='E',time='07:05')]}}
    assert score(tokens,sections)['clock_value']['matched']==0


def test_targeted_fixture_reuses_receipts_and_counts_false_clock(tmp_path,monkeypatch):
    import json
    import pymupdf
    from types import SimpleNamespace
    from core.pipeline.fingerprints import file_digest
    from core.tools.structural_benchmark_dataset import prepare,STRATA
    from core.tools import structural_ocr_targeted as targeted
    pdf=tmp_path/'source.pdf'
    with pymupdf.open() as doc:
        for _ in STRATA:doc.new_page().insert_text((20,30),'07:05')
        doc.save(pdf)
    cases=[dict(lot='Synthetic',stratum=s,selection_reason='fixture',pdf_path=str(pdf),pdf_sha256=file_digest(pdf),pdf_page=i+1) for i,s in enumerate(STRATA)]
    dataset=prepare(tmp_path,'target-dataset',cases,quota=1);case=dataset['cases'][0]
    path=tmp_path/'targets.json';targets=[dict(target_id='positive',case_id=case['case_id'],raster_sha256=case['raster']['sha256'],bbox=[0,0,.2,.2],verification='verified_visual',provenance='fixture',kind='clock',expected_clock='07:05',expected_text='07:05'),dict(target_id='negative',case_id=case['case_id'],raster_sha256=case['raster']['sha256'],bbox=[.5,.5,.7,.7],verification='verified_visual',provenance='fixture',kind='blank',expected_clock=None,expected_text='')]
    path.write_text(json.dumps(targets),encoding='utf-8');calls=[]
    def fake(*args,**kwargs):
        calls.append(kwargs['use_det']);return SimpleNamespace(txts=['07:05'],scores=[.9],boxes=[[[1,1],[10,1],[10,10],[1,10]]])
    monkeypatch.setattr(targeted,'rapidocr_engine',lambda _:fake)
    out=tmp_path/'target-results';r=targeted.run(tmp_path/'target-dataset',path,out)
    assert len(calls)==4 and all(s['clock_hits']==1 and s['false_clock_controls']==1 for s in r['summary'].values())
    targeted.run(tmp_path/'target-dataset',path,out,resume=True);assert len(calls)==4
