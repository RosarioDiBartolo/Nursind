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
