from copy import deepcopy
from core.pipeline.fingerprints import fingerprint
from core.tools.expected_punch_effective_filter import Coverage

SOURCE='a'*64
def fixture():
    layout=dict(width=100,height=100,words=[dict(word_index=i,line_id=line,x0=x,y0=y,x1=x+10,y1=y+3,text=t) for i,line,x,y,t in [(1,'r',10,20,'01'),(2,'r',30,20,'bad'),(3,'r',50,20,'bad'),(4,'s',30,40,'bad')]],lines=[])
    rev=fingerprint(layout)
    def anchor(ids,boxes,line='r',method='tokens'):
        return dict(layout_revision=rev,word_indices=ids,boxes=boxes,line_ids=[line],method=method)
    b=[.3,.2,.4,.23]
    event=dict(id='old',type='event',parent_id='row',value=dict(event_ts='2024-01-01 08:00:00',event_time_hhmm='08:00',event_kind='E'),anchor=anchor([2],[b]))
    page=dict(geometry=dict(width=100,height=100,layout_revision=rev),integration_context=dict(spatial_context=layout,page=dict(source_digest=SOURCE)),entities=[
        dict(id='row',type='daily_row',anchor=anchor([1,2,3],[[.1,.2,.2,.23],b,[.5,.2,.6,.23]])),
        dict(id='date',type='date',parent_id='row',value=dict(date='2024-01-01')),event],gaps=[])
    candidate=dict(word_indices=[2],line_id='r',date='2024-01-01',bbox=[30,20,40,23],possible_clock_cores=['08:00'],possible_direction='E',evidence=dict(lane=dict(peer_lines=['a','b','c'],support='header_plus_peer')))
    return layout,page,candidate

def assess(layout,page,candidate):return Coverage(layout,page,SOURCE,fingerprint(layout)).classify(candidate)

def test_exact_token_occurrence_covered():
    l,p,c=fixture();v=assess(l,p,c);assert v['covered'] and v['event_ids']==['old']

def test_same_value_different_token_never_dedup():
    l,p,c=fixture();c.update(word_indices=[3],bbox=[50,20,60,23]);v=assess(l,p,c);assert not v['covered'] and v['disposition']=='POSSIBLE_VALUE_ALREADY_REPRESENTED'

def test_duplicate_anchors_hold():
    l,p,c=fixture();p['entities'].append(dict(deepcopy(p['entities'][-1]),id='duplicate'));v=assess(l,p,c);assert not v['covered'] and v['disposition']=='HOLD_PHYSICAL_CONFLICT'

def test_unanchored_ai_value_never_dedup():
    l,p,c=fixture();p['entities'][-1]['anchor']=dict(layout_revision=None,word_indices=[],boxes=[],line_ids=[]);v=assess(l,p,c);assert not v['covered'] and v['possible_value_ids']==['old']

def test_wrong_day_or_direction_never_dedup():
    l,p,c=fixture();c['date']='2024-01-02';assert assess(l,p,c)['disposition']=='HOLD_UNCERTAIN_DATE'
    c['date']='2024-01-01';c['possible_direction']='U';assert assess(l,p,c)['disposition']=='HOLD_PHYSICAL_CONFLICT'

def test_exact_box_only_and_broad_box():
    l,p,c=fixture();an=p['entities'][-1]['anchor'];an.update(word_indices=[],method='direct_bbox');assert assess(l,p,c)['covered']
    an['boxes']=[[.29,.19,.41,.24]];assert assess(l,p,c)['disposition']=='HOLD_PHYSICAL_CONFLICT'

def test_foreign_row_cannot_cover():
    l,p,c=fixture();p['entities'][-1]['parent_id']='other';assert assess(l,p,c)['disposition']=='HOLD_PHYSICAL_CONFLICT'

def test_gap_reuse_not_coverage():
    l,p,c=fixture();e=p['entities'].pop();p['gaps']=[dict(gap_id='g',status='OPEN',anchor=e['anchor'])];v=assess(l,p,c);assert not v['covered'] and v['existing_gap_ids']==['g'] and v['priority']=='REUSE_ROI'

def test_invalid_candidate_or_layout_hold():
    l,p,c=fixture();c['bbox']=[29,20,40,23];assert assess(l,p,c)['disposition']=='HOLD_UNBOUND_LAYOUT'
    c['bbox']=[30,20,40,23];p['geometry']['layout_revision']='stale';assert assess(l,p,c)['disposition']=='HOLD_UNBOUND_LAYOUT'

def test_unknown_direction_not_invented_and_confidence_not_filter():
    l,p,c=fixture();p['entities'].pop();c.update(possible_direction=None,possible_clock_cores=[],confidence=99)
    v=assess(l,p,c);assert not v['covered'] and v['priority']=='HIGH' and 'direction' not in v

def test_printed_midnight_distinguishable():
    l,p,c=fixture();p['entities'][-1]['value'].update(event_ts='2024-01-02 00:00:00',event_time_hhmm='24:00')
    c['possible_clock_cores']=['24:00'];assert assess(l,p,c)['covered']
    c['possible_clock_cores']=['00:00'];assert assess(l,p,c)['disposition']=='HOLD_PHYSICAL_CONFLICT'


def test_existing_roi_reuse_despite_possible_tuple_match():
    l,p,c=fixture();e=p['entities'][-1];p['gaps']=[dict(gap_id='g',status='OPEN',anchor=e['anchor'])]
    e['anchor']=dict(layout_revision=None,word_indices=[],boxes=[],line_ids=[])
    v=assess(l,p,c);assert v['priority']=='REUSE_ROI' and v['possible_value_ids']==['old'] and not v['covered']
