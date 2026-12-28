from copy import deepcopy

from core.semantic.convert import build_page
from core.semantic.publication import read_documents
from core.workspace.attendance_materialization import materialize_period
from test_attendance_period_evidence import sample
from test_semantic_pipeline import publish, publish_parsed


def case(tmp_path):
    publish(tmp_path,has_period=False)
    publish_parsed(tmp_path)
    original=next(read_documents(tmp_path,'parsed'))['pages'][0]
    view=deepcopy(original['integration_context'])
    source=sample()['integration_context']
    layout=source['spatial_context']
    rows={key:dict(value,line_id=key) for key,value in source['row_dates'].items()}
    view.update(period=None,spatial_context=layout,row_dates=rows,protected_events=[])
    view['targets']={'period:page':dict(kind='period')}
    for key in rows:
        line=next(l for l in layout['lines'] if l['line_id']==key)
        day=rows[key]['day']
        token=layout['words'][line['word_indices'][-1]]['text']
        view['targets']['date:'+key]=dict(kind='date',line=key,evidence=dict(line_id=key,word_indices=line['word_indices'][:2],day=day))
        view['targets']['event:'+key]=dict(kind='event',line=key,evidence=dict(line_id=key,word_indices=line['word_indices'][-1:],day=day,time=token[1:],direction=token[0]))
    page=build_page(original['page_record'],dict(rows=list(rows.values()),row_dates=list(rows.values())),[],layout,{},view)
    page['integration_context']=view
    return page


def test_additive_materialization_keeps_bad_row_open_and_input_immutable(tmp_path):
    page=case(tmp_path)
    before=deepcopy(page)
    result=materialize_period(page)
    assert result['status']=='CANDIDATE',result['reason']
    assert result['added']==3 and result['removed']==result['duplicates']==0
    assert page==before
    assert any(g['status']=='OPEN' and g.get('integration_target')=='event:p1_l7' for g in result['candidate']['gaps'])
    assert {g['type'] for g in result['candidate']['gaps'] if g['status']=='RESOLVED'}>={'unresolved_period','unresolved_date','unresolved_event'}
    assert materialize_period(result['candidate'])['added']==0


def test_conflicting_existing_period_does_not_change_effective(tmp_path):
    page=case(tmp_path)
    page['integration_context']['period']='2024-02'
    result=materialize_period(page)
    assert result['status']=='HOLD' and result['reason']=='existing_period_conflict'
    assert result['candidate']==page
