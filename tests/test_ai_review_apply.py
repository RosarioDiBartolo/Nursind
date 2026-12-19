"""Direct observations-to-effective behavior and downstream compatibility, offline."""
from copy import deepcopy
import csv
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import pytest

from core.integration.ai_review_apply import apply_lot, apply_review
from core.integration.ai_review_materialization import merge_ai_documents
from core.integration.ai_review_state import INPUT
from core.integration.review_package import prepare_package, package_manifest
from core.semantic.downstream import filter_effective, current_effective, current_filtered
from core.semantic.merge import merge_integrations
from core.semantic.publication import read_documents
from test_semantic_pipeline import publish, publish_parsed
from test_observations_v2 import context
from test_distributed_review import setup_lot


def event(time='07:30', direction='E', day=12, **extra):
    return dict(type='event', time=time, direction=direction, day=day, **extra)


def setup(root, rows, resolved=True, pages=1):
    publish(root, resolved=resolved, page_count=pages)
    publish_parsed(root)
    return dict(schema='nursind.observations.v2', source=dict(type='ai', model='test', run_id='trial'),
                pages=[dict(**context(root), status='ok', observations=rows)])


def load_events(root):
    return [e for d in read_documents(root, 'effective') for p in d['pages'] for e in p['entities'] if e['type']=='event']


def test_confirm_preserves_parser_adds_ai_filters_and_reuses_generation(tmp_path):
    payload=setup(tmp_path,[event(),event('18:00','U')],resolved=False)
    before=list(read_documents(tmp_path,'parsed'))
    info,report=apply_lot(tmp_path,payload)
    assert report['counts']=={'confirmed':1,'added':1}
    events=load_events(tmp_path)
    parser=next(e for e in events if e['value']['event_time_hhmm']=='07:30')
    added=next(e for e in events if e['value']['event_time_hhmm']=='18:00')
    assert parser['provenance']['origin']=='parser' and parser['ai_confirmations']
    assert added['provenance']['origin']=='ai_integration'
    assert added['ai_evidence']['date_method']=='parser_period_and_day'
    assert added['value']['event_ts']=='2020-11-12 18:00:00'
    assert not (tmp_path/'integration/history.json').exists()
    assert list(read_documents(tmp_path,'parsed'))==before
    assert apply_lot(tmp_path,payload)[0]==info
    assert merge_integrations(tmp_path)==info
    filter_effective(tmp_path)
    assert len(list(csv.DictReader((current_filtered(tmp_path)/'events.cleaned.csv').open())))==2
    changed=deepcopy(payload);changed['source']['run_id']='another'
    (tmp_path/INPUT).write_text(json.dumps(changed))
    with pytest.raises(ValueError,match='stale'):
        current_effective(tmp_path)


def test_ai_updates_same_time_direction_and_spatial_time_without_duplicate(tmp_path):
    payload=setup(tmp_path,[event(direction='U'),event('14:08','E',bbox=[.5,.1,.7,.125])])
    _,report=apply_lot(tmp_path,payload)
    assert report['counts']=={'updated':2}
    events=load_events(tmp_path)
    assert {(e['value']['event_time_hhmm'],e['value']['event_kind']) for e in events}=={('07:30','U'),('14:08','E')}
    changed=next(e for e in events if e['value']['event_time_hhmm']=='14:08')
    assert changed['base_value']['event_time_hhmm']=='14:00'
    assert changed['attribute_provenance']['time']['ai_evidence']['source']['model']=='test'


def test_ai_period_overrides_parser_period_and_midnight_keeps_document_date(tmp_path):
    payload=setup(tmp_path,[dict(type='period',value='2024-02'),event(),event('24:00','U',29)])
    _,report=apply_lot(tmp_path,payload)
    assert report['counts']=={'updated':1,'added':1}
    events=load_events(tmp_path)
    midnight=next(e for e in events if e['value']['event_time_hhmm']=='24:00')
    assert midnight['value']['date']=='2024-02-29'
    assert midnight['value']['event_ts']=='2024-03-01 00:00:00'
    assert midnight['ai_evidence']['date_method']=='ai_period_and_day'


def test_duplicate_readings_share_one_effective_event(tmp_path):
    payload = setup(tmp_path, [event(), event(), event('18:00','U'), event('18:00','U')])
    _, report = apply_lot(tmp_path, payload)
    assert report['counts'] == {'confirmed':3, 'added':1}
    decisions = report['decisions']
    assert decisions[0]['entity_id'] == decisions[1]['entity_id']
    assert decisions[2]['entity_id'] == decisions[3]['entity_id']
    assert sum(e['value']['event_time_hhmm']=='18:00' for e in load_events(tmp_path)) == 1


def test_competing_claims_preserve_complete_ai_punches(tmp_path):
    rows = [event('07:31','E',bbox=[.2,.1,.4,.125]),
            event('07:32','E',bbox=[.2,.1,.4,.125])]
    payload = setup(tmp_path, rows)
    _, report = apply_lot(tmp_path, payload)
    assert report['counts'] == {'added':2}
    assert all(d['reason']=='non_unique_association_added' for d in report['decisions'])
    clocks = {e['value']['event_time_hhmm'] for e in load_events(tmp_path)}
    assert {'07:30','07:31','07:32'} <= clocks


@pytest.mark.parametrize('reverse', [False, True])
def test_exact_punch_is_reserved_before_direction_correction(tmp_path, reverse):
    rows = [event(direction='U'), event()]
    payload = setup(tmp_path, list(reversed(rows)) if reverse else rows)
    _, report = apply_lot(tmp_path, payload)
    assert report['counts'] == {'added':1, 'confirmed':1}
    assert {e['value']['event_kind'] for e in load_events(tmp_path)
            if e['value']['event_time_hhmm']=='07:30'} == {'E','U'}


def test_missing_day_remains_unresolved_but_partial_page_preserves_valid_events(tmp_path):
    payload = setup(tmp_path, [event('08:00','E',None), event('18:00','U')])
    payload['pages'][0]['status'] = 'truncated'
    _, report = apply_lot(tmp_path, payload)
    assert report['counts'] == {'skipped':1, 'unresolved':1, 'added':1}
    assert any(e['value']['event_time_hhmm']=='18:00' for e in load_events(tmp_path))
    assert not any(e['value']['event_time_hhmm']=='08:00' for e in load_events(tmp_path))


def test_manual_event_and_exclusion_are_not_overwritten(tmp_path):
    payload=setup(tmp_path,[event(direction='U')])
    documents=list(read_documents(tmp_path,'parsed'))
    target=next(e for e in documents[0]['pages'][0]['entities'] if e['type']=='event')
    target['provenance']['origin']='manual_integration'
    result,report=merge_ai_documents(documents,payload)
    assert report['counts']=={'protected':1}
    assert result[0]['pages'][0]['entities']==documents[0]['pages'][0]['entities']
    payload['pages'][0]['observations']=[event()]
    exact, report = merge_ai_documents(documents,payload)
    assert report['counts']=={'confirmed':1}
    confirmed = next(e for e in exact[0]['pages'][0]['entities'] if e['id']==target['id'])
    assert confirmed['value']==target['value'] and confirmed['provenance']==target['provenance']
    assert confirmed['ai_confirmations']
    target['excluded']=True
    assert merge_ai_documents(documents,payload)[1]['counts']=={'protected':1}


@pytest.mark.parametrize('existing_direction', ['U', 'E'])
def test_cross_page_equivalent_punches_preserve_documentary_evidence(tmp_path, existing_direction):
    payload=setup(tmp_path,[event('14:00','U')],resolved=False,pages=2)
    documents=list(read_documents(tmp_path,'parsed'))
    second=documents[0]['pages'][1]
    e=next(e for e in second['entities'] if e['type']=='event')
    e['value'].update(event_time_hhmm='14:00',event_kind=existing_direction,event_ts='2020-11-12 14:00:00')
    result,report=merge_ai_documents(documents,payload)
    assert report['counts']=={'added':1}
    directions = [e['value']['event_kind'] for d in result for p in d['pages'] for e in p['entities']
                  if e['type']=='event' and e['value'].get('event_ts')=='2020-11-12 14:00:00']
    assert sorted(directions) == sorted([existing_direction, 'U'])


def test_invalid_revision_rolls_back_input_and_preserves_previous_publication(tmp_path):
    payload=setup(tmp_path,[event()])
    before=apply_lot(tmp_path,payload)[0]
    bad=deepcopy(payload);bad['pages'][0]['revision']='obsolete'
    with pytest.raises(ValueError,match='obsolete'):
        apply_lot(tmp_path,bad)
    assert json.loads((tmp_path/INPUT).read_text())==payload
    assert current_effective(tmp_path)==before
    smaller=deepcopy(payload);smaller['pages']=[]
    with pytest.raises(ValueError,match='perderebbe'):
        apply_lot(tmp_path,smaller)
    assert current_effective(tmp_path)==before


@pytest.mark.parametrize('mode',[[],['--verbose'],['--json']])
def test_cli_trial_publishes_isolated_effective_with_inference_and_concise_output(tmp_path,monkeypatch,mode):
    monkeypatch.setattr(tempfile,'tempdir',str(tmp_path))
    run=tmp_path/'source';root,_=setup_lot(run,'LOT')
    from conftest import declare_lot
    declare_lot(run, 'LOT', 'synthetic')
    package=tmp_path/'review.zip';prepare_package(run,package)
    primary=package_manifest(package)['pages'][0]
    p={k:primary[k] for k in ('page_ref','revision','source_digest')}
    p.update(status='ok',observations=[event(direction=None),event('14:00',None)])
    payload=dict(schema='nursind.observations.v2',source=dict(type='ai',model='test'),pages=[p])
    response=tmp_path/'observations.json';response.write_text(json.dumps(payload))
    output=tmp_path/'trial'
    cli=Path(__file__).resolve().parents[1]/'src/scripts/review.py'
    result=subprocess.run([sys.executable,str(cli),'apply',str(response),'--run',str(run),
        '--package',str(package),'--out-run',str(output),*mode],capture_output=True,text=True,
        env={**os.environ,'TEMP':str(tmp_path),'TMP':str(tmp_path)})
    assert result.returncode==0,result.stderr
    assert 'INFO' in result.stderr
    if '--json' in mode:
        assert json.loads(result.stdout)['counts']=={'confirmed':1,'added':1}
    else:
        assert len(result.stdout.splitlines())==1 and 'apply | stato=success' in result.stdout
    trial=output/'LOT/artifacts'
    from core.config import load_lot_config
    config=load_lot_config(trial.parent)
    assert config.base_output_dir == trial.resolve()
    assert config.drive_root_id == 'synthetic'
    assert not (trial.parent/'pipeline.json').exists()
    assert not (root/'effective').exists() and not (root/INPUT).exists()
    assert not (root/'integration/history.json').exists()
    added=next(e for e in load_events(trial) if e['value']['event_time_hhmm']=='14:00')
    assert added['ai_evidence']['direction_method']['method']=='page_alternation'
    assert apply_review(run,package,response,out_run=output)['status']=='success'
    filter_effective(trial)


def test_missing_period_recovered_in_actual_merge_without_changing_original(tmp_path):
    from core.semantic.event_coverage import page_coverage
    payload = setup(tmp_path, [event('18:00', 'U')], resolved=False)
    documents = list(read_documents(tmp_path, 'parsed'))
    page = documents[0]['pages'][0]
    page['entities'] = [e for e in page['entities'] if e['type'] != 'period']
    page['integration_context']['period_evidence'] = dict(year=2020, month=11, source='header',
                                                          anchors=[dict(text='Mese di novembre 2020')])
    original = deepcopy(documents)
    result, report = merge_ai_documents(documents, payload)
    assert report['counts'] == {'added': 1}
    effective = result[0]['pages'][0]
    assert effective['ai_review']['date_resolutions']['1']['date'] == '2020-11-12'
    assert page_coverage(effective, report['decisions'])['represented'] == 1
    assert documents == original


def test_adjacent_movement_date_is_materialized_and_counted(tmp_path):
    from core.semantic.event_coverage import page_coverage
    payload = setup(tmp_path, [
        event('08:00','E',None,date='2020-11-12',bbox=[.3,.4,.4,.41]),
        event('20:06','U',None,bbox=[.3,.5,.4,.51]),
        event('07:30','E',None,date='2020-11-13',bbox=[.3,.6,.4,.61]),
    ], resolved=False)
    documents = list(read_documents(tmp_path,'parsed'))
    page = documents[0]['pages'][0]
    page['page_record']['parser_id'] = 'movement_list'
    page['geometry']['rotation_ccw'] = 0
    page['integration_context']['spatial_context'] = {}
    before, original_payload = deepcopy(documents), deepcopy(payload)
    result, report = merge_ai_documents(documents,payload)
    effective = result[0]['pages'][0]
    decision = next(d for d in report['decisions'] if d.get('input_index') == 2)
    assert decision['action'] == 'added'
    assert decision['date_method'] == 'adjacent_movements'
    assert decision['resolved_date'] == '2020-11-12'
    assert decision['date_proof']['previous']['input_index'] == 1
    entity = next(e for e in effective['entities'] if e['id'] == decision['entity_id'])
    assert entity['value']['event_ts'] == '2020-11-12 20:06:00'
    assert entity['ai_evidence']['date_proof'] == decision['date_proof']
    assert page_coverage(effective, report['decisions'])['not_recovered'] == 0
    assert effective['ai_review']['observations'][1].get('date') is None
    assert documents == before and payload == original_payload
