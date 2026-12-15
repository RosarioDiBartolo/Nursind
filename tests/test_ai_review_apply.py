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


@pytest.mark.parametrize('rows',[
    [event(),event()],
    [event('07:31','E',bbox=[.2,.1,.4,.125]),event('07:32','E',bbox=[.2,.1,.4,.125])],
])
def test_duplicate_readings_and_multiple_claims_do_not_change_parser(tmp_path,rows):
    payload=setup(tmp_path,rows)
    before=[e for d in read_documents(tmp_path,'parsed') for p in d['pages'] for e in p['entities'] if e['type']=='event']
    _,report=apply_lot(tmp_path,payload)
    assert report['counts']=={'ambiguous':2}
    assert load_events(tmp_path)==before


def test_missing_day_and_incomplete_page_do_not_produce_effective_additions(tmp_path):
    payload=setup(tmp_path,[event('08:00','E',None)])
    _,report=apply_lot(tmp_path,payload)
    assert report['counts']=={'unresolved':1}
    payload['pages'][0]['status']='truncated'
    _,report=apply_lot(tmp_path,payload)
    assert report['counts']=={'skipped':1}
    assert len(load_events(tmp_path))==2


def test_manual_event_and_exclusion_are_not_overwritten(tmp_path):
    payload=setup(tmp_path,[event(direction='U')])
    documents=list(read_documents(tmp_path,'parsed'))
    target=next(e for e in documents[0]['pages'][0]['entities'] if e['type']=='event')
    target['provenance']['origin']='manual_integration'
    result,report=merge_ai_documents(documents,payload)
    assert report['counts']=={'protected':1}
    assert result[0]['pages'][0]['entities']==documents[0]['pages'][0]['entities']
    target['excluded']=True
    payload['pages'][0]['observations']=[event()]
    assert merge_ai_documents(documents,payload)[1]['counts']=={'protected':1}


@pytest.mark.parametrize('existing_direction, expected', [('U', 'global_conflict'), ('E', 'added')])
def test_cross_page_collision_respects_direction(tmp_path, existing_direction, expected):
    payload=setup(tmp_path,[event('14:00','U')],resolved=False,pages=2)
    documents=list(read_documents(tmp_path,'parsed'))
    second=documents[0]['pages'][1]
    e=next(e for e in second['entities'] if e['type']=='event')
    e['value'].update(event_time_hhmm='14:00',event_kind=existing_direction,event_ts='2020-11-12 14:00:00')
    result,report=merge_ai_documents(documents,payload)
    assert report['counts']=={expected:1}
    directions = [e['value']['event_kind'] for d in result for p in d['pages'] for e in p['entities']
                  if e['type']=='event' and e['value'].get('event_ts')=='2020-11-12 14:00:00']
    assert sorted(directions) == (['U'] if existing_direction == 'U' else ['E', 'U'])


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
    (root.parent/'pipeline.json').write_text(json.dumps(dict(
        pipeline=dict(base_output_dir='artifacts'), drive=dict(root_id='synthetic'))))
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
    config=json.loads((trial.parent/'pipeline.json').read_text())
    assert Path(config['pipeline']['base_output_dir']) == trial.resolve()
    assert not (root/'effective').exists() and not (root/INPUT).exists()
    assert not (root/'integration/history.json').exists()
    added=next(e for e in load_events(trial) if e['value']['event_time_hhmm']=='14:00')
    assert added['ai_evidence']['direction_method']['method']=='page_alternation'
    assert apply_review(run,package,response,out_run=output)['status']=='success'
    filter_effective(trial)
