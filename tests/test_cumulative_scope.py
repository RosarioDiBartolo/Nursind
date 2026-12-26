from copy import deepcopy
import pytest
from core.pipeline.fingerprints import fingerprint
from core.workspace import scoped_parser as s
from core.semantic.parser_compatibility import plan_document
from test_parser_compatibility import fixture,run


def test_cumulative_scope_append_preserves_old_receipt_and_blocks_same_page():
    old=dict(parse=['doc#p1'],reuse=['doc#p2'],digest='a'*64,run=run('a'))
    scope=dict(documents={'doc':deepcopy(old)})
    new=dict(parse=['doc#p2'],reuse=['doc#p1'],previous_digest=old['digest'],digest='b'*64,run=run('b'))
    s.append_scope(scope,'doc',new);head=scope['documents']['doc']
    assert head['previous_scope']==old and list(s.scope_history(head))==[head,old]
    assert set(s.scoped_page_proofs({'scoped_parser':scope},'doc'))=={'doc#p1','doc#p2'}
    with pytest.raises(ValueError,match='already'):s.append_scope(scope,'doc',dict(new,parse=['doc#p1'],previous_digest=head['digest']))
    corrupt=deepcopy(head);corrupt['previous_scope']['digest']='c'*64
    with pytest.raises(ValueError):list(s.scope_history(corrupt))


def test_scoped_plan_retains_exact_historical_page_only(tmp_path):
    a=fixture(tmp_path);doc=a['doc'];old=a['manifest'];key=doc['document_id'];old['parser_revision']='base'
    historical=run('c');doc['pages'][0]['page_record']['parser_run']=historical
    changed=fingerprint(doc)
    request=dict(documents={key:dict(previous_digest=old['document_hashes'][key],candidate_digest=changed,input_fingerprint='input',parse=[doc['pages'][0]['page_ref']],reuse=[p['page_ref'] for p in doc['pages'][1:]])},run=historical,patch=a['patch'])
    a['manifest']=s._scope_manifest(old,request,{key:changed})
    a['patch']['selector']='d11_lecco_continuation_short_date_extra_o_weekday_grid.v1'
    page=doc['pages'][0];ref=page['page_ref'];a['patch']['hold']=dict(generation=a['manifest']['generation'],workspace_revision=2,expected_ready_added=0,pages={ref:dict(layout_revision=page['diagnostics']['layout_revision'],page_digest=fingerprint(page),reason='effective_identity_not_migrated')})
    result=plan_document(**a,allow_mixed_hold=True)
    assert result['reason']=='declared_patch' and result['hold']==[ref] and ref not in result['parse']+result['reuse']
    a['patch']['hold']['pages'][ref]['page_digest']='f'*64
    assert plan_document(**a,allow_mixed_hold=True)['mode']=='blocked'
    a['patch']['hold']['pages']={}
    assert plan_document(**a,allow_mixed_hold=True)['mode']=='blocked'

def test_user_parse_entry_does_not_fall_back_to_legacy_when_index_missing(tmp_path,monkeypatch):
    from types import SimpleNamespace
    from core.semantic import parse_runtime
    from core.semantic.pipeline import run_parse
    import json
    pointer=tmp_path/'parsed/run_manifest.json';pointer.parent.mkdir();pointer.write_text(json.dumps({'scoped_parser':{'documents':{'x':{}}}}))
    monkeypatch.setattr(parse_runtime,'_legacy_parse',lambda *a,**k:pytest.fail('must not fall back'))
    config=SimpleNamespace(paths=SimpleNamespace(pipeline_root=tmp_path))
    with pytest.raises(ValueError,match='explicit protected scoped'):run_parse(config,False)
