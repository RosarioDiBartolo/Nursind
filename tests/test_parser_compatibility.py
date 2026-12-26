import json
from core.pipeline.fingerprints import fingerprint
from core.events.extraction.versioning import document_fingerprint
from core.semantic.parser_compatibility import choose_patch, plan_document, CompatibilityPreviousDocument


def run(code):
    descriptor = dict(parser_version='fixture',code_fingerprint=code*64,calendar_year=2026,engines={})
    config = {'max_unmatched_examples_per_file':5}
    return dict(descriptor,config=config,parser_fingerprint=fingerprint([descriptor,config]),run_id=code,status='complete')


def fixture(tmp_path):
    key='doc.json'; row={'doc_json': key, 'file_id':'example'}
    old,new=run('a'),run('b')
    patch={'schema':'nursind.parser_patch.v1','id':'example','from':old['parser_fingerprint'],
           'to':new['parser_fingerprint'],'selector':'d8.5_card_marker_zero.v1','scope':'page'}
    layouts=[]; pages=[]
    for n,text in enumerate(('07:06','07:060','14:34'),1):
        layout={'page_no':n,'width':100,'height':100,'words':[dict(text=text,x0=1,y0=1,x1=30,y1=10)],
                'lines':[dict(text=text)]}; layouts.append(layout)
        pages.append({'page_ref':f'{key}#p{n}', 'page_record':{'page_no':n,'parser_run':dict(old),
                      'quality_state':'COMPLETE','review_required':False,'decision':'parsed'},
                      'quality':{'documentary_state':'COMPLETE'},'diagnostics':{'layout_revision':fingerprint(layout)},
                      'integration_context':{'protected_events':[]},'entities':[]})
    payload={'layout':{'pages':layouts},'document':{'page_count':3,'full_text':'fixture'}}
    doc={'document_id':key,'pages':pages}
    old['document_fingerprints']={key:document_fingerprint(row,payload,str(tmp_path))}
    manifest={'storage':'sqlite','generation':'fixture','parser':old,'document_hashes':{key:fingerprint(doc)}}
    return dict(patch=patch,prior=old,current=new,manifest=manifest,doc=doc,payload=payload,row=row,input_dir=str(tmp_path))


def test_exact_patch_page_plan_keeps_original_provenance_and_targets_complete(tmp_path):
    args=fixture(tmp_path); plan=plan_document(**args)
    assert plan['mode']=='partial'
    assert plan['reuse']==['doc.json#p1','doc.json#p3'] and plan['parse']==['doc.json#p2']
    assert plan_document(**args)==plan  # repeatable resume
    assert plan['audit'][0]['origin_parser_fingerprint']==args['prior']['parser_fingerprint']
    assert plan['audit'][0]['target_parser_fingerprint']==args['current']['parser_fingerprint']
    assert CompatibilityPreviousDocument(args['doc'],plan).doc['pages'][0]['page_record']['parser_run']['run_id']=='a'
    args['patch']['scope']='document'; assert plan_document(**args)['reuse']==[]


def test_conflicts_unknown_or_invalid_transition_fall_back(tmp_path):
    args=fixture(tmp_path); p=args['patch']; old,new=args['prior'],args['current']
    assert choose_patch([p,p],old,new)[0] is None
    args['patch']=dict(p,selector='unknown'); assert plan_document(**args)['mode']=='full'
    args['patch']=p; args['current']['calendar_year']=2027; assert plan_document(**args)['mode']=='full'


def test_input_origin_layout_and_manifest_changes_fail_closed(tmp_path):
    for kind in ('input','origin','layout','manifest'):
        args=fixture(tmp_path)
        if kind=='input': args['payload']['document']['full_text']='changed'
        elif kind=='origin': args['doc']['pages'][0]['page_record']['parser_run']=run('c')
        elif kind=='layout': args['doc']['pages'][0]['diagnostics']['layout_revision']='bad'
        else: args['manifest']['document_hashes']['doc.json']='bad'
        if kind in ('origin','layout'): args['manifest']['document_hashes']['doc.json']=fingerprint(args['doc'])
        assert plan_document(**args)['reuse']==[]


def test_cli_dry_run_does_not_modify_bundle(tmp_path):
    import subprocess,sys
    from pathlib import Path
    bundle=tmp_path/'bundle.json'; bundle.write_text(json.dumps(fixture(tmp_path)),encoding='utf-8')
    before=bundle.read_bytes()
    root=Path(__file__).resolve().parents[1]
    result=subprocess.run([sys.executable,str(root/'src/scripts/parser_compatibility.py'),str(bundle)],
                          capture_output=True,text=True,check=True)
    assert json.loads(result.stdout)['parse']==['doc.json#p2']
    assert bundle.read_bytes()==before


def test_uncertain_ocr_impact_is_broader_than_recognized_clocks():
    from core.semantic.parser_compatibility import SELECTORS
    selector=SELECTORS['d11_uncertain_ocr_tokens.v1']
    def layout(text,confidence):
        return {'width':100,'height':100,'words':[{'text':text,'confidence':confidence,'x0':2,'y0':2,'x1':10,'y1':10}], 'lines':[{'text':text}]}
    assert selector(layout('|el955',92))
    assert selector(layout('other',45))
    assert selector(layout('E07:30',64))
    assert not selector(layout('E07:30',98))
    assert not selector(layout('native',None))
    assert selector({})


def test_explicit_hold_is_not_a_compatibility_claim_and_cannot_fallback(tmp_path):
    args = fixture(tmp_path)
    page = args['doc']['pages'][1]
    page['quality']['documentary_state'] = 'AMBIGUOUS'
    args['manifest']['document_hashes']['doc.json'] = fingerprint(args['doc'])
    ref = page['page_ref']
    args['patch']['selector'] = 'd11_lecco_delimited_punches.v1'
    args['patch']['hold'] = dict(generation='fixture', workspace_revision=17, expected_ready_added=0,
        pages={ref: dict(layout_revision=page['diagnostics']['layout_revision'], page_digest=fingerprint(page),
                         reason='effective_identity_not_migrated')})
    plan = plan_document(**args)
    assert plan['hold'] == [ref]
    assert ref not in plan['parse'] + plan['reuse']
    verdict = next(i for i in plan['audit'] if i['page_ref'] == ref)
    assert verdict['decision'] == 'hold' and verdict['origin_run_id'] == 'a'
    assert CompatibilityPreviousDocument(args['doc'],plan).doc['pages']
    args['patch']['hold']['pages'][ref]['page_digest'] = '0'*64
    blocked = plan_document(**args)
    assert blocked['mode']=='blocked' and blocked['parse']==blocked['reuse']==[]
    args['patch']['hold']['generation'] = 'other'
    assert plan_document(**args)['reason']=='hold_unverified:hold_generation_changed'


def test_protected_promotion_rejects_identity_and_source_changes():
    import pytest
    from core.workspace.parsed import _check_hold_result
    before = ({('p','e'): ('2024-01-03 14:31','E','14:31')},{('source',)})
    valid = ({**before[0], ('p','f'): ('2024-01-03 14:34','U','14:34')}, before[1])
    hold = {'expected_ready_added':1}
    _check_hold_result(before,valid,hold)
    for after in [
        ({('p','changed'): before[0][('p','e')], ('p','f'): valid[0][('p','f')]}, before[1]),
        ({**valid[0],('p','e'):('2024-01-03 14:32','E','14:32')}, before[1]),
        (valid[0],set()), (before[0],before[1]),
    ]:
        with pytest.raises(ValueError,match='sealed sources or Effective delivery identities'):
            _check_hold_result(before, after, hold)
