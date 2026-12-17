import pytest
from core.workspace.store import Workspace, ManualDependencyError
from test_manual_period import setup


def fixture(tmp_path):
    root=tmp_path/'lot'
    original,_=setup(root,pages=2)
    ws=Workspace(tmp_path/'workspace.sqlite')
    ws.import_lot('lot',root)
    return ws,[p['page_ref'] for p in original['pages']]


def manual(ws,ref):
    return [s for s in ws.sources('lot') if s['ref']==ref and s['origin']=='manual']


def test_create_edit_delete_and_reset(tmp_path):
    ws,(ref,other)=fixture(tmp_path)
    original_ai=[s for s in ws.sources('lot') if s['origin']=='ai']
    original=ws.page('lot',ref)
    added=ws.edit_event('lot',ref,'CREATE',{'date':'2020-11-12','time':'06:13','direction':'E'},reason='PDF')
    source,=manual(ws,ref)
    entity=next(e for e in added['page']['entities'] if e['type']=='event' and e['value']['event_time_hhmm']=='06:13')
    updated=ws.edit_event('lot',ref,'UPDATE',{'time':'06:14'},entity['id'],'PDF correction',expected=added['revision'])
    new,=manual(ws,ref)
    assert new['id']!=source['id']
    assert new['payload']['revision_id']==source['payload']['revision_id']
    assert any(e['id']==entity['id'] and e['value']['event_time_hhmm']=='06:14' for e in updated['page']['entities'])
    with pytest.raises(ValueError,match='Workspace changed'):
        ws.delete_manual_sources('lot',ref,new['id'],expected=added['revision'])
    reverted=ws.delete_manual_sources('lot',ref,new['id'],expected=updated['revision'])
    assert not manual(ws,ref)
    assert reverted['page']==original['page']
    ws.set_page_state('lot',ref,'EMPTY_VALID')
    ws.set_page_state('lot',other,'EMPTY_VALID')
    ws.delete_manual_sources('lot',ref)
    assert not manual(ws,ref) and len(manual(ws,other))==1
    assert [s for s in ws.sources('lot') if s['origin']=='ai']==original_ai
    with pytest.raises(ValueError):
        ws.delete_manual_sources('lot',ref,original_ai[0]['id'])


def test_update_existing_manual_period(tmp_path):
    ws,(ref,_)=fixture(tmp_path)
    result=ws.set_period('lot',ref,'2020-11')
    source,=manual(ws,ref)
    changed=ws.edit_manual_source('lot',ref,source['id'],{'date':'2020-12'},expected=result['revision'])
    new,=manual(ws,ref)
    assert new['payload']['date']=='2020-12'
    assert changed['revision']>result['revision']
    assert ws.page('lot',ref)['period']==changed['period']


def test_dependency_blocks_delete_without_losing_source(tmp_path):
    ws,(ref,_)=fixture(tmp_path)
    created=ws.edit_event('lot',ref,'CREATE',{'date':'2020-11-12','time':'06:13','direction':'E'},reason='PDF')
    entity=next(e for e in created['page']['entities'] if e['type']=='event' and e['value']['event_time_hhmm']=='06:13')
    # Simulate a pre-existing chained correction from the old API.
    from core.pipeline.fingerprints import fingerprint
    from core.events.extraction.versioning import utc_now
    source,=manual(ws,ref)
    with ws.transaction(write=True) as db:
        item={**source['payload'],'action':'UPDATE','target_id':entity['id'],'expected_entity':fingerprint(entity),
              'changes':{'time':'06:14'},'accepted_at':utc_now(),'revision_id':'legacy-update'}
        ws._add_source(db,'lot',ref,'history','manual',item)
        doc=ws._doc(db,'lot',ref)
        ws._project(db,'lot',ws._compose(db,'lot',doc=doc))
    before=ws.sources('lot')
    with pytest.raises(ManualDependencyError):
        ws.delete_manual_sources('lot',ref,source['id'])
    assert ws.sources('lot')==before
    ws.delete_manual_sources('lot',ref)
    assert not manual(ws,ref)
