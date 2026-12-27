import pytest
from core.pipeline.fingerprints import fingerprint
from core.workspace.global_parser_replay import frozen_input, delta, packed, unpack


def source_fixture():
    layout = {'page_no': 1, 'lines': [{'text': 'old evidence'}]}
    raw = {'extraction': {'source_sha256':'test'}, 'document': {'page_count':1,'full_text':'new evidence'},
           'layout': {'pages': [{'page_no':1,'lines':[{'text':'new evidence'}]}]}}
    original = {'source_digest':'test','pages':[{'page_record':{'page_no':1, 'source_digest':'test'},
                 'geometry':{'layout_revision':fingerprint(layout)},
                 'integration_context':{'spatial_context':layout}}]}
    return raw, original, layout


def test_frozen_canonical_layout_wins_and_fallback_uses_frozen_text():
    raw,original,layout=source_fixture()
    result=frozen_input(raw,original)
    assert result['layout']['pages']==[layout]
    assert result['document']['full_text']=='old evidence'
    assert raw['document']['full_text']=='new evidence'


def test_unbound_layout_is_rejected():
    raw,original,_=source_fixture();original['pages'][0]['integration_context']={}
    with pytest.raises(ValueError,match='frozen_layout_unbound'):
        frozen_input(raw,original)


def test_source_mismatch_is_rejected():
    raw,original,_=source_fixture();raw['extraction']['source_sha256']='other'
    with pytest.raises(ValueError,match='source_digest_mismatch'):
        frozen_input(raw,original)


def _page(events):
    return {'entities':[dict(id=k,type='event',anchor={},value={'event_time_hhmm':t,'event_kind':'E','date':'2024-01-01', 'event_ts':'2024-01-01T'+t+':00','pairing_status':'READY'}) for k,t in events], 'quality':{'functional_state':'READY'},'gaps':[]}


def test_event_delta_multiset_keeps_repeated_real_punches():
    before=_page([('a','07:00'),('b','07:00')]);after=_page([('a','07:00'),('b','08:00'),('c','08:00')]);d=delta(before,after)
    assert d['added_occurrences']==2 and d['removed_occurrences']==1
    assert d['added_ids']==['c'] and d['semantic_changed_ids']==['b']
    assert unpack(packed(d))==d
