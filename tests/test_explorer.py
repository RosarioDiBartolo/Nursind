"""Read-only Explorer contracts."""
import io
import json
from unittest.mock import Mock

import pytest

from test_inspector_refresh import server
from test_semantic_pipeline import publish
from core.semantic.parsing import publish_parsed
from core.semantic.merge import merge_integrations
from core.explorer.review import ReviewIndex, resolve
from core.explorer.storage import DocumentCache


def test_explorer_http_and_refresh(tmp_path):
    catalog = server.Catalog(tmp_path)
    root = tmp_path/'lot'
    publish(root)
    parsed = publish_parsed(root)
    effective = merge_integrations(root)
    catalog.last_scan -= 31
    assert catalog.list_lots() == ["lot"]
    assert catalog.locks['lot'] is not catalog.locks['other']
    handler = server.make_handler(catalog)

    def get(query):
        sock = Mock()
        sock.makefile.return_value = io.BytesIO(
            f'GET /api/explorer?lot=lot&{query} HTTP/1.0\r\n\r\n'.encode())
        handler(sock, ('127.0.0.1', 42), Mock())
        response = b''.join(call.args[0] for call in sock.sendall.call_args_list)
        head, body = response.split(b'\r\n\r\n',1)
        return int(head.split()[1]), body

    for stage, info in [('parsed',parsed), ('effective',effective)]:
        code, body = get('stage='+stage)
        assert code == 200
        assert json.loads(body)['generation'] == info['generation']
        code, body = get('stage='+stage+'&doc=card.json&page=1')
        assert code == 200
        assert 'preview_closed' not in json.loads(body)
        assert json.loads(body)['semantic'][stage]['generation'] == info['generation']
    assert get('stage=effective&generation=..')[0] == 409
    assert get('stage=effective&doc=card.json&page=900')[0] == 404
    assert get('stage=unknown')[0] == 409
    before = catalog.revision('lot')
    path = root/'integration/ai-observations.json'
    path.parent.mkdir(exist_ok=True)
    path.write_text('{}')
    assert before != catalog.revision('lot')
    assert get('stage=effective')[0] == 409
    code, body = get('stage=effective&doc=card.json&page=1&generation='+effective['generation'])
    assert code == 200
    assert json.loads(body)['semantic']['parsed'] is None


def test_review_queue_and_filters(tmp_path):
    info = dict(generation='a'*64)
    folder = tmp_path/'effective/generations'/info['generation']
    folder.mkdir(parents=True)
    (folder/'pages.csv').write_text(
        'page_ref,source_doc_json,page_no,source_employee,events_extracted,quality_state\n'
        'a,x.json,1,AA,0,PARTIAL\nb,x.json,2,AA,2,COMPLETE\nc,y.json,1,BB,0,PARTIAL\n')
    (folder/'gap_report.jsonl').write_text('{"page_ref":"a","status":"RESOLVED"}\n')
    decisions = [dict(page_ref=ref,action=kind) for ref,kind in
                 [('a','ambiguous'),('a','ambiguous'),('b','protected'),('c','unresolved')]]
    (folder/'merge_report.json').write_text(json.dumps(dict(ai_review=dict(decisions=decisions))))
    index = ReviewIndex(tmp_path, 'effective', info)
    query = dict(view='to-review', source='review')
    result = index.query(dict(query, limit='1', focus='x.json', number='1'))
    assert result['total'] == 2 and result['rows'][0]['count'] == 2
    assert result['next']['ref'] == 'c'
    assert index.query(dict(query, source='ai'))['total'] == 3
    assert index.query(dict(query, source='gap'))['total'] == 0
    assert index.query(dict(query, zero='1', employee='aa', min='2'))['total'] == 1
    assert index.query(dict(query, kind='unresolved', name='x'))['total'] == 0
    with pytest.raises(ValueError):
        resolve(tmp_path, 'effective', 'b'*64, {'effective':None})


def test_document_cache_invalidates_and_evicts(tmp_path):
    cache = DocumentCache(budget=10)
    path = tmp_path/'a.json'
    path.write_text('{"a":1}')
    first = cache.layout(path)
    assert cache.layout(path) is first
    path.write_text('{"a":22}')
    assert cache.layout(path)['a'] == 22
    assert cache.size == 8 and len(cache.entries) == 1


def test_display_priorities_do_not_edit_published_gaps():
    from copy import deepcopy
    from core.explorer.priorities import annotate
    def gap(ident, **kw):
        raw = dict(gap_id=ident, integration_target=ident, reason='missing_event',
                   type='unresolved_event', status='OPEN', **kw)
        return dict(id=ident, kind='semantic_gap', detail=raw)

    items = [gap('a', depends_on=['b']), gap('b'), gap('c'), gap('d', reviewable=False)]
    items[1]['detail']['type'] = 'unresolved_date'
    original = deepcopy(items)
    annotate(items, {'a': {'evidence': {'text':'ora 14:07'}}})
    assert [i['priority'] for i in items] == ['high','high','low','info']
    assert [i['detail'] for i in items] == [i['detail'] for i in original]


def test_review_queue_matches_delivery_for_ai_residual(tmp_path):
    from core.integration.ai_review_apply import apply_lot
    from core.semantic.publication import published_summary
    from test_ai_review_apply import event, setup
    payload = setup(tmp_path, [event('18:00', 'U', day=None)], resolved=False)
    info, _ = apply_lot(tmp_path, payload)
    result = ReviewIndex(tmp_path, 'effective', info).query(dict(view='to-review', source='review'))
    summary = published_summary(tmp_path, info)
    assert result['total'] == summary['delivery']['pages'] == 1
    assert result['rows'][0]['issues'] == [dict(source='review', kind='missing_day', count=1)]
    assert result['rows'][0]['event_coverage']['not_recovered'] == 1


def test_detail_returns_only_delivery_evidence(tmp_path):
    from core.integration.ai_review_apply import apply_lot
    from core.semantic.publication import published_summary
    from test_ai_review_apply import event, setup

    root = tmp_path / 'lot'
    payload = setup(root, [event(), event('18:00', 'U', day=None,
                                          bbox=[.5,.1,.7,.125])], resolved=False)
    info, _ = apply_lot(root, payload)
    catalog = server.Catalog(tmp_path)
    detail = catalog.explore(dict(lot='lot', stage='effective', doc='card.json', page='1'),
                             catalog.revision('lot'))
    selection = detail['delivery_selection']
    assert selection['gap_ids'] == []
    assert selection['page_issues'] == {}
    assert selection['unrecovered'][0]['priority'] == 'critical'
    assert next(d for d in detail['decisions'] if d.get('input_index') == 2)['priority'] == 'critical'
    assert next(d for d in detail['decisions'] if d.get('input_index') == 1)['priority'] is None
    assert [(i['input_index'], i['reason']) for i in selection['unrecovered']] == [(2, 'missing_day')]
    assert detail['semantic']['effective']['event_coverage']['not_recovered'] == 1
    assert published_summary(root, info)['delivery']['gaps'] == 1


def test_reviewed_parser_critical_is_demoted_without_closing_gap():
    from core.semantic.gap_diagnostics import classify_gaps
    from core.semantic.delivery_gaps import page_selection
    page = dict(page_ref='p', page_record={}, entities=[],
                integration_context={'targets':{'t':{'evidence':{
                    'date':'2024-01-01','time':'10:00','direction':'E'}}}},
                gaps=[dict(gap_id='g', type='unresolved_event', status='OPEN',
                           integration_target='t')])
    assert classify_gaps(page)['g'][1] == 'critical'
    assert page_selection(page, classify_gaps(page))['gap_ids'] == ['g']
    for status, level in [('ok','medium'),('partial','high')]:
        reviewed = dict(page, ai_review={'status':status,'observations':[]})
        gaps = classify_gaps(reviewed)
        assert gaps['g'] == ('MISSING_EVENT',level,None)
        assert not page_selection(reviewed, gaps)['gap_ids']
        assert reviewed['gaps'][0]['status'] == 'OPEN'
    assert classify_gaps(page, reviewed={'p'})['g'][1] == 'medium'
    assert classify_gaps(page, reviewed=set())['g'][1] == 'critical'


def test_full_punch_label_and_calendar_are_available_in_both_layers(tmp_path):
    from core.integration.ai_review_apply import apply_lot
    from test_ai_review_apply import event, setup
    root = tmp_path / 'lot'
    payload = setup(root, [event(), event('18:00', 'U')])
    apply_lot(root, payload)
    catalog = server.Catalog(tmp_path)
    data = catalog.explore(dict(lot='lot', stage='effective', doc='card.json', page='1'),
                           catalog.revision('lot'))
    for stage in ('parsed', 'effective'):
        layer = data['semantic'][stage]
        assert layer['calendar'] == [dict(period='2020-11', sources=['parser'] if stage=='parsed' else
                    ['ai_integration','parser'], explicit=True)]
        assert any(i['display_label']=='12/11/2020 · 07:30 · Entrata (E)'
                   for i in layer['items'] if i['kind']=='semantic_event')
    assert any(i['display_label']=='12/11/2020 · 18:00 · Uscita (U)'
               for i in data['semantic']['effective']['items'])


def test_punch_display_preserves_documentary_date_at_24_and_missing_dates():
    from core.semantic.inspection import punch_display_label
    entity = dict(value=dict(event_ts='2020-12-01 00:00:00', event_time_hhmm='24:00',
                             event_kind='U'), anchor={})
    assert punch_display_label(entity) == '30/11/2020 · 24:00 · Uscita (U)'
    entity['value']['event_ts'] = None
    assert punch_display_label(entity) is None


def test_calendar_does_not_collapse_multiple_months(tmp_path):
    from core.semantic.page_calendar import page_calendar
    from test_semantic_pipeline import publish, publish_parsed
    from core.semantic.publication import read_documents
    publish(tmp_path)
    publish_parsed(tmp_path)
    page = next(read_documents(tmp_path,'parsed'))['pages'][0]
    page['ai_review'] = dict(observations=[dict(type='period', value='2020-12')])
    assert page_calendar(page) == [
        dict(period='2020-11', sources=['parser'], explicit=True),
        dict(period='2020-12', sources=['ai_integration'], explicit=True)]
