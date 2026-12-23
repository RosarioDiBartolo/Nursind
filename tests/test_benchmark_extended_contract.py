"""Offline pilot contract checks, including original coordinates and safe resume."""
import json

import pytest

from core.integration.benchmark_extended_contract import CONTRACT, select_pilot_pages
from core.integration.openai_benchmark import decode_response, run_benchmark
from test_openai_benchmark import Client, page


def extended_response(**changes):
    payload = dict(page_type='attendance', period='2023-01', observations=[
        dict(type='event', time='24:00', day=3, direction=None, date=None,
             bbox=[0.1, 0.2, 0.3, 0.25])])
    payload.update(changes)
    return dict(status='completed', output=[dict(content=[dict(type='output_text', text=json.dumps(payload))])])


def test_pilot_retains_period_and_reported_bbox_without_deriving_date_or_direction(tmp_path):
    client = Client(extended_response())
    run_benchmark([page()], tmp_path, client, run_id='extended', contract=CONTRACT)
    saved = json.loads((tmp_path / 'observations.json').read_text())['pages'][0]
    period, event = saved['observations']
    assert period['type'] == 'period' and period['value'] == '2023-01'
    assert event['bbox'] == [0.1, 0.2, 0.3, 0.25]
    assert event['date'] is None and event['direction'] is None and event['day'] == 3
    body = client.calls[0]
    schema = body['text']['format']['schema']
    assert 'period' in schema['required']
    assert 'bbox' in schema['properties']['observations']['items']['required']
    assert 'Non dedurlo' in body['instructions']
    assert 'Nessuna coordinata' not in body['instructions']
    assert run_benchmark([page()], tmp_path, client, run_id='extended', contract=CONTRACT)['counts']['reused'] == 1
    assert len(client.calls) == 1
    with pytest.raises(ValueError, match='altro benchmark'):
        run_benchmark([page()], tmp_path, client, run_id='extended')


@pytest.mark.parametrize('changes', [
    {'period': '2023-13'},
    {'page_type': 'non_attendance'},
    {'observations': [dict(type='event', time='08:00', day=3, direction='E', date='2023-02-30', bbox=None)]},
    {'observations': [dict(type='event', time='08:00', day=3, direction='E', date=None, bbox=[0.4, 0.2, 0.1, 0.3])]},
])
def test_bad_dates_and_positions_are_errors_not_empty_pages(changes):
    assert decode_response(extended_response(**changes), contract=CONTRACT) == ('error', [], None)


def test_non_attendance_and_unknown_attributes_are_valid():
    status, rows, _ = decode_response(extended_response(page_type='non_attendance', period=None, observations=[]), contract=CONTRACT)
    assert status == 'ok' and rows == []
    raw = extended_response(period=None, observations=[dict(type='event', time='08:00', day=None, direction=None, date=None, bbox=None)])
    assert decode_response(raw, contract=CONTRACT)[0] == 'ok'
    assert decode_response(raw)[0] == 'error'


def test_pilot_selects_five_known_attendance_pages_and_prefers_distinct_lots(tmp_path):
    pages = []
    records = []
    for i in range(8):
        item = page()
        item['context'] = {**item['context'], 'page_ref': f'docs/test.json#p{i+1}', 'lot': str(i // 2)}
        pages.append(item)
        records.append({**item['context'], 'status': 'ok', 'observations': [dict(type='event', time='08:00')]})
    (tmp_path / 'observations.partial.json').write_text(json.dumps(dict(pages=records)))
    selected = select_pilot_pages(pages, tmp_path)
    assert len(selected) == 5
    assert len({p['context']['lot'] for p in selected}) == 4
    assert len({p['context']['page_ref'] for p in selected}) == 5


@pytest.mark.parametrize('kind,category,valid', [
    ('non_attendance', 'documento_identita', True),
    ('non_attendance', 'tipo_nuovo', True),
    ('non_attendance', None, False),
    ('non_attendance', 'nome cognome 123', False),
    ('attendance', 'cedolino', False),
    ('attendance', None, True),
    ('uncertain', None, True),
])
def test_category_only_for_non_attendance(kind, category, valid):
    from core.integration.benchmark_extended_contract import CATEGORY_CONTRACT
    raw = extended_response(page_type=kind, period=None, observations=[], non_attendance_category=category)
    status, rows, classification = decode_response(raw, contract=CATEGORY_CONTRACT)
    assert status == ('ok' if valid else 'error')
    if valid:
        assert classification == {'page_type':kind, 'non_attendance_category':category}
        assert rows == []
    else:
        assert classification is None


def test_category_contract_preserves_existing_event_fields_and_old_profile(tmp_path):
    from core.integration.benchmark_extended_contract import CATEGORY_CONTRACT
    raw = extended_response(non_attendance_category=None)
    client = Client(raw)
    report = run_benchmark([page()], tmp_path, client, run_id='category', contract=CATEGORY_CONTRACT)
    assert report['counts']['succeeded'] == 1
    saved = json.loads((tmp_path / 'observations.json').read_text())['pages'][0]
    assert saved['observations'][1]['bbox'] == [0.1, 0.2, 0.3, 0.25]
    assert saved['metadata']['document_classification'] == {'page_type':'attendance','non_attendance_category':None}
    schema = client.calls[0]['text']['format']['schema']
    assert 'non_attendance_category' in schema['required']
    assert schema['properties']['non_attendance_category']['type'] == ['string','null']
    assert decode_response(extended_response(), contract=CATEGORY_CONTRACT)[0] == 'error'
    assert decode_response(extended_response(), contract=CONTRACT)[0] == 'ok'
    assert decode_response(raw, contract=CONTRACT)[0] == 'error'
