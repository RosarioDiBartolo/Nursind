"""Retain documentary occurrences and deduplicate only the employee timeline."""
import csv

import pandas as pd

from core.integration.ai_review_apply import apply_lot
from core.integration.service import submit, snapshot
from core.integration.validation import FIELDS
from core.semantic.downstream import filter_effective, current_filtered
from core.semantic.merge import merge_integrations
from core.semantic.publication import read_documents
from core.shifts.pairing.event_normalization import dedupe_events
from core.shifts.pairing.service import process_one_employee_events
from test_ai_review_apply import setup, event
from test_semantic_pipeline import publish, publish_parsed, DAY


def test_ai_duplicate_additions_are_preserved_on_both_pages(tmp_path):
    payload = setup(tmp_path, [event('14:00', 'U')], resolved=False, pages=2)
    second = next(read_documents(tmp_path, 'parsed'))['pages'][1]
    view = second['integration_context']
    payload['pages'].append(dict(page_ref=second['page_ref'], revision=view['revision'],
        source_digest=view['page']['source_digest'], status='ok', observations=[event('14:00', 'U')]))
    _, report = apply_lot(tmp_path, payload)
    assert report['counts'] == {'added': 2}
    pages = next(read_documents(tmp_path, 'effective'))['pages']
    for page in pages:
        assert len([e for e in page['entities'] if e['type']=='event']) == 2
        assert page['quality']['effective_complete']
    filter_effective(tmp_path)
    path = current_filtered(tmp_path) / 'events.cleaned.csv'
    with path.open(newline='', encoding='utf-8-sig') as stream:
        assert len(list(csv.DictReader(stream))) == 4
    result = process_one_employee_events({'employee': 'Test', 'files': [{'events_csv': str(path)}]},
        output_dir=str(tmp_path / 'pairs'))
    assert result['status'] == 'ok'
    assert result['events_deduped'] == 2
    assert result['pairs_out'] == 1


def test_legacy_duplicate_across_pages_accepted_and_replayed(tmp_path):
    publish(tmp_path, page_count=2)
    publish_parsed(tmp_path)
    views = snapshot(tmp_path)['pages']
    assert len(views) == 2
    path = tmp_path / 'duplicate.csv'
    with path.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, [*FIELDS, 'point'])
        writer.writeheader()
        for view in views:
            target = next(k for k, v in view['targets'].items() if v['kind']=='event')
            writer.writerow(dict(page_ref=view['page']['page_ref'], revision=view['revision'],
                target=target, date=DAY, time='14:00', direction='U', point='[0.6,0.12]'))
    assert submit(tmp_path, path, ingest=True, origin='manual_integration')['counts'] == {'ACCEPTED': 2}
    merge_integrations(tmp_path)
    for page in next(read_documents(tmp_path, 'effective'))['pages']:
        assert any(e['type']=='event' and e['value']['event_kind']=='U' for e in page['entities'])


def test_timeline_deduplicates_raw_variants_but_not_opposite_directions():
    rows = [('E', '08:00:00', 'E08.00', 'a'), ('E', '08:00:00', '08:00', 'b'),
            ('U', '08:00:00', 'U08:00', 'b'), ('E', '08:01:00', 'E08:01', 'a')]
    frame = pd.DataFrame([dict(event_kind=k, event_ts=pd.Timestamp(DAY+' '+t),
        event_raw=raw, source_events_csv=source, source_row_index=0, event_index=0)
        for k,t,raw,source in rows])
    result, count = dedupe_events(frame)
    assert count == 1 and len(frame) == 4
    assert list(zip(result.event_kind, result.event_ts.dt.strftime('%H:%M'))) == [
        ('E','08:00'), ('U','08:00'), ('E','08:01')]


def test_deduplication_prefers_complete_monthly_source_row(tmp_path):
    rows = [('E', '08:00:00', 'a', 'E08.00'), ('E', '08:00:00', 'b', '08:00'),
            ('U', '16:00:00', 'b', '16:00')]
    frame = pd.DataFrame([dict(source_employee='Test', event_kind=k, event_ts=DAY+' '+t,
        event_raw=raw, source_file_id=f, source_file_name=f+'.pdf', source_doc_json=f+'.json',
        source_page_no=1, source_line_id='row', source_event_ref=f+'-'+k,
        parser_id='situazione_mensile') for k,t,f,raw in rows])
    path = tmp_path / 'events.csv'
    frame.to_csv(path, index=False)
    result = process_one_employee_events({'employee': 'Test', 'files': [{'events_csv': str(path)}]},
        output_dir=str(tmp_path / 'pairs'))
    assert result['status'] == 'ok'
    assert result['events_deduped'] == 1
    assert result['pairs_out'] == 1
