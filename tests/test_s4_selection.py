"""C5 fixtures shared by the selection and Explorer follow-ups."""
from copy import deepcopy
from datetime import date
from functools import partial
from shutil import copytree
import json
from pathlib import Path
import subprocess
import sys
from time import sleep

import pytest

from core.semantic.publication import parser_input_digests, publish as publish_canonical, read_documents
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.integration import workspace_review
from core.parsing import calendar_dow
from core.workspace.composition import Profile
from core.workspace.period_diagnostics import period_diagnostic
from core.workspace.store import Workspace
from test_semantic_pipeline import publish, publish_parsed


@pytest.fixture
def c5_workspace(tmp_path, review_projection):
    docs = []
    kinds = ('events_table', 'unknown', 'cover', 'summary', 'events_table')
    for i, kind in enumerate(kinds):
        root = tmp_path / str(i)
        publish(root, resolved=i == 4, card=f'card{i}', employee='Synthetic namesake',
                source_digest=fingerprint(['page source', i]))
        publish_parsed(root)
        doc, = read_documents(root, 'parsed')
        page, = doc['pages']
        page['page_record'].update(page_kind=kind, source_employee_id=('one', 'one', 'two', None, 'two')[i])
        if i == 4:
            page['quality']['documentary_state'] = 'PARTIAL'
        if i == 2:
            page['quality']['documentary_state'] = 'COMPLETE'
        docs.append(doc)
    root = tmp_path / '0'
    revision = fingerprint(parser_input_digests(root / 'events'))
    publish_canonical(root, 'parsed', docs, {'parser_revision': revision})
    other = tmp_path / 'copy'
    copytree(root / 'events', other / 'events')
    publish_canonical(other, 'parsed', [docs[0]], {'parser_revision': revision})
    workspace = Workspace(tmp_path / 'workspace.sqlite')
    workspace.import_lot('block/a', root)
    workspace.import_lot('block/b', other)
    review_projection(workspace)
    return workspace


def test_query_and_selection_share_filtered_logical_pages(c5_workspace):
    ws = c5_workspace
    lot = 'block/a'
    baseline = ws.pages(lot)
    assert baseline['total'] == 5
    assert baseline['summary']['functional_review_pages'] == 4
    assert baseline['summary']['delivery_gap_pages'] == 4
    assert {(r['state'], r['detail']['documentary_state']) for r in baseline['rows']} >= {
        ('READY', 'PARTIAL'), ('REVIEW_REQUIRED', 'COMPLETE')
    }
    assert ws.pages(lot, filters={'page_kind': ['cover']})['total'] == 1
    focus = [lot, baseline['rows'][2]['ref']]
    nav = ws.pages(lot, focus=focus, limit=1, expected=baseline['revision'])['navigation']
    assert nav == dict(position=2, previous=[lot, baseline['rows'][1]['ref']],
                       next=[lot, baseline['rows'][3]['ref']])
    groups = ws.pages(lot, group_by='employee')['rows']
    assert {r['employee_id']: r['pages'] for r in groups} == {None: 1, 'one': 2, 'two': 2}

    lots = [lot, 'block/b']
    filters = {'state': ['REVIEW_REQUIRED'], 'page_kind': ['events_table', 'unknown']}
    preview = ws.pages(lots, filters=filters, group_by='employee', limit=1)
    assert preview['total'] == 1
    assert preview['filtered_summary']['pages'] == 3
    selected = ws.prepare_page_selection(lots, filters=filters, group_by='employee',
                                         group={'employee_id': 'one'}, expected=preview['revision'])
    assert selected['logical_pages'] == 3
    assert selected['physical_pages'] == 2
    assert {r['lot'] for r in selected['assignments']} == set(lots)
    alternative = ws.compose(lot, Profile(ai=False, manual=False))
    production = ws.compose(lot)
    assert alternative['composition']['identity'] != production['composition']['identity']
    assert ws.pages(lot) == baseline
    assert ws.compose(lot)['composition'] == production['composition']
    ws.save_profile(lot, 'Fixture preview', {'ai': False}, expected=preview['revision'])
    with pytest.raises(ValueError, match='Workspace changed'):
        ws.prepare_page_selection(lots, filters=filters, expected=preview['revision'])


def test_explorer_group_counts_and_exact_filters_share_results(c5_workspace):
    from types import SimpleNamespace

    from core.workspace.explorer import explore

    lot = 'block/a'
    catalog = SimpleNamespace(lots={lot: c5_workspace.path.parent / '0'})

    def query(**params):
        return explore(c5_workspace, catalog, dict(lot=lot, stage='effective', **params), None)

    first = query(group_by='employee', limit='1')
    assert (first['total'], first['group_total'], len(first['groups'])) == (5, 3, 1)
    groups = first['groups'] + query(group_by='employee', offset='1')['groups']
    assert {group['key']: group['pages'] for group in groups} == {None: 1, 'one': 2, 'two': 2}
    assert next(group for group in groups if group['key'] == 'one')['label'] == next(
        group for group in groups if group['key'] == 'two')['label']
    filtered = query(group_by='document', employee_id='two', functional_state='REVIEW_REQUIRED')
    assert (filtered['total'], filtered['group_total']) == (1, 1)
    document = filtered['groups'][0]
    assert document['pages'] == document['review_pages'] == 1
    result = query(employee_id='two', filter_doc=document['key'], generation=filtered['generation'])
    assert result['total'] == 1
    assert result['rows'][0]['employee_id'] == 'two'
    assert query(filter_doc='docs/' + document['key'])['total'] == 1
    assert query(employee_unassigned='1')['total'] == 1
    assert query(employee_id='one', filter_doc=document['key'])['total'] == 0

    ref = query(employee_id='one')['rows'][0]['ref']
    c5_workspace.set_page_state(lot, ref, 'PARTIAL')
    classified = query(classification='PARTIAL')
    assert classified['total'] == 1
    assert classified['rows'][0]['ref'] == ref
    grouped = query(group_by='employee', classification='PARTIAL')
    assert grouped['total'] == 1
    assert [group['key'] for group in grouped['groups']] == ['one']
    assert query(classification='AUTO')['total'] == 4
    assert query(classification='PARTIAL', employee_id='two')['total'] == 0
    c5_workspace.set_page_state(lot, ref, 'AUTO')
    assert query(classification='AUTO')['total'] == 5


def test_review_preview_cli(c5_workspace):
    ws = c5_workspace
    script = Path(__file__).resolve().parents[1] / 'src/scripts/review.py'
    args = [sys.executable, str(script), 'preview', '--db', str(ws.path),
            '--lot', 'block/a', 'block/b']
    original = ws.path.read_bytes()
    for options in ([], ['--verbose'], ['--json']):
        proc = subprocess.run(args + options, capture_output=True, text=True, encoding='utf-8',
                              errors='replace', check=True, timeout=30)
        assert 'Review anteprima' in proc.stderr and 'stato=success' in proc.stderr
        if options == ['--json']:
            result = json.loads(proc.stdout)
            assert result['candidates'] == 3
            assert result['known_duplicates'] == 1
            assert result['unverified'] == 0
            assert result['lots']['block/a']['excluded_page_kind'] == 2
            assert result['lots']['block/a']['non_review_state'] == 1
        else:
            assert 'candidati=3' in proc.stdout and len(proc.stdout.splitlines()) == 1
    changed = subprocess.run(args + ['--expected', str(result['revision'] + 1)],
                             capture_output=True, text=True, timeout=30)
    assert changed.returncode == 1
    assert 'Workspace changed' in changed.stderr and 'stato=failed' in changed.stderr
    assert ws.path.read_bytes() == original


def test_review_preview_reports_stalled_index(c5_workspace, monkeypatch, caplog):
    ws = c5_workspace
    read_pages = ws.pages

    def delayed_pages(*args, **kwargs):
        if not kwargs.get('expected'):
            sleep(0.08)
        return read_pages(*args, **kwargs)

    monkeypatch.setattr(ws, 'pages', delayed_pages)
    monkeypatch.setattr(workspace_review, 'progress_operation', partial(progress_operation, interval=0.02))
    with caplog.at_level('INFO', logger='core.pipeline.progress'):
        workspace_review.preview_review(ws, ['block/a'])
    assert any('heartbeat' in message and 'lettura stati e revisione SQLite' in message
               and 'nessun elemento completato' in message for message in caplog.messages)


def test_review_group_and_explicit_cover_keep_workspace_state(c5_workspace):
    ws = c5_workspace
    lot = 'block/a'
    baseline = ws.pages(lot)
    cover = next(row for row in baseline['rows'] if row['page_kind'] == 'cover')
    preview = workspace_review.preview_review(ws, [lot], refs=[cover['ref']])
    assert preview['candidates'] == 1
    group = workspace_review.preview_review(ws, [lot, 'block/b'], group_by='employee',
                                            group={'employee_id': 'one'}, filters={'page_kind': ['events_table']})
    assert group['candidates'] == 2 and group['known_duplicates'] == 1
    ready = next(row for row in baseline['rows'] if row['state'] == 'READY')
    with pytest.raises(ValueError, match='non ammissibili'):
        workspace_review.preview_review(ws, [lot], refs=[ready['ref']])
    assert ws.pages(lot) == baseline


def test_calendar_diagnostic_preserves_ambiguity_and_original_period():
    view = dict(period='2021-03', period_evidence={'anchors': [{'word_indices': [0]}]},
                row_dates={'first': dict(day=1, dow=calendar_dow(date(2021, 6, 1)), weekday_mismatch=True),
                           'second': dict(day=2, dow=calendar_dow(date(2021, 6, 2)), weekday_mismatch=True)},
                date_evidence=[dict(raw_date='2021-06-01', line_id='first', word_indices=[1]),
                               dict(raw_date='2021-06-02', line_id='second', word_indices=[2])])
    original = deepcopy(view)
    result = period_diagnostic(view)
    assert result['original'] == '2021-03'
    assert result['suggested_period'] == '2021-06'
    assert view == original
    view['date_evidence'].append(dict(raw_date='2027-06-01', line_id='another', word_indices=[3]))
    result = period_diagnostic(view)
    assert '2027-06' in result['candidates']
    assert result['suggested_period'] is None


def test_old_projection_is_migrated_atomically_and_can_be_reopened(c5_workspace):
    ws = c5_workspace
    lot = 'block/a'
    baseline = ws.pages(lot)
    with ws.transaction(write=True) as db:
        db.execute("""CREATE TABLE page_projection AS SELECT lot,ref,ready,open_gaps,ai_missing,period_eligible
                      FROM explorer_projection WHERE stage='effective'""")
        for index in ('projection_period', 'projection_gaps'):
            db.execute(f'DROP INDEX {index}')
        for field in ('ready', 'open_gaps', 'ai_missing', 'period_eligible'):
            db.execute(f'ALTER TABLE explorer_projection DROP COLUMN {field}')
    for _ in range(2):
        ws.initialize()
        assert ws.pages(lot) == baseline
    with ws.transaction() as db:
        assert not db.execute("SELECT 1 FROM sqlite_schema WHERE name='page_projection'").fetchone()


def test_explorer_alternative_profile_uses_same_list_filters_and_detail(tmp_path):
    from fastapi.testclient import TestClient
    from api.security import SecuritySettings
    from api.server import create_app
    from test_manual_period import setup

    root = tmp_path / 'Block' / 'lot'
    doc, _ = setup(root, pages=2)
    ws = Workspace(tmp_path / '.workspace.sqlite')
    lot = 'Block/lot'
    ws.import_lot(lot, root)
    ref = doc['pages'][0]['page_ref']
    ws.set_period(lot, ref, '2020-11')
    baseline = ws.pages(lot)
    profile = Profile(ai=False, historical_ai=False, manual=False)
    expected = ws.pages(lot, profile=profile, missing_period=True, name='CARD')
    assert expected['total'] == 2
    assert ws.pages(lot, missing_period=True)['total'] == 1
    scope = ws.prepare_page_selection(lot, expected=expected['revision'], profile=profile,
                                      missing_period=True, name='CARD')
    assert {r['page_ref'] for r in scope['assignments']} == {r['ref'] for r in expected['rows']}
    with TestClient(create_app(tmp_path, tmp_path/'state', SecuritySettings()), base_url='http://localhost') as client:
        query = dict(lot=lot, stage='effective', ai='0', manual='0')
        response = client.get('/api/explorer', params=dict(query, missing_period='1', name='CARD',
                                                           view='to-review', source='review', min='1'))
        assert response.status_code == 200
        listing = response.json()
        assert listing['total'] == expected['total']
        assert [r['ref'] for r in listing['rows']] == [r['ref'] for r in expected['rows']]
        detail = client.get('/api/explorer', params=dict(query, doc='card.json', page=1))
        assert detail.status_code == 200
        assert detail.json()['row']['period_eligible'] is True
        assert detail.json()['row']['events'] == listing['rows'][0]['events']
        strategy = dict(lot=lot, stage='effective', strategy='period_recovery')
        assert client.get('/api/explorer', params=strategy).json()['total'] == 1
        assert client.get('/api/explorer', params=dict(strategy, manual='0')).json()['total'] == 0
    assert ws.pages(lot) == baseline
