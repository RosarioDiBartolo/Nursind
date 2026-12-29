from copy import deepcopy

from core.pipeline.fingerprints import fingerprint
from core.semantic.anchors import geometry
from core.workspace.analysis_expectations import evaluate_page
from core.workspace.analysis_request_recovery import atomic_requests, decide
from test_analysis_expectations import SOURCE, page_fixture
from test_missing_row_detection import page as missing_page
from test_weekday_only_grid import monthly_document


def bind(p):
    layout = p['integration_context']['spatial_context']
    p['geometry'] = geometry(layout)
    rev = fingerprint(layout)
    p['diagnostics'].update(layout_revision=rev, source_digest=SOURCE)
    p['integration_context']['page']['source_digest'] = SOURCE
    for e in p['entities']:
        e['anchor']['layout_revision'] = rev
    return layout


def test_inventory_and_interior_holes_coexist():
    p = missing_page(missing=(4, 18))
    p['diagnostics'] = {}
    for w in p['integration_context']['spatial_context']['words']:
        w['line_id'] = str(w['bbox'][1])
        w.update(zip(('x0', 'y0', 'x1', 'y1'), w['bbox']))
    bind(p)
    before = deepcopy(p)
    r = evaluate_page(p, p, physical_inventory=True)
    assert p == before
    searches = {s['search_id']: s for s in r['searches']}
    holes = [row for row in r['hypotheses']['rows'] if row['bbox_hypothesized']]
    assert len(holes) == 2
    for h in holes:
        assert not h['physical_row_id'] and not h['lane_search_ids']
        assert searches[h['row_search_id']]['expected_date'] == h['date']
    assert r['confidence']['semantic']['observed_rows'] == 30


def test_zero_event_grid_through_request_adapter():
    p = page_fixture()
    p['entities'] = []
    p['diagnostics'] = {}
    p['quality'] = dict(functional_state='REVIEW_REQUIRED')
    layout = monthly_document()['layout']['pages'][0]
    p['integration_context']['spatial_context'] = layout
    for line in layout['lines']:
        for i in line['word_indices']:
            layout['words'][i]['line_id'] = line['line_id']
    bind(p)
    r = evaluate_page(p, p)
    assert r['confidence']['semantic']['parser_lines'] == 0
    assert r['confidence']['semantic']['bound_rows'] == 28
    assert r['confidence']['semantic']['lane_searches'] == 112
    assert any(len(s['word_indices']) == 2 for s in r['searches'] if s['kind'] == 'expected_punch_lane')
    requests = atomic_requests(dict(searches=[r['searches']], candidates=r['candidates'],
                                    recovery_request=[]), r['identity'], layout=layout)
    assert any(decide(p, layout, *args) == 'CHECK_LOCAL_INK' for args in requests)
    assert all(s['status'] and s['reason'] for s in r['searches'])
    assert len({s['search_id'] for s in r['searches']}) == len(r['searches'])
    assert not r['confidence']['coverage']['verified_empty_regions']


def test_mixed_code_and_time_keeps_only_clock_gap_and_bound_event():
    p = page_fixture('-80')
    layout = p['integration_context']['spatial_context']
    for i, t, x in [(9, 'E0712', 110), (10, 'U1400', 80)]:
        layout['words'].append(dict(layout['words'][1], word_index=i, text=t, x0=x, x1=x+9))
    p['entities'].append(dict(type='event', id='old', parent_id='row-r3', value={},
                              anchor=dict(line_ids=['r3'], word_indices=[10])))
    bind(p)
    r = evaluate_page(p, p)
    cell = next(s for s in r['searches'] if s['kind'] == 'expected_punch_lane' and 9 in s['word_indices'])
    assert cell['event_ids'] == ['old'] and cell['reason'] == 'MIXED_CELL_REQUIRES_ASSOCIATION'
    links = {x['word_index']: x for x in cell['occurrences']}
    assert links[2]['reason'] == 'ISOLATED_TERMINAL_CODE' and not links[2]['gap_ids']
    assert links[9]['gap_ids'] and not links[10]['gap_ids']
    assert r == evaluate_page(p, p)


def test_list_with_no_supported_columns_retains_literal_and_existing_gap():
    p = page_fixture('E0712')
    p['diagnostics'].update(columns=[], punches=[])
    p['gaps'] = [dict(gap_id='prior', type='unresolved_event', status='OPEN',
                      anchor=dict(layout_revision=p['geometry']['layout_revision'], word_indices=[2]))]
    r = evaluate_page(p, p)
    assert not r['hypotheses']['columns']
    assert next(s for s in r['searches'] if s.get('marked_times'))['marked_times'][0]['gap_ids'] == ['prior']
    assert all(s['status'] == 'NOT_SEARCHED' for s in r['searches'] if s['kind'] == 'expected_punch_lane')


def test_default_analyze_cli_persists_inventory_and_missing_rows(tmp_path):
    import json
    from pathlib import Path
    import sqlite3
    import subprocess
    import sys
    import zlib

    from core.workspace.analyze_documents import block_dir, read_db, unpack_payload
    from test_analyze_documents import fixture

    workspace = tmp_path / 'fixture.sqlite'
    lot, ref = next(iter(fixture(workspace)))
    p = missing_page()
    p.update(page_ref=ref, diagnostics={})
    for w in p['integration_context']['spatial_context']['words']:
        w['line_id'] = str(w['bbox'][1])
        w.update(zip(('x0', 'y0', 'x1', 'y1'), w['bbox']))
    bind(p)
    with sqlite3.connect(workspace) as db:
        raw = {k: v for k, v in p.items() if k not in ('entities', 'gaps')}
        db.execute('UPDATE pages SET payload=? WHERE ref=?', (json.dumps(raw), ref))
        db.execute('UPDATE detail_projection SET payload=? WHERE ref=?',
                   (zlib.compress(json.dumps(dict(page=p)).encode()), ref))
        db.executemany('INSERT INTO parsed_entities VALUES(?,?,?,?)',
                       [(lot, ref, i, json.dumps(e)) for i, e in enumerate(p['entities'])])
    db.close()
    before = workspace.read_bytes()
    script = Path(__file__).parents[1] / 'src/scripts/analyze_documents.py'
    subprocess.run([sys.executable, str(script), '--run', 'Blocco 1', '--runs-root', str(tmp_path),
                    '--workspace', str(workspace), '--max-pages', '1'], check=True, capture_output=True)
    with read_db(block_dir(tmp_path, 'Blocco 1') / 'analysis.sqlite') as sidecar:
        raw, = sidecar.execute("SELECT payload_json FROM evidence WHERE kind='searches'").fetchone()
        kinds = {s['kind'] for s in unpack_payload(raw)}
        assert {'observed_layout_line', 'hypothesized_missing_row'} <= kinds
    assert workspace.read_bytes() == before


def test_isolated_terminal_never_requests_a_punch_and_witness_is_layout_bound():
    import pytest
    from core.workspace.analysis_region_links import compare_corroborated_rows
    from core.workspace.analyze_documents import recovery_requests

    p = page_fixture('-80', confidence=30)
    r = evaluate_page(p, p)
    requests = atomic_requests(dict(searches=[r['searches']], candidates=r['candidates'],
                                    recovery_request=recovery_requests(r, r['identity'])),
                               r['identity'], layout=p['integration_context']['spatial_context'])
    assert all(2 not in req['word_indices'] for req, _, _ in requests)
    assert all(2 not in gap['word_indices'] for gap in r['gaps'])
    proof = dict(line_id='r3', date_status='CORROBORATED', resolved_date='2024-01-03',
                 word_indices=[1, 2, 3, 4, 5], evidence=dict(witness=dict(date='2024-01-03'),
                 day_indices=[1], rejected_indices=[]))
    linked = dict(identity=dict(r['identity']), hypotheses=dict(rows=[proof]))
    assert compare_corroborated_rows(r, linked)[0]['reason'] == 'BOUND_DATE'
    linked['identity']['layout_revision'] = 'other'
    with pytest.raises(ValueError, match='unbound_row_observations'):
        compare_corroborated_rows(r, linked)
