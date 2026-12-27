import copy
from pathlib import Path
import json

import pytest

from core.punch_coverage.benchmarks.coverage_acceptance import sealed
from core.punch_coverage.benchmarks.full_ocr_pilot_plan import BLOCKS, select_ready
from core.punch_coverage.benchmarks.full_ocr_pilot_trial import substitute
from core.punch_coverage.benchmarks.full_ocr_pilot_cli import safe_output, write, read


def manifest():
    rows = []
    for i, block in enumerate(BLOCKS):
        for j in range(12):
            rows.append(dict(arm='random_ready', state='READY', lot=f'{block}/L{j % 9}/artifacts',
                             doc_key=f'{i}-{j}__x.json', ref=f'{i}-{j}__x.json#p1',
                             source_digest=f'{i*100+j:064x}', sample_id=f'astra-{i}-{j}'))
    rows.append(dict(rows[0], arm='stratified_challenge', sample_id='challenge'))
    return sealed(dict(records=rows))


def test_balanced_deterministic_selection_only_ready():
    m = manifest()
    excluded = {m['records'][0]['source_digest']}
    first = select_ready(m, excluded)
    assert len(first) == 16
    assert len({x['source_digest'] for x in first}) == len({x['doc_key'] for x in first}) == 16
    assert all(x['arm'] == 'random_ready' and x['source_digest'] not in excluded for x in first)
    for block in BLOCKS:
        group = [r for r in first if r['lot'].startswith(block + '/')]
        assert len(group) == len({r['lot'] for r in group}) == 8
    assert first == select_ready(sealed(dict(records=list(reversed(m['records'])))), excluded)
    with pytest.raises(ValueError):
        select_ready(dict(m, records=[]), excluded)


def layout(number, text, engine='rapidocr'):
    return dict(page_no=number, width=100, height=100, ocr_engine=engine,
                words=[dict(confidence=.8, text=text)] if text else [],
                lines=[dict(text=text)] if text else [])


def test_replace_only_one_page_without_mutating_frozen():
    old = dict(document=dict(full_text='first\nold\nthird'), extraction=dict(
        pages=[dict(page_no=n, method='normal') for n in (1, 2, 3)]),
        layout=dict(pages=[layout(1, 'first'), layout(2, 'old'), layout(3, 'third')]))
    original = copy.deepcopy(old)
    new = substitute(old, layout(2, 'new'), 2)
    assert old == original
    assert new['layout']['pages'][0] == old['layout']['pages'][0]
    assert new['layout']['pages'][2] == old['layout']['pages'][2]
    assert new['document']['full_text'] == 'first\nnew\nthird'
    assert new['extraction']['ocr_pages'] == 1
    assert new['extraction']['pages'][1]['method'] == 'ocr'
    with pytest.raises(ValueError, match='empty_ocr_without_blank_proof'):
        substitute(old, layout(2, ''), 2)
    with pytest.raises(ValueError, match='unexpected_ocr_engine'):
        substitute(old, layout(2, 'new', 'tesseract'), 2)


def test_checkpoint_immutable_and_output_guard(tmp_path):
    ws = tmp_path / 'runs' / '.workspace.sqlite'
    bad = ws.parent / 'Blocco 1' / 'artifacts'
    with pytest.raises(ValueError):
        safe_output(ws, bad)
    path = safe_output(ws, ws.parent / 'diagnostics' / 'phase5') / 'receipt.json'
    r = write(path, {'case': 'a'})
    assert r == read(path)
    with pytest.raises(ValueError, match='checkpoint_already_exists'):
        write(path, {'case': 'b'})
    path.write_text(json.dumps(dict(r, case='b')))
    with pytest.raises(ValueError, match='seal_mismatch'):
        read(path)

def test_cli_default_json_verbose_and_partial(monkeypatch, capsys, tmp_path):
    from core.punch_coverage.benchmarks import full_ocr_pilot_cli as cli

    actual = dict(status='PARTIAL', counts={'COMPLETE': 15, 'HOLD': 1},
                  expected=16, full_detail=['not-in-default-summary'])
    monkeypatch.setattr(cli, 'run_pilot', lambda *args: actual)
    base = ['--out', str(tmp_path / 'pilot')]
    assert cli.main([*base, 'run']) == 1
    assert 'PARTIAL' in capsys.readouterr().out
    assert cli.main([*base, '--verbose', 'run']) == 1
    assert 'not-in-default-summary' not in capsys.readouterr().out
    assert cli.main([*base, '--json', 'run']) == 1
    assert json.loads(capsys.readouterr().out) == actual
    with pytest.raises(SystemExit):
        cli.main([*base, 'run', '--max-new', '0'])
