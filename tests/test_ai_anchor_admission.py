"""AI submissions obey the same anchored contract at every entry point."""
import json
from pathlib import Path
import subprocess
import sys

import pytest

from core.integration.distributed import collect, generate
from core.integration.service import snapshot, submit
from core.semantic.merge import merge_integrations
from core.semantic.publication import read_documents
from test_distributed_review import setup_lot, write_csv, csv_path


@pytest.mark.parametrize('ingest', [False, True])
@pytest.mark.parametrize('explicit', [False, True])
def test_direct_and_collect_share_anchor_requirement(tmp_path, ingest, explicit):
    root, row = setup_lot(tmp_path, 'LOT')
    view, = snapshot(root)['pages']
    row_ref = next(iter(view['row_refs']))
    row['target'] = f'new-event:{row_ref}:1'
    if not explicit:
        row.pop('word_indices')
    package, = generate(tmp_path, lot='LOT')['batches']
    path = csv_path(package)
    write_csv(path, [row])
    direct = submit(root, path, ingest=ingest, anchored_contract=False)
    expected = {'ACCEPTED': 1} if explicit else {'INVALID': 1}
    assert direct['counts'] == expected
    assert direct['persisted'] == int(explicit and ingest)
    collected = collect(tmp_path, lot='LOT', ingest=ingest)
    assert not collected['errors']
    if explicit and ingest:
        assert collected['persisted'] == 0  # Direct ingest already persisted it.
    else:
        assert collected['rejected'] == int(not explicit)
    if not explicit:
        assert not (root / 'integration/history.json').exists()
    elif ingest:
        merge_integrations(root)
        page = next(read_documents(root, 'effective'))['pages'][0]
        added, = [e for e in page['entities'] if e['provenance']['origin'] == 'ai_integration'
                  and e['type'] == 'event']
        assert added['anchor']['word_indices'] == [30]


def test_manual_operator_contract_is_explicit(tmp_path):
    root, row = setup_lot(tmp_path, 'LOT')
    view, = snapshot(root)['pages']
    row['target'] = f"new-event:{next(iter(view['row_refs']))}:1"
    row.pop('word_indices')
    path = tmp_path / 'operator.csv'
    write_csv(path, [row])
    assert submit(root, path, ingest=False, origin='manual_integration')['accepted'] == 1
    assert submit(root, path, ingest=False, origin='manual_integration',
                  anchored_contract=True)['counts'] == {'INVALID': 1}


@pytest.mark.parametrize('mode', [[], ['--verbose'], ['--json']])
def test_cli_default_ai_rejects_unanchored_and_reports_progress(tmp_path, mode):
    root, row = setup_lot(tmp_path, 'LOT')
    view, = snapshot(root)['pages']
    row['target'] = f"new-event:{next(iter(view['row_refs']))}:1"
    row.pop('word_indices')
    path = tmp_path / 'agent.csv'
    write_csv(path, [row])
    cli = Path(__file__).resolve().parents[1] / 'src/scripts/review.py'
    result = subprocess.run([sys.executable, str(cli), 'ingest', str(path),
        '--run', str(tmp_path), '--lot', 'LOT', '--strict', *mode],
        capture_output=True, text=True, timeout=60)
    assert result.returncode == 1, result.stderr
    report = json.loads((path.with_suffix('.report') / 'report.json').read_text())
    assert report['counts'] == {'INVALID': 1} and report['persisted'] == 0
    assert not (root / 'integration/history.json').exists()
    assert 'stato=failed' in result.stderr
    if '--json' in mode:
        assert json.loads(result.stdout)['blocked']
    else:
        assert 'results' not in result.stdout and len(result.stdout) < 1000


def test_ai_needs_verified_layout_but_operator_remains_supported(tmp_path):
    from test_integration_cli import publish, proposal
    publish(tmp_path)
    view, = snapshot(tmp_path)['pages']
    path = tmp_path / 'legacy.csv'
    write_csv(path, [proposal(view, 'event')])
    assert submit(tmp_path, path, ingest=False)['counts'] == {'INVALID': 1}
    assert submit(tmp_path, path, ingest=True)['persisted'] == 0
    assert submit(tmp_path, path, ingest=True, origin='manual_integration')['persisted'] == 1


def test_known_candidate_may_inherit_anchor_in_direct_ai_path(tmp_path):
    root, row = setup_lot(tmp_path, 'LOT')
    row.pop('word_indices')
    path = tmp_path / 'candidate.csv'
    write_csv(path, [row])
    assert submit(root, path, ingest=True)['persisted'] == 1
    history, = snapshot(root)['history']
    assert history['spatial_anchor']['method'] == 'inherited_evidence'
    assert history['spatial_anchor']['word_indices'] == [30]


@pytest.mark.parametrize('space,expected', [
    ('pdf_rendered_normalized_top_left', 'ACCEPTED'),
    ('upright_layout_normalized_top_left', 'INVALID'),
])
def test_pdf_observation_does_not_require_ocr_geometry(tmp_path, space, expected):
    from core.semantic.parsing import publish_parsed
    from test_semantic_pipeline import publish, REF
    publish(tmp_path, located=False)
    publish_parsed(tmp_path)
    view, = snapshot(tmp_path)['pages']
    path = tmp_path / 'observations.json'
    path.write_text(json.dumps({'schema': 'nursind.observations.v1', 'observations': [
        {'page_ref': REF, 'revision': view['revision'], 'time': '14:00', 'direction': 'U',
         'spatial_anchor': {'coordinate_space': space, 'bbox': [.5, .1, .7, .125]}}]}))
    result = submit(tmp_path, path, ingest=True)
    assert result['counts'] == {expected: 1}
    assert result['persisted'] == int(expected == 'ACCEPTED')
    if expected == 'ACCEPTED':
        item, = snapshot(tmp_path)['observations']
        assert item['spatial_anchor']['coordinate_space'] == space
        assert item['spatial_anchor']['layout_revision'] is None


def test_valid_position_does_not_authorize_semantic_contradiction(tmp_path):
    root, row = setup_lot(tmp_path, 'LOT')
    row['time'] = '13:45'  # The localized candidate explicitly reads U14:00.
    path = tmp_path / 'contradiction.csv'
    write_csv(path, [row])
    result = submit(root, path, ingest=True)
    assert result['counts'] == {'CONFLICT': 1}
    assert result['persisted'] == 0
    assert not (root / 'integration/history.json').exists()
