import csv
from copy import deepcopy

import pytest

from core.integration.page_revisions import submit_page_revision
from core.integration.service import snapshot
from core.semantic.merge import history_revision, merge_integrations
from core.semantic.parsing import publish_parsed
from core.semantic.publication import generation, read_documents
from test_semantic_pipeline import publish, REF


def parsed_page(root):
    return next(read_documents(root, 'parsed'))['pages'][0]


def effective_page(root):
    return next(read_documents(root, 'effective'))['pages'][0]


def change(root, value, *, reset=False):
    return submit_page_revision(root, document_id='docs/card.json', page_ref=REF,
        expected_revision=parsed_page(root)['integration_context']['revision'],
        expected_history=history_revision(root), value=value, reset=reset,
        reason='Verified on source')


def test_classification_is_reversible_and_never_resolves_gaps(tmp_path):
    publish(tmp_path)
    publish_parsed(tmp_path)
    original = deepcopy(parsed_page(tmp_path))
    original_csv = (generation(tmp_path, 'parsed') / 'events.csv').read_bytes()
    change(tmp_path, 'COMPLETE')
    assert snapshot(tmp_path)['coverage']['effective_complete'] == 0  # Parsed is still active
    merge_integrations(tmp_path)
    assert snapshot(tmp_path)['coverage']['effective_complete'] == 1
    page = effective_page(tmp_path)
    assert page['quality']['parser_state'] == 'REVIEW_REQUIRED'
    assert page['quality']['computed_state'] == 'CLOSED_WITH_LIMITATIONS'
    assert page['quality']['effective_state'] == 'CLOSED_WITH_LIMITATIONS'
    assert page['quality']['state_origin'] == 'manual_override'
    assert page['entities'] == original['entities']
    assert {g['gap_id'] for g in page['gaps']} == {g['gap_id'] for g in original['gaps']}
    assert all(g['status'] == 'ACCEPTED' and g['accepted_status'] == 'OPEN' for g in page['gaps'])
    assert parsed_page(tmp_path) == original
    assert (generation(tmp_path, 'effective') / 'events.csv').read_bytes() == original_csv
    row, = csv.DictReader((generation(tmp_path, 'effective') / 'pages.csv').open())
    assert row['quality_state'] == 'CLOSED_WITH_LIMITATIONS'
    change(tmp_path, 'AMBIGUOUS')
    merge_integrations(tmp_path)
    assert effective_page(tmp_path)['quality']['effective_state'] == 'REVIEW_REQUIRED'
    change(tmp_path, None, reset=True)
    merge_integrations(tmp_path)
    q = effective_page(tmp_path)['quality']
    assert q['effective_state'] == 'REVIEW_REQUIRED'
    assert q['state_origin'] == 'parser'
    assert [i['status'] for i in q['state_history']] == ['superseded', 'revoked', 'active']


def test_reparse_marks_changed_classification_conflicting(tmp_path):
    publish(tmp_path)
    publish_parsed(tmp_path)
    change(tmp_path, 'AMBIGUOUS')
    publish(tmp_path, resolved=True)
    publish_parsed(tmp_path)
    merge_integrations(tmp_path)
    q = effective_page(tmp_path)['quality']
    assert q['effective_state'] == 'REVIEW_REQUIRED'
    assert q['state_conflict']
    assert q['state_history'][-1]['status'] == 'conflicting'


def test_revision_compare_and_swap_and_closed_to_open(tmp_path):
    publish(tmp_path, resolved=True)
    publish_parsed(tmp_path)
    old = history_revision(tmp_path)
    change(tmp_path, 'UNRECOGNIZED')
    with pytest.raises(ValueError, match='Storico cambiato'):
        submit_page_revision(tmp_path, document_id='docs/card.json', page_ref=REF,
            expected_revision=parsed_page(tmp_path)['integration_context']['revision'],
            expected_history=old, value='COMPLETE', reason='stale client')
    merge_integrations(tmp_path)
    q = effective_page(tmp_path)['quality']
    assert q['parser_state'] == 'READY'
    assert q['effective_state'] == 'REVIEW_REQUIRED'
    assert snapshot(tmp_path)['coverage']['effective_complete'] == 0
