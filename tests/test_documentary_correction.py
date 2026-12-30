"""Receipt safety and optional integration on private single-page Workspace clones."""
import json
import os
from pathlib import Path

import pytest

from core.integration.revision_engine import apply_revisions
from core.pipeline.fingerprints import fingerprint
from core.workspace.documentary_addition_storage import clone_document
from core.workspace.documentary_correction import _guard, apply_correction, rollback_correction
from core.workspace.documentary_correction_proof import revisions
from core.workspace.store import Workspace


def example():
    entity = dict(id='one', type='event', page_ref='r', provenance={'origin': 'parser'},
                  anchor={'boxes': [[.1, .2, .3, .4]]},
                  value=dict(event_kind='U', event_time_hhmm='14:20', event_ts='2020-06-02 14:20:00'))
    page = dict(page_ref='r', page_record={'page_no': 1}, entities=[entity], gaps=[])
    action = dict(target_id='one', expected_entity=fingerprint(entity), old=['2020-06-02', '14:20', 'U'],
                  position=0, proof='printed_date_or_time', reason='Verified printed minutes')
    bundle = dict(source_digest='a'*64, ref='r', page=1, before_sha=fingerprint(page),
                  actions=[action], digest='b'*64,
                  printed=[dict(literal=['2020-06-02', '14:25', 'U'], bbox=[.1, .2, .3, .4])])
    return bundle, page, dict(page=dict(source_digest='a'*64), revision='v')


def test_machine_time_correction_preserves_original():
    b, page, view = example()
    entry, = revisions(b, page, view)
    result, statuses = apply_revisions(page, [dict(entry, status='active')], [], view)
    assert statuses[0]['status'] == 'active'
    event = result['entities'][0]
    assert event['value']['event_ts'] == '2020-06-02 14:25:00'
    assert event['base_value'] == page['entities'][0]['value']
    assert event['attribute_provenance']['time']['origin'] == 'documentary_verified'


@pytest.mark.parametrize('case', ['anchor', 'old', 'origin', 'keeper', 'direction', 'repeat', 'prior'])
def test_reject_unproved_revision(case):
    b, page, view = example()
    action = b['actions'][0]
    if case == 'anchor':
        b['printed'][0]['bbox'] = [.5, .2, .7, .4]
    if case == 'old':
        action['old'][1] = '14:23'
    if case == 'origin':
        page['entities'][0]['provenance']['origin'] = 'manual_integration'
        action['expected_entity'] = fingerprint(page['entities'][0])
        b['before_sha'] = fingerprint(page)
    if case == 'keeper':
        action.update(keeper_id='absent', proof='same_printed_occurrence')
    if case == 'direction':
        b['printed'][0]['literal'][2] = 'E'
    if case == 'repeat':
        b['printed'].append(dict(b['printed'][0], bbox=[.5, .2, .7, .4]))
    if case == 'prior':
        action['expected_entity'] = 'changed'
    with pytest.raises(ValueError):
        list(revisions(b, page, view))


@pytest.mark.parametrize('index', range(8))
def test_register_clone(tmp_path, index, monkeypatch):
    folder = os.environ.get('NURSIND_CORRECTION_CASES')
    if not folder:
        pytest.skip('External private correction cases not configured')
    root = Path(folder)
    case = json.loads((root / 'cases.json').read_bytes())[index]
    bundle = json.loads((root / case['receipt']).read_bytes())
    pdf = Path(case['pdf'])
    doc = bundle['ref'].rsplit('#p', 1)[0]
    lot = bundle['lot']
    dest = tmp_path / 'scope.sqlite'
    clone_document(Path(case['workspace']), dest, lot, doc)
    ws = Workspace(dest)

    def state():
        with ws.transaction() as db:
            return ws._revision(db), _guard(ws, db, lot, doc)

    rev, original = state()

    def apply(b=bundle, digest=case['digest']):
        return apply_correction(dest, b, pdf, evidence=root / case['evidence'],
                                approved_digest=digest, expected=rev)

    if case['hold']:
        with pytest.raises(ValueError, match='protected_repetition'):
            apply()
        assert state() == (rev, original)
        return
    with pytest.raises(ValueError, match='approval'):
        apply(digest='bad')
    if case.get('fault_test'):
        with monkeypatch.context() as change:
            publish = Workspace._project

            def fail(*args):
                publish(*args)
                raise RuntimeError('injected failure')

            change.setattr(Workspace, '_project', fail)
            with pytest.raises(RuntimeError, match='injected failure'):
                apply()
        assert state() == (rev, original)
    result = apply()
    assert result['status'] == 'APPLIED' and result['page_state'] == 'READY'
    assert result['count'] == len(bundle['actions'])
    assert apply()['status'] == 'UNCHANGED'
    assert state()[0] == rev + 1
    with pytest.raises(ValueError):
        rollback_correction(dest, case['digest'], expected=rev)
    assert rollback_correction(dest, case['digest'], expected=rev + 1)['status'] == 'ROLLED_BACK'
    assert rollback_correction(dest, case['digest'], expected=rev + 1)['status'] == 'UNCHANGED'
    assert state() == (rev + 2, original)
