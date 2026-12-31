"""Saved decisions may be replayed only at their exact scope, including KEEP rows."""
from hashlib import sha256
import json

import pytest

from core.workspace.documentary_additions import OPERATION, ORIGIN
from core.workspace.documentary_inventory import inventory_events
from core.workspace.documentary_supplement_evidence import evidence


def save(path, data):
    raw = json.dumps(data).encode()
    path.write_bytes(raw)
    return sha256(raw).hexdigest()


def prior():
    return dict(lot='lot', key='a' * 64 + '-1', identity='b' * 64,
                sources=[['id', 'history', ORIGIN, 1]],
                events={'old': dict(event_kind='E', date='2026-01-02', event_time_hhmm='08:00')})


def pending():
    return dict(ref='doc#p1', lot='lot', key='a' * 64 + '-1', identity='b' * 64,
                new=['2026-01-02', '17:00', 'U'], status='pending_add', operation='ADD',
                prior=[], local=[], other=[], target_id=None, expected_existing=0, after_count=1)


@pytest.mark.parametrize('bad', [
    None, 'duplicate', 'hash', 'manual', 'competing', 'key', 'bbox', 'history', 'unrelated',
    'prior_match', 'location', 'source_kind',
])
def test_positioned_witness(tmp_path, bad):
    original = dict(proposal_id='ev', before=None, date='2026-01-02', direction='U', time='17:00',
                    manual=bad == 'manual', existing_employee_matches=0, ref='doc#p1',
                    page=1, pdf_sha256='a' * 64)
    positioned = dict(original, bbox=[.1,.2,.3,.4], in_scope=True, current_count=1,
                      matches3997=int(bad == 'prior_match'), active_sources=[['history', ORIGIN, 1]],
                      current_sources=[['id', 'history', OPERATION, 1]])
    row = pending()
    if bad == 'source_kind':
        positioned['current_sources'][0][1] = 'manual'
    if bad == 'location':
        positioned['ref'] = 'another'
    if bad == 'key':
        row['identity'] = 'wrong'
    if bad == 'bbox':
        positioned['bbox'][0] = -1
    if bad == 'history':
        row['prior'] = ['deleted']
    if bad == 'unrelated':
        positioned['time'] = '18:00'
    a, b = tmp_path / 'original', tmp_path / 'located'
    proofs = {str(a): save(a, [original]), str(b): save(b, [positioned])}
    row['proof'] = [[str(a), 'ev'], [str(b), 'ev']]
    ledger = [row]
    if bad == 'competing':
        ledger.append(dict(row, status='hold_review'))
    if bad == 'duplicate':
        proofs[str(a)] = save(a, [original, original])
    manifest = dict(publication='HOLD_ONLY', apply=False, revision=10,
                    proofs_sha256=save(tmp_path / 'proofs.json', proofs),
                    backup_sha256=save(tmp_path / 'backup.json', {'doc#p1': prior()}),
                    ledger_sha256=save(tmp_path / 'ledger.json', ledger))
    path = tmp_path / 'manifest.json'
    digest = save(path, manifest)
    if bad == 'hash':
        a.write_bytes(b'[]')
    if bad:
        with pytest.raises(ValueError):
            evidence(path, digest, 'doc#p1', None)
    else:
        rev, previous, events, _ = evidence(path, digest, 'doc#p1', None)
        assert rev == 10 and previous == prior()
        assert events[0]['pdf_anchor']['bbox'] == positioned['bbox']
        assert events[0]['evidence_sha256'] == list(proofs.values())


@pytest.mark.parametrize('bad', [
    None, 'conflict', 'missing', 'keep', 'wrong_time', 'incomplete', 'slot', 'duplicate', 'partial',
])
def test_crosslinked_calendar(tmp_path, bad):
    anchor = dict(source_digest='a' * 64, page=1, bbox=[.4,.2,.5,.4],
                  coordinate_space='pdf_rendered_normalized_top_left')
    calendar = {f'2026-01-{i:02}': [] for i in range(1,32)}
    calendar['2026-01-02'] = [
        dict(action='KEEP', slot=1, event_id='old', visual='E0800'),
        dict(action='CANDIDATE_ONLY', slot=2, visual='U1700', pdf_anchor=anchor)]
    if bad == 'missing':
        calendar.pop('2026-01-01')
    if bad == 'keep':
        calendar['2026-01-02'][0]['visual'] = 'E0810'
    if bad == 'duplicate':
        calendar['2026-01-02'][0]['slot'] = 2
    if bad == 'incomplete':
        calendar['2026-01-03'] = [dict(action='UNREADABLE', slot=3)]
    counts = dict(proposed=1, existing=1, printed=2, unreadable=0, weak_existing=0,
                  midnight=0, potential_complete=bad != 'partial')
    page = dict(ref='doc#p1', period='2026-01', aliases=[['lot','doc#p1']],
                sources=[[*prior()['sources'][0], 'digest']], counts=counts)
    path, original, conflicts = (tmp_path / name for name in ('batch', 'calendar', 'conflicts'))
    inventory = dict(page, number=1, calendar=calendar, period_header_verified=True)
    digest = save(original, dict(pages=[inventory], sha256='a' * 64, lot='lot'))
    items = [dict(page=1 if bad == 'conflict' else 2, action='CANDIDATE_ONLY')]
    conflicts_digest = save(conflicts, dict(items=items, count={'CANDIDATE_ONLY': 1}, inventory=digest))
    event = dict(timestamp='2026-01-02 17:00:00', direction='U', pdf_anchor=anchor, slot=2)
    if bad == 'wrong_time':
        event['timestamp'] = '2026-01-02 18:00:00'
    if bad == 'slot':
        event['slot'] = 3
    proof = save(path, dict(pages=[dict(page, page=1, events=[event])], lot='lot',
                            source_digest='a' * 64, inventory_sha256=digest))
    row = dict(pending(), proof=[[str(path), [1, 0]]])

    def build():
        return inventory_events([row], {str(path): proof}, prior(), calendar=original,
                                conflicts=conflicts, conflicts_sha256=conflicts_digest)
    if bad:
        with pytest.raises(ValueError):
            build()
    else:
        events, old = build()
        assert old == 'digest' and events[0]['pdf_anchor'] == anchor
