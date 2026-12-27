"""Focused tests for the historical-only Codex/Luna/Terra adapter."""
from collections import Counter
import hashlib
from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src' / 'scripts'))
from audit_diagnostic_supplement import compare, key, symptoms, verified_packet


def reading(d='2023-12-01', t='07:51', direction='E', **extras):
    return dict(date=d, time=t, direction=direction, low='False', marker='False') | extras


def test_literal_multiset_reservations_cannot_inflate_clean_matches():
    r = reading()
    k = key(r)
    ref = Counter({k:2})
    missing = Counter({k:1})
    comp = compare(ref, missing, [r, r | {'marker':'True'}, r | {'low':'True'}])
    assert comp['matches'] == Counter({k:2})
    assert comp['matches_without_reservation'] == Counter({k:1})
    assert comp['missing_effective_matches_without_reservation'] == Counter({k:1})
    assert comp['model_extra_vs_reference'] == Counter({k:1})


@pytest.mark.parametrize('bad', [
    reading('2023-02-29'), reading(None), reading(t='24:00'),
    reading(t='7:51'), reading(direction='?'), reading(t='07:5x')
])
def test_fragments_and_unproved_dates_never_become_literals(bad):
    assert key(bad) is None


def test_manifest_requires_exact_membership_and_content(tmp_path):
    payload = b'unchanged evidence'
    h = hashlib.sha256(payload).hexdigest()
    (tmp_path/'data.json').write_bytes(payload)
    (tmp_path/'SHA256SUMS.txt').write_text(f'{h}  data.json\n')
    files, meta = verified_packet(tmp_path, {'data.json'})
    assert files == {'data.json':payload} and meta['files']['data.json'] == h
    with pytest.raises(ValueError, match='incomplete'):
        verified_packet(tmp_path, {'data.json','missing.csv'})
    (tmp_path/'data.json').write_bytes(b'changed')
    with pytest.raises(ValueError, match='checksum'):
        verified_packet(tmp_path, {'data.json'})


def test_decade_signature_is_only_candidate_not_auto_update():
    r = reading(index=3, status='lettura_completa', effective=False, qualifier='')
    unmatched = [reading('2023-12-11', multiplicity=1),
                 reading('2023-11-11', multiplicity=1)]
    page = dict(original_page_kind='events_table', additional_clockwise_degrees=0)
    result = symptoms(page, [r], unmatched, {}, [])
    assert result['DIAG_DAY_DECADE_CONFLICT']['status'] == 'POTENTIAL_ONLY'
    assert len(result['DIAG_DAY_DECADE_CONFLICT']['evidence']) == 1
    assert result['DIAG_DAY_DECADE_CONFLICT']['evidence'][0]['reading_index'] == 3
