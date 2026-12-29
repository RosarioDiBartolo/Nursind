"""Page-scoped display records only. Never return an integration packet."""
from contextlib import closing
from functools import lru_cache
import hashlib
import json
import sqlite3
import zlib

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace.global_parser_replay import need, unpack
from api.inspector_frozen import frozen

PLAN = 'deterministic-recovery-plan-20261229'
C1 = '66971af19cccb8b2fbf729d19dcecfbf19b612f4624f35e1e89fe515553bcf6e'
E1 = 'ac03294a42b6aa46e209ba0acded37053fd166122c9d4af6008cda03288c5488'


@lru_cache(maxsize=2)
def sealed(raw, digest):
    need(hashlib.sha256(raw).hexdigest() == digest, 'report_digest_mismatch')
    return json.loads(raw)


def trial(snapshot, reading, detail):
    packet = snapshot['packet']
    if packet['ref'] != reading['ref']:
        return None
    need(snapshot['trial_only'] is True and snapshot['approval'] is None
            and snapshot['status'] == 'HOLD_HISTORY' and snapshot['publication'] == 'PROPOSAL_ONLY'
            and snapshot['lot'] == reading['lot'] and packet['page'] == reading['page']
            and packet['source_digest'] == reading['source_sha256']
            and packet['baseline_detail'] == fingerprint(detail), 'trial_mismatch')
    words = {w['id']: w['bbox'] for w in reading.get('items', []) if w['kind'] == 'words'}
    proposed = []
    for event in packet['events']:
        anchor = event['medium_anchor']
        valid = (event['receipt'] == reading.get('receipt_sha256')
                 and reading.get('rotation_ccw') == 0
                 and anchor['layout_revision'] == reading.get('layout_revision')
                 and anchor['boxes'] == event['pdf_anchor']['parts']
                 == [words.get(f'word:{i}') for i in anchor['word_indices']])
        proposed.append(dict(id=event['candidate_event'], timestamp=event['timestamp'],
                             direction=event['direction'], boxes=anchor['boxes'] if valid else []))
    return dict(status=snapshot['status'], trial_only=True, existing=[x['id'] for x in snapshot['existing']],
                proposed=proposed, gaps=[dict(id=g['gap_id'], rule=g['resolution_method'],
                                              depends_on=g['depends_on']) for g in packet['proofs']],
                open_before=snapshot['result']['before']['open'],
                open_after=sum(g['status'] == 'OPEN' for g in snapshot['gaps']))


def expectations(report, reading, layout_id):
    for page in report['pages']:
        if page['physical'] != [reading['source_sha256'], reading['page']]:
            continue
        for record in page['sources']:
            identity = record['identity']
            if identity['page_ref'] != reading['ref'] or identity['source_digest'] != reading['source_sha256']:
                continue
            medium = record['source'] == 'medium'
            aligned = identity['layout_revision'] == (reading.get('layout_revision') if medium else layout_id)
            if medium:
                aligned = aligned and record['receipt'] == reading.get('receipt_sha256')
            yield dict(source=record['source'], layout=identity['layout_revision'], aligned=aligned,
                       summary=record['summary'], rows=record.get('rows', record.get('corroborated', [])),
                       searches=[{k: row.get(k) for k in ('search_id', 'line_id', 'lane_id', 'expected_date',
                                                          'reason', 'status', 'search_bbox')}
                                 for row in record.get('searches', []) if row['kind'] == 'expected_punch_lane'])


def display(workspace, reading, connect):
    root = workspace.parent / 'diagnostics' / PLAN
    result = dict(reports=[], warnings=[])
    with progress_operation(f"Inspector | fonti rev={reading['workspace_revision']} p={reading['page']}", total=1) as op:
        op.set_activity('Verifica pagina e letture salvate')
        try:
            with closing(connect(workspace)) as db:
                row = db.execute('SELECT payload FROM detail_projection WHERE lot=? AND ref=?',
                                 (reading['lot'], reading['ref'])).fetchone()
                detail = unpack(row[0])
            page = detail['page']
            context = page['integration_context']
            layout = context['spatial_context']
            layout_id = fingerprint(layout)
            need(page['page_ref'] == reading['ref'] and context['page']['source_digest'] == reading['source_sha256']
                 and layout['page_no'] == reading['page'] and page['geometry']['layout_revision'] == layout_id,
                 'layout_mismatch')
            result.update(layout=layout_id, words=layout['words'], lines=layout['lines'],
                          parser=context['page'].get('parser_id'))
        except (sqlite3.Error, ValueError, TypeError, KeyError, OSError, zlib.error):
            op.finish(status='partial', details='GET layout unavailable applied=0')
            return dict(warnings=['Layout pubblicato non verificabile'])
        op.set_activity('E2-W | lettura diagnostica per documento')
        result['frozen'] = frozen(root, reading, layout_id)
        if result['frozen']['status'] == 'UNAVAILABLE':
            result['warnings'].append('E2-W non disponibile o non verificabile')
        if str(reading['workspace_revision']) == '3563':
            for name, digest in [('OP-C1-preview', C1), ('OP-E1-report', E1)]:
                try:
                    path = root / (name + '.json')
                    need(path.resolve() == path and path.stat().st_size <= 4 * 1024 * 1024, 'invalid_report')
                    record = sealed(path.read_bytes(), digest)
                    if digest == C1:
                        result['trial'] = trial(record, reading, detail)
                    else:
                        result['reports'] = list(expectations(record, reading, layout_id))
                except (OSError, ValueError, KeyError, TypeError):
                    result['warnings'].append(name + ' non verificabile')
        op.advance()
        op.finish(status='partial' if result['warnings'] else 'success',
                  details=f"GET reports={len(result['reports'])} trial={int(bool(result.get('trial')))} applied=0")
    return result
