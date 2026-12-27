"""Summarize committed isolated replay receipts without opening live Workspace."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import sqlite3
import zlib


def summarize(path):
    with sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True) as db:
        db.row_factory = sqlite3.Row
        db.execute('BEGIN')
        identity = json.loads(db.execute("SELECT value FROM meta WHERE key='identity'").fetchone()[0])
        counts = Counter()
        by_lot = defaultdict(Counter)
        origin = Counter()
        holds = Counter()
        for row in db.execute('SELECT lot,status,pages,receipt,seconds FROM documents'):
            receipt = json.loads(zlib.decompress(row['receipt']))
            c = by_lot[row['lot']]
            c['documents'] += 1
            c['pages'] += row['pages']
            c['seconds'] += row['seconds']
            if row['status'] != 'REPLAYED':
                c['hold_documents'] += 1
                c['hold_pages'] += row['pages']
                holds[receipt.get('reason') or 'unknown'] += 1
                continue
            c['replayed_pages'] += row['pages']
            for page in receipt['receipts']:
                origin[(page.get('origin') or {}).get('parser_version') or 'unrecorded'] += 1
                for stage in ('parsed', 'effective'):
                    d = page[stage]
                    for field in ('before', 'after', 'added_occurrences', 'removed_occurrences'):
                        c[f'{stage}_{field}'] += d[field]
                    for field in ('added_ids','removed_ids','changed_ids','semantic_changed_ids'):
                        c[f'{stage}_{field}'] += len(d[field])
                    c[f'{stage}_pages_with_gap_changes'] += d['gap_before'] != d['gap_after']
                    c[f'{stage}_pages_with_state_changes'] += d['state_before'] != d['state_after']
                a,b = page['ai_before'],page['ai_after']
                c['ai_observed_before'] += a['observed_ai']
                c['ai_observed_after'] += b['observed_ai']
                c['ai_represented_before'] += a['represented']
                c['ai_represented_after'] += b['represented']
                c['pages_ai_representation_reduced'] += b['represented'] < a['represented']
                c['delivery_before'] += bool(page['delivery_before'])
                c['delivery_after'] += bool(page['delivery_after'])
                c['source_bearing_pages'] += bool(page['sources'])
                d = page['effective']
                c['source_bearing_effective_changes'] += bool(page['sources']) and bool(d['removed_ids'] or d['semantic_changed_ids'])
        for c in by_lot.values():
            counts.update(c)
        return {'identity': identity, 'totals': dict(counts), 'by_lot': by_lot,
                'old_parser_version_pages': origin, 'hold_reasons': holds,
                'complete': counts['pages'] == identity['pages'] and counts['documents'] == identity['documents'],
                'publication': 'PROPOSAL_ONLY'}

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('sidecar', nargs='+', type=Path)
    args = parser.parse_args()
    print(json.dumps({str(p):summarize(p) for p in args.sidecar}, ensure_ascii=False, indent=2))
