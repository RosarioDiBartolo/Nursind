"""Atomic coverage reports derived only from this invocation's selected lots."""
from collections import Counter
import logging
from time import monotonic

from core.drive.io_json import write_json
from core.pipeline.progress import has_stage_monitor

logger = logging.getLogger(__name__)
COUNTS = ('included', 'available', 'new', 'reused', 'missing', 'failed', 'retries',
          'downloads', 'bytes_transferred', 'repaired')


def publish(root, status, started, stats, hashes, errors, **details):
    path = root / 'collect_pdfs/report.json'
    stats.update(unique_pdfs=len(hashes), bytes_on_disk=sum(hashes.values()))
    known = stats['included'] is not None
    coverage = stats['available'] / stats['included'] if stats['included'] else None
    report = dict(status=status, stats=stats, empty=known and not stats['included'], coverage=coverage,
                  errors=dict(errors), pdf_sizes=hashes, duration_seconds=round(monotonic()-started, 3),
                  report=str(path), **details)
    write_json(str(path), report)
    if not has_stage_monitor():
        logger.log(logging.INFO if status == 'ok' else logging.WARNING,
                   'Collect PDF | %s | disponibili=%s/%s | nuovi=%d riusi=%d mancanti=%s errori=%s '
                   'retry=%d byte=%d | durata=%.1fs | report=%s',
                   status, stats['available'], stats['included'], stats['new'], stats['reused'],
                   stats['missing'], dict(errors), stats['retries'], stats['bytes_transferred'],
                   report['duration_seconds'], path)
    return report


def blocked(root, started, code):
    stats = dict.fromkeys(COUNTS, 0)
    stats.update(included=None, missing=None)
    return publish(root, 'warning', started, stats, {}, {code: 1}, inventory_revision=None)


def block_report(run, roots, results, started):
    totals = Counter(dict.fromkeys(COUNTS, 0))
    hashes, lots, errors = {}, {}, Counter()
    status, unknown = 'ok', False
    for lot in roots:
        outcomes = results.get(lot, {}).get('outcomes', [])
        report = next((o['collection'] for o in outcomes if 'collection' in o), None)
        if not report:
            unknown = True
            errors['not_collected'] += 1
            lots[lot] = dict(status='not_collected')
            if status == 'ok':
                status = 'warning'
            continue
        if status != 'interrupted' and report['status'] != 'ok':
            status = report['status']
        unknown |= report['stats']['included'] is None
        totals.update({k: report['stats'][k] or 0 for k in COUNTS})
        hashes.update(report['pdf_sizes'])
        errors.update(report['errors'])
        lots[lot] = {k: v for k,v in report.items() if k != 'pdf_sizes'}
    stats = dict(totals)
    if unknown:
        stats.update(included=None, missing=None)
    return publish(run, status, started, stats, hashes, errors, lots=lots)
