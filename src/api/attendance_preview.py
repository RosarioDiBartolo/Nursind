"""Read an exact, bounded proposal receipt; never run recovery from an HTTP GET."""
import json

from core.pipeline.fingerprints import fingerprint, file_digest
from core.workspace import attendance_preview as preview
from core.workspace.global_parser_replay import Workspace, unpack


def summary(workspace, db, revision, lot, document):
    base = dict(publication='PROPOSAL_ONLY', coverage_complete_claimed=False)
    path = preview.report_path(workspace, revision, lot, document)
    if not path.is_file():
        return dict(base, status='NOT_RUN')
    try:
        index = path.with_suffix('.index.json')
        display = index if index.is_file() else path
        if (path.is_symlink() or path.resolve()!=path or display.is_symlink()
                or display.resolve()!=display or display.stat().st_size>16*1024*1024):
            return dict(base, status='UNAVAILABLE')
        report = json.loads(display.read_bytes())
        if display==index and report.get('source_report_sha256')!=file_digest(path):
            return dict(base,status='STALE')
        if (report['schema']!=preview.SCHEMA or report['policy']!=preview.policy()
                or report['revision']!=revision or report['lot']!=lot or report['document']!=document
                or report['publication']!='PROPOSAL_ONLY' or report['coverage_complete_claimed'] is not False):
            return dict(base, status='STALE')
        rows = db.execute('select d.ref,d.payload from pages p join detail_projection d on p.lot=d.lot and p.ref=d.ref where p.lot=? and p.doc=? limit ?',
                          (lot, document, preview.MAX_PAGES+1)).fetchall()
        if not rows or len(rows)>preview.MAX_PAGES:
            return dict(base, status='UNAVAILABLE')
        actual = {r[0]:fingerprint(unpack(r[1])) for r in rows}
        if actual!=report['baseline'] or report['sources_digest']!=fingerprint(Workspace._sources(None, db, lot, document)):
            return dict(base, status='STALE')
        pages = []
        for page in report['pages']:
            delta = page['delta']
            before = {g['gap_id']:g['status'] for g in page['gaps_before']}
            after = {g['gap_id']:g['status'] for g in page['gaps_after']}
            pages.append(dict(ref=page['ref'], before=delta['before'], after=delta['after'],
                              medium_events=page.get('medium_delta',{}).get('after') if page.get('medium_delta') else None,
                              added=delta['added_occurrences'], removed=delta['removed_occurrences'],
                              gaps_changed=sum(before.get(k)!=v for k,v in after.items()),
                              open=sum(s=='OPEN' for s in after.values())))
        return dict(base, status=report['status'], counts=report['counts'], pages=pages,
                    expectations=report['expectations'],selected=report['selected'],revision=revision)
    except (OSError, ValueError, KeyError, TypeError):
        return dict(base, status='UNAVAILABLE')
