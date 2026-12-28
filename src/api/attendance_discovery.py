"""Expose only fresh, source-bound scan expectations for the selected page."""
from contextlib import closing
import json
import sqlite3

from core.pipeline.fingerprints import fingerprint
from core.workspace.attendance_preview import policy
from core.workspace.attendance_discovery import journal_directory
from core.workspace.global_parser_replay import ro, unpack


def summary(workspace, live, revision, lot, ref):
    base = dict(publication='PROPOSAL_ONLY',coverage_complete_claimed=False)
    path = journal_directory(workspace,revision)/'journal.sqlite'
    if not path.is_file():
        return dict(base,status='NOT_RUN')
    try:
        if path.is_symlink() or path.resolve()!=path:
            return dict(base,status='UNAVAILABLE')
        with closing(ro(path)) as db:
            raw = db.execute("select value from meta where key='identity'").fetchone()
            identity = json.loads(raw[0]) if raw else {}
            if identity.get('policy')!=policy() or identity.get('revision')!=revision:
                return dict(base,status='STALE')
            row = db.execute('select g.payload from groups g join pages p on p.group_id=g.id where p.lot=? and p.ref=?',(lot,ref)).fetchone()
            if row is None:
                return dict(base,status='NOT_RUN')
            # Use the same bounded decoder as the other diagnostics API.
            from api.coverage_diagnostics import unpack as bounded_unpack
            data = bounded_unpack(row[0])
            if not 1<=len(data['baseline'])<=1000:
                return dict(base,status='UNAVAILABLE')
            for other,digest in data['baseline'].items():
                current = live.execute('select payload from detail_projection where lot=? and ref=?',(lot,other)).fetchone()
                if current is None or fingerprint(unpack(current[0])['page'])!=digest:
                    return dict(base,status='STALE')
            expectations = data['expectations']
            # Restrict the transport to the selected page's monthly groups;
            # the producer still evaluates the full person history.
            expectations = dict(expectations,months=[m for m in expectations['months'] if ref in m['refs']],
                                pairing=[p for p in expectations['pairing'] if ref in p['refs']])
            return dict(base,status='PARTIAL' if data.get('held_pages') else 'COMPLETE',expectations=expectations,pages=[],
                        canonical_state=data['states'].get(ref),scope='all_non_native_pages')
    except (OSError,ValueError,TypeError,KeyError,sqlite3.Error):
        return dict(base,status='UNAVAILABLE')
