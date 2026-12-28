"""Expose only fresh, source-bound scan expectations for the selected page."""
from contextlib import closing
import json
import sqlite3

from core.pipeline.fingerprints import fingerprint
from core.workspace.attendance_preview import policy
from core.workspace.attendance_discovery import journal_directory
from core.workspace.global_parser_replay import ro, unpack
from api.attendance_navigation import with_page_links
from core.workspace.attendance_period_evidence import assess_period
from core.workspace.attendance_period_preview import summary as materialization_summary
from core.workspace.attendance_blank_summary import summary as blank_summary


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
            selected_page=None
            for other,digest in data['baseline'].items():
                current = live.execute('select payload from detail_projection where lot=? and ref=?',(lot,other)).fetchone()
                current_page=unpack(current[0])['page'] if current else None
                if current_page is None or fingerprint(current_page)!=digest:
                    return dict(base,status='STALE')
                if other==ref:
                    selected_page=current_page
            expectations = data['expectations']
            # Restrict the transport to the selected page's monthly groups;
            # the producer still evaluates the full person history.
            expectations = dict(expectations,months=[m for m in expectations['months'] if ref in m['refs']],
                                pairing=[p for p in expectations['pairing'] if ref in p['refs']])
            expectations = with_page_links(live,lot,expectations)
            scope=dict(kind='unknown',status='HOLD',reason='source_scope_not_audited')
            if db.execute("select 1 from sqlite_master where name='source_scope'").fetchone():
                source=db.execute('select kind,status,reason from source_scope where lot=? and ref=?',(lot,ref)).fetchone()
                if source:
                    scope=dict(source)
            evidence=(assess_period(selected_page) if selected_page and ref in data['states'] and scope['status']=='ELIGIBLE_SOURCE_CENSUS'
                      else dict(status='UNAVAILABLE',reason='source_scope_hold',suggested_period=None,rows=[],witnesses=[],publication='PROPOSAL_ONLY'))
            materialization=materialization_summary(workspace,revision,lot,ref,selected_page) if selected_page else None
            blank_content=blank_summary(workspace,revision,lot,ref,selected_page) if selected_page and scope['kind']=='no_text_no_image' else None
            return dict(base,status='PARTIAL' if data.get('held_pages') or (scope and scope['status']=='HOLD') else 'COMPLETE',expectations=expectations,pages=[],source_scope=scope,period_evidence=evidence,materialization=materialization,blank_content=blank_content,
                        canonical_state=data['states'].get(ref),scope='all_non_native_pages')
    except (OSError,ValueError,TypeError,KeyError,sqlite3.Error):
        return dict(base,status='UNAVAILABLE')
