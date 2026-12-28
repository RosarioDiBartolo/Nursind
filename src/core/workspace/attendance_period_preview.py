"""Exact-page, source-bound materialization artifacts; no operational writer."""
from collections import Counter
from contextlib import closing
import json
from pathlib import Path

from core.documents.pdf_sources import PDFSources
from core.drive.io_json import write_json
from core.pipeline.fingerprints import code_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.workspace import global_parser_replay as replay
from core.workspace.attendance_discovery import journal_directory
from core.workspace.attendance_materialization import materialize_period
from core.workspace.attendance_preview import raster, policy
from core.workspace.canonical_page_state import stored_page_state
from core.workspace.page_state_storage import source_history, archive_history


def producer():
    root=Path(__file__).parent
    return fingerprint([policy(),code_digest([root/name for name in (
        'attendance_period_preview.py','attendance_materialization.py','attendance_period_evidence.py')])])


def report_path(workspace,revision,lot,ref):
    return Path(workspace).resolve().parent/'diagnostics'/'attendance-period-preview'/str(revision)/producer()/(fingerprint([lot,ref])+'.json')


def build(workspace,lot,ref):
    workspace=Path(workspace).resolve()
    with progress_operation('Attendance period preview | exact page | no OCR',total=3) as progress:
        with closing(replay.ro(workspace)) as db:
            db.execute('BEGIN')
            revision=replay.revision(db)
            raw=db.execute('select p.doc,d.payload,q.payload from pages p join detail_projection d using(lot,ref) join explorer_projection q using(lot,ref) where p.lot=? and p.ref=? and q.stage=?',(lot,ref,'effective')).fetchone()
            replay.need(raw is not None,'unknown_page')
            document,detail,projection=raw
            page=replay.unpack(detail)['page']
            row=json.loads(projection)
            state=stored_page_state(row,'effective')
            with closing(replay.ro(journal_directory(workspace,revision)/'journal.sqlite')) as journal:
                scope=journal.execute('select kind,status from source_scope where lot=? and ref=?',(lot,ref)).fetchone()
                replay.need(scope is not None and tuple(scope)==('scan','ELIGIBLE_SOURCE_CENSUS'),'source_scope_hold')
            history=source_history(db,lot,document)
            has_archive=db.execute("select 1 from sqlite_master where name='canonical_review_history'").fetchone()
            archived=archive_history(db,lot,document) if has_archive else {}
            protected=bool(history.get(None) or history.get(ref) or archived.get(ref,('',))[0]=='REVIEWED' or row['diagnostic_only'])
            admission='HOLD_REVIEW_PROTECTED' if protected else 'HOLD_CANONICAL_ELIGIBILITY' if not row['operational_queue_eligible'] else 'REQUIRES_INDEPENDENT_VALIDATION'
            if admission=='REQUIRES_INDEPENDENT_VALIDATION' and not has_archive:
                admission='HOLD_HISTORY_UNVERIFIED'
            identity=dict(revision=revision,lot=lot,ref=ref,baseline=fingerprint(page),policy=producer())
            output=report_path(workspace,revision,lot,ref)
            progress.phase('Attendance period preview | verify source and physical frame',total=1)
            digest=page['integration_context']['page']['source_digest']
            pdf=PDFSources(workspace.parent/'sources').resolve(digest)
            replay.need(pdf is not None,'source_pdf_unavailable')
            try:
                image=raster(pdf,page['integration_context']['spatial_context'])
                frame_hold=None
            except ValueError as exc:
                image=None
                frame_hold=str(exc) if str(exc).replace('_','').isalnum() else 'frame_unverified'
            progress.advance()
            progress.phase('Attendance period preview | reconcile existing targets',total=1)
            try:
                result=(dict(status='HOLD',reason=frame_hold,candidate=page,proposals=[],added=0,removed=0,duplicates=0,
                             evidence=dict(status='UNAVAILABLE',reason=frame_hold)) if frame_hold else materialize_period(page))
            except Exception:
                if image is not None:
                    image.close()
                raise
            before={g['gap_id']:g for g in page['gaps']}
            transitions=Counter((g['type'],before[g['gap_id']]['status'],g['status'])
                                for g in result['candidate']['gaps'] if g['gap_id'] in before and before[g['gap_id']]['status']!=g['status'])
            result.update(identity=identity,source_digest=digest,publication='PROPOSAL_ONLY',
                          coverage_complete_claimed=False,admission=admission,canonical_state=state,
                          proposed_canonical_state=None,protected=protected,
                          gap_transitions=[dict(type=t,before=a,after=b,count=n) for (t,a,b),n in sorted(transitions.items())])
            result['candidate_digest']=fingerprint(result['candidate'])
            result['receipt_sha256']=fingerprint(result)
            progress.advance()
        progress.phase('Attendance period preview | publish isolated artifacts',total=1)
        with closing(replay.ro(workspace)) as live:
            replay.need(replay.revision(live)==revision,'workspace_revision_changed')
        output.parent.mkdir(parents=True,exist_ok=True)
        if image is not None:
            try:
                image.save(output.with_suffix('.png'))
            finally:
                image.close()
        write_json(str(output),result)
        progress.advance()
        progress.finish(status='success' if result['status']=='CANDIDATE' else 'partial',details=f"status={result['status']} added={result['added']} removed={result['removed']} admission={admission} report={output}")
        return result,output


def summary(workspace,revision,lot,ref,page):
    path=report_path(workspace,revision,lot,ref)
    if not path.is_file():
        return None
    if path.is_symlink() or path.stat().st_size>16*1024*1024:
        return dict(status='UNAVAILABLE')
    report=json.loads(path.read_bytes())
    if (report.get('receipt_sha256')!=fingerprint({k:v for k,v in report.items() if k!='receipt_sha256'})
            or report.get('candidate_digest')!=fingerprint(report.get('candidate'))
            or report.get('publication')!='PROPOSAL_ONLY'):
        return dict(status='UNAVAILABLE')
    identity=report.get('identity',{})
    if identity!=dict(revision=revision,lot=lot,ref=ref,baseline=fingerprint(page),policy=producer()):
        return dict(status='STALE')
    return {k:report[k] for k in ('status','reason','added','removed','duplicates','admission','protected','gap_transitions','publication','proposed_canonical_state')}
