"""Stage an archived attendance proposal in the existing protected review workflow.

No OCR, approval, activation or operational write. The existing per-item visual
review, admission, backup and rollback services remain the publication owners.
"""
from contextlib import closing
from copy import deepcopy
import json
from pathlib import Path

from core.documents.checkpoint_runtime import resolve_document
from core.drive.io_json import write_json
from core.events.extraction.ocr_recovery_overlay import load_approved
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.workspace import global_parser_replay as replay
from core.workspace.attendance_preview import policy, report_path, SCHEMA
from core.workspace.composition import compose
from core.workspace.page_reprocess import snapshot, compare, SCHEMA as REVIEW_SCHEMA
from core.workspace.page_state_storage import source_history, archive_history


def stage_review(manager, request):
    if (set(request)!={'lot','ref','expected_revision','attendance_preview'}
            or request['attendance_preview'] is not True or type(request['expected_revision']) is not int):
        raise ValueError('invalid_attendance_review_request')
    lot, ref, revision = request['lot'],request['ref'],request['expected_revision']
    with progress_operation('Attendance review | stage exact page | no OCR',total=3) as progress:
        progress.phase('Attendance review | verify immutable baseline',total=1)
        base = snapshot(manager.workspace,lot,ref,revision)
        document = base['doc']['document_id']
        path = report_path(manager.workspace.path,revision,lot,document)
        replay.need(path.is_file() and not path.is_symlink() and path.stat().st_size<=128*1024*1024,'attendance_preview_unavailable')
        report = json.loads(path.read_bytes())
        replay.need(report.get('schema')==SCHEMA and report.get('status')=='COMPLETE'
                    and report.get('policy')==policy() and report.get('revision')==revision
                    and report.get('lot')==lot and report.get('document')==document
                    and ref in report.get('selected',[]) and report.get('publication')=='PROPOSAL_ONLY'
                    and fingerprint(report['candidate'])==report['candidate_digest'],'attendance_preview_stale')
        with closing(replay.ro(manager.workspace.path)) as db:
            db.execute('BEGIN')
            replay.need(replay.revision(db)==revision,'attendance_review_revision_changed')
            history = source_history(db,lot,document)
            archived = archive_history(db,lot,document) if db.execute("select 1 from sqlite_master where name='canonical_review_history'").fetchone() else {}
            replay.need(not history.get(None) and not history.get(ref)
                        and archived.get(ref,('',))[0]!='REVIEWED','attendance_review_protected')
            actual = {r[0]:fingerprint(replay.unpack(r[1])) for r in db.execute(
                'select d.ref,d.payload from detail_projection d join pages p on p.lot=d.lot and p.ref=d.ref where p.lot=? and p.doc=?',(lot,document))}
            replay.need(actual==report['baseline'] and fingerprint(base['sources'])==report['sources_digest'],'attendance_review_baseline_changed')
        root = manager.catalog.lots[lot]
        old = base['detail']['parsed']
        number = int(old['page_record']['page_no'])
        source = resolve_document(root,old['page_record']['source_file_id'])
        replay.need(file_digest(source['pdf'])==report['source_digest']==base['doc']['source_digest'],'attendance_review_source_changed')
        entries = load_approved(root,lot).get(old['page_record']['source_file_id'],[])
        replay.need(not entries,'attendance_review_overlay_requires_migration')
        progress.advance()
        progress.phase('Attendance review | compose one selected page',total=1)
        candidate = deepcopy(base['doc'])
        replacement, = [p for p in report['candidate']['pages'] if p['page_ref']==ref]
        candidate['pages'] = [deepcopy(replacement) if p['page_ref']==ref else p for p in candidate['pages']]
        manifest = dict(base['manifest'],document_hashes={document:fingerprint(candidate)})
        effective = compose([candidate],manifest,base['sources'],build_report=False)
        status, summary = compare(base,candidate,effective,ref)
        # Catalogue rows retain a compact run descriptor. Recover only the
        # configuration whose fingerprint is already sealed by the producer.
        config = {'max_unmatched_examples_per_file':0}
        run = dict(replay.current_parser(),**replacement['page_record']['parser_run'],
                   config=config,status='complete')
        replay.need(run['parser_fingerprint']==fingerprint([replay.current_parser(),config]),'attendance_review_parser_changed')
        layout = replacement['integration_context']['spatial_context']
        q = dict(lot=lot,ref=ref,doc=Path(document).name,page=number,expected_revision=revision)
        identity = dict(request=q,source=report['source_digest'],raw=file_digest(source['document']),
            parsed=fingerprint(base['doc']),sources=base['source_rows_digest'],overlay=fingerprint(entries),
            parser=replay.current_parser(),parser_config=run['config'],schema=REVIEW_SCHEMA,
            attendance_signature=report['signature'],attendance_policy=report['policy'])
        job = fingerprint(identity)
        proof = dict(schema=REVIEW_SCHEMA,identity=identity,run=run,candidate=candidate,
            raw_layout=layout,layout=layout,proposals=[],summary=summary,
            effective_preview=next(p for p in effective['documents'][0]['pages'] if p['page_ref']==ref),
            decisions=[d for d in effective['decisions'] if d['page_ref']==ref],
            attendance=dict(signature=report['signature'],medium=report.get('medium',{}).get(ref),
                            regional_ocr_requested=False))
        proof['checksum'] = fingerprint(proof)
        progress.advance()
        progress.phase('Attendance review | publish review proposal only',total=1)
        latest = snapshot(manager.workspace,lot,ref,revision)
        replay.need(fingerprint(latest['doc'])==identity['parsed'] and latest['source_rows_digest']==identity['sources']
                    and report['policy']==policy(),'attendance_review_baseline_changed')
        with manager.lock:
            folder = manager._folder(job)
            if (folder/'status.json').is_file():
                progress.finish(details=f'reused=1 newly_processed=0 job={job}')
                return manager.get(job)
            folder.mkdir(parents=True,exist_ok=True)
            write_json(str(folder/'identity.json'),identity)
            write_json(str(folder/'proposal.json'),proof)
            state = manager._update(folder,{},job_id=job,status=status,phase='complete',progress=100,
                                    publication='shadow',summary=summary,error=None,proposal_ref=job)
        progress.advance()
        progress.finish(details=f'staged=1 published_live=0 job={job} report={folder / "proposal.json"}')
        return state
