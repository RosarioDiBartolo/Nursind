"""One bounded, resumable pass over eligible Medium arrivals; no resident worker."""
from collections import defaultdict
from contextlib import closing
import json
from pathlib import Path
from time import monotonic

from core.drive.io_json import write_json
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace import global_parser_replay as replay
from core.workspace.attendance_medium import archive_index, eligible
from core.workspace.attendance_preview import build_preview, policy, MAX_PAGES


def run_pass(workspace, archive, *, limit=3, detached_audit=None, plan_only=False, document_keys=None):
    if not 1<=limit<=10:
        raise ValueError('document_limit_must_be_one_to_ten')
    workspace = Path(workspace).resolve()
    root, inventory, exclusions = archive_index(archive)
    started = monotonic()
    with progress_operation('Attendance queue | Medium receipts | single worker') as progress:
        progress.phase('Attendance queue | discover eligible archived pages')
        available = {(sha,number) for sha,number in inventory
                     if eligible(exclusions,sha,number) and (root/'pages'/sha/f'{number:05d}.json.gz').is_file()}
        with closing(replay.ro(workspace)) as db:
            db.execute('BEGIN')
            revision = replay.revision(db)
            groups, sizes = defaultdict(list), defaultdict(int)
            detached_digest, protected = None, {}
            if detached_audit:
                from core.workspace.attendance_detached import diagnostic_history, LOT
                protected, detached_digest = diagnostic_history(db, workspace.parent, LOT, detached_audit)
            elif plan_only:
                raise ValueError('plan_requires_detached_audit')
            protected_count = 0
            excluded_count = 0
            documents = {(r['lot'],r['id']):r['sha'] for r in db.execute("select lot,id,json_extract(payload,'$.source_digest') sha from documents")}
            for record in db.execute('select lot,doc,ref,number from pages'):
                if detached_audit and record['lot'] != LOT:
                    continue
                row = dict(record,sha=documents[(record['lot'],record['doc'])])
                key = (row['lot'],row['doc'])
                sizes[key] += 1
                try:
                    number = int(row['ref'].rsplit('#p',1)[1])
                except (ValueError, IndexError):
                    continue
                if detached_audit and (row['sha'],number) in inventory and (root/'pages'/row['sha']/f'{number:05d}.json.gz').is_file() and (row['sha'],number) not in available:
                    excluded_count += 1
                if (row['sha'],number) in available:
                    if detached_audit and protected.get(row['ref']):
                        protected_count += 1
                    else:
                        groups[key].append((row['ref'],row['sha'],number))
        if document_keys:
            if not detached_audit or not set(document_keys) <= {fingerprint(k) for k in groups}:
                raise ValueError('document_keys_outside_verified_diagnostic_scope')
            groups = {k:v for k,v in groups.items() if fingerprint(k) in document_keys}
        output = workspace.parent/'diagnostics'/'attendance-preview'/'queue.json'
        identity = fingerprint([str(root),policy(),revision,detached_digest,sorted(document_keys or [])])
        if detached_audit:
            output = output.parent/'detached'/identity/('plan.json' if plan_only else 'queue.json')
        previous = json.loads(output.read_bytes()) if output.is_file() else {}
        done = previous.get('completed',{}) if previous.get('identity')==identity else {}
        held = previous.get('held_signatures',{}) if previous.get('identity')==identity else {}
        report = dict(identity=identity,revision=revision,publication='PROPOSAL_ONLY',
                      detached_audit_digest=detached_digest, operational_clearance=False,
                      protected_pages=protected_count, receipt_excluded_pages=excluded_count, selected_pages=sum(map(len,groups.values())),
                      selected_documents=len(groups), completed=done,held_signatures=held,processed=0,reused=0,held=0,pending=0,items=[])
        progress.phase('Attendance queue | preview changed documents', total=len(groups))
        order = sorted(groups.items(),key=lambda item:(not 1<len(item[1])<=5,sizes[item[0]],item[0]))
        for (lot,doc), selected in order:
            key = fingerprint([lot,doc])
            signature = fingerprint([(sha,n,(root/'pages'/sha/f'{n:05d}.json.gz').stat().st_mtime_ns,
                                      (root/'pages'/sha/f'{n:05d}.json.gz').stat().st_size) for _,sha,n in selected])
            if plan_only:
                report['items'].append(dict(document_key=key,lot=lot,document=doc,
                    refs=[ref for ref,_,_ in selected],status='PLANNED'))
                report['pending'] += 1
            elif done.get(key)==signature:
                report['reused'] += 1
            elif held.get(key,{}).get('signature')==signature:
                report['held'] += 1
                report['items'].append(dict(document_key=key,status='HOLD',reason=held[key]['reason']))
            elif sizes[(lot,doc)]>MAX_PAGES:
                report['held'] += 1
                report['items'].append(dict(document_key=key,status='HOLD',reason='document_exceeds_bounded_scope'))
            elif report['processed']>=limit:
                report['pending'] += 1
            else:
                try:
                    kwargs = dict(medium_archive=root)
                    if detached_audit:
                        kwargs['detached_audit'] = detached_audit
                    result,path = build_preview(workspace,lot,doc,[ref for ref,_,_ in selected],**kwargs)
                    report['items'].append(dict(document_key=key,status=result['status'],report=str(path)))
                    if result['status']=='COMPLETE':
                        done[key] = signature
                    else:
                        report['held'] += 1
                except (ValueError, OSError) as exc:
                    reason = str(exc) if isinstance(exc,ValueError) and str(exc).replace('_','').isalnum() else type(exc).__name__
                    report['held'] += 1
                    report['items'].append(dict(document_key=key,status='HOLD',reason=reason))
                    if isinstance(exc,ValueError) and reason not in ('workspace_changed_during_preview','producer_changed'):
                        held[key] = dict(signature=signature,reason=reason)
                report['processed'] += 1
                report['status'] = 'RUNNING'
                output.parent.mkdir(parents=True,exist_ok=True)
                write_json(str(output),report)
            progress.advance()
        report.update(status='PARTIAL' if report['held'] or report['pending'] else 'COMPLETE',
                      elapsed_seconds=round(monotonic()-started,3))
        output.parent.mkdir(parents=True,exist_ok=True)
        write_json(str(output),report)
        progress.finish(status='partial' if report['status']=='PARTIAL' else 'success',
                        details=f'processed={report["processed"]} reused={report["reused"]} held={report["held"]} pending={report["pending"]} report={output}')
        return report,output
