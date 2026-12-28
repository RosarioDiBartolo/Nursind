"""Resumable non-native discovery; parse only changed complete-calendar proofs."""
from collections import Counter, defaultdict
from contextlib import closing
import gzip
from hashlib import sha256
import json
import logging
from pathlib import Path
import sqlite3
from time import monotonic

from core.drive.io_json import write_json
from core.events.extraction.versioning import current_parser
from core.pipeline.fingerprints import fingerprint, file_digest
from core.pipeline.progress import progress_operation
from core.workspace import global_parser_replay as replay
from core.workspace.weekday_replay_compare import previous_rule, changed_proof, compare, literal_delta
from core.workspace.weekday_replay_scope import inventory, Protection, medium_reading

logger = logging.getLogger(__name__)


def run(workspace, journal, census, archive, output, *, previous_ref='23e25c2^', limit=None):
    started = monotonic()
    workspace,journal,census,archive,output = [Path(p).resolve() for p in (workspace,journal,census,archive,output)]
    if output == workspace.parent or output == journal.parent or not output.is_relative_to(workspace.parent/'diagnostics'):
        raise ValueError('weekday_isolated_diagnostic_output_required')
    if limit is not None and limit < 1:
        raise ValueError('weekday_positive_limit_required')
    with progress_operation('Weekday selective replay | non-native | read-only') as progress:
        progress.phase('Weekday replay | pin census, previous rule and receipt inventory')
        rows,census_identity = inventory(journal,census)
        old_prove,old_identity = previous_rule(previous_ref)
        manifest_path = archive/'manifest.jsonl.gz'
        with gzip.open(manifest_path,'rt',encoding='utf-8') as stream:
            manifest = {(r['sha256'],r['physical_page']):r for r in map(json.loads,stream)}
        groups = defaultdict(list)
        for row in rows:
            groups[(row['lot'],row['ref'].rsplit('#p',1)[0])].append(row)
        output.mkdir(parents=True,exist_ok=True)
        with closing(replay.ro(workspace)) as db, closing(sqlite3.connect(output/'journal.sqlite')) as out:
            db.execute('BEGIN')
            revision = replay.revision(db)
            identity = dict(schema='nursind.weekday_selective_replay.v1',revision=revision,
                census=census_identity, parser=current_parser(), previous_rule=old_identity,
                medium_manifest=file_digest(manifest_path), implementation=fingerprint([
                    file_digest(Path(__file__).with_name(name)) for name in
                    ('weekday_selective_replay.py','weekday_replay_scope.py','weekday_replay_compare.py')]))
            out.executescript('create table if not exists meta(key primary key,value);'
                              'create table if not exists documents(key primary key,signature,payload);')
            saved = out.execute("select value from meta where key='identity'").fetchone()
            if saved and json.loads(saved[0]) != identity:
                raise ValueError('weekday_identity_changed_use_new_output')
            out.execute('insert or ignore into meta values(?,?)',('identity',json.dumps(identity)));out.commit()
            progress.phase('Weekday replay | current source aliases and review protection')
            protection = Protection(db)
            counts = Counter(documents=len(groups), selected_pages=len(rows))
            candidates=[]; failures=[]
            progress.phase('Weekday replay | scan readings and replay changed proofs',total=len(groups))
            for (lot,doc), selected in sorted(groups.items()):
                key = fingerprint([lot,doc])
                path = Path(doc)
                inputs = [path]+[archive/'pages'/r['sha']/f"{r['page']:05d}.json.gz" for r in selected]
                signature = fingerprint([(str(p),p.stat().st_size,p.stat().st_mtime_ns) for p in inputs if p.exists()])
                cached = out.execute('select signature,payload from documents where key=?',(key,)).fetchone()
                try:
                    cache_files_valid = cached and all(Path(r[k]).is_file() and
                        fingerprint(json.loads(Path(r[k]).read_bytes()))==r[k+'_digest']
                        for r in json.loads(cached[1])['candidates'] for k in ('report','input'))
                except (OSError,ValueError,KeyError):
                    cache_files_valid = False
                if cached and cached[0]==signature and cache_files_valid:
                    result=json.loads(cached[1]);counts['reused_documents']+=1
                elif limit is not None and counts['processed_documents']>=limit:
                    counts['pending_documents']+=1;progress.advance();continue
                else:
                    progress.set_activity('document='+key[:12]+' | read/validate frozen inputs')
                    result=dict(counts={},candidates=[],failures=[]);local=Counter()
                    try:
                        payload=json.loads(path.read_bytes())
                        digest=payload.get('extraction',{}).get('source_sha256')
                        if any(r['sha']!=digest for r in selected):
                            raise ValueError('weekday_extraction_source_binding_changed')
                        if (lot,doc) not in protection.documents[digest]:
                            raise ValueError('weekday_current_document_binding_changed')
                        by_page={int(p['page_no']):p for p in payload.get('layout',{}).get('pages',[])}
                        for row in selected:
                            if row['kind']!='scan' or row['status']!='ELIGIBLE_SOURCE_CENSUS':
                                local['held_source_pages']+=1;continue
                            local['scanned_pages']+=1
                            readings=[]
                            if row['page'] in by_page:
                                readings.append(('existing_extraction',by_page[row['page']],{}))
                            else:local['missing_existing_layouts']+=1
                            try:
                                medium=medium_reading(archive,manifest,digest,row['page'])
                                if medium:readings.append(('medium',*medium))
                            except (OSError,ValueError,KeyError) as exc:
                                local['invalid_receipts']+=1
                                result['failures'].append(dict(ref=row['ref'],reason=type(exc).__name__,reading='medium'))
                            for origin,layout,evidence in readings:
                                local['readings_checked']+=1
                                proof=changed_proof(layout,old_prove)
                                if proof is None:continue
                                local['changed_proofs']+=1
                                scope=protection.assess(digest,row['page'],lot,row['ref'])
                                detail_row=db.execute('select payload from detail_projection where lot=? and ref=?',(lot,row['ref'])).fetchone()
                                if not detail_row:raise ValueError('weekday_current_detail_missing')
                                detail=replay.unpack(detail_row[0])
                                progress.set_activity('document='+key[:12]+' | selective before/after parse')
                                comparison=compare(layout,old_prove)
                                effective=[(day+' '+clock+':00',direction) for (day,clock,direction),n in replay.literals(detail['page']).items() for _ in range(n)]
                                proposed=[(e['event_ts'],e['event_kind']) for e in comparison['after']['events']]
                                current_delta=literal_delta(effective,proposed)
                                report=dict(lot=lot,ref=row['ref'],source_digest=digest,page=row['page'],reading=origin,
                                    layout_digest=fingerprint(layout),reading_evidence=evidence,proof=proof,protection=scope,
                                    baseline_detail=fingerprint(detail),comparison=comparison,current_effective_delta=current_delta,
                                    publication='PROPOSAL_ONLY',effective_composed=False,operational_admission=False)
                                ident=fingerprint([key,row['ref'],origin,report['layout_digest']])
                                input_path=output/'inputs'/(ident+'.json');report_file=output/'candidates'/(ident+'.json')
                                frozen=dict(layout=layout,identity=identity,source_digest=digest,page=row['page'])
                                write_json(str(input_path),frozen)
                                write_json(str(report_file),report)
                                result['candidates'].append(dict(lot=lot,ref=row['ref'],page=row['page'],reading=origin,
                                    report=str(report_file),input=str(input_path),holds=scope['holds'],
                                    report_digest=fingerprint(report),input_digest=fingerprint(frozen),
                                    added=len(comparison['delta']['added']),removed=len(comparison['delta']['removed']),
                                    effective_added=len(current_delta['added']),effective_removed=len(current_delta['removed']),
                                    proof_rows=proof['rows'],operational_admission=False))
                                local['replayed_readings']+=1
                        result['counts']=dict(local)
                        out.execute('insert or replace into documents values(?,?,?)',(key,signature,json.dumps(result)));out.commit()
                    except (OSError,ValueError,KeyError,TypeError) as exc:
                        result['counts']=dict(local,failed_documents=1)
                        result['failures'].append(dict(document_key=key,reason=type(exc).__name__))
                        logger.warning('Weekday replay | document=%s failed=%s; see report',key[:12],type(exc).__name__)
                    counts['processed_documents']+=1
                counts.update(result['counts']);candidates.extend(result['candidates']);failures.extend(result['failures']);progress.advance()
            if current_parser()!=identity['parser']:
                raise ValueError('weekday_parser_changed_during_replay')
            counts['candidate_pages']=len({(r['lot'],r['ref']) for r in candidates})
            counts['protected_or_held_readings']=sum(bool(r['holds']) for r in candidates)
            counts['unprotected_readings']=sum(not r['holds'] for r in candidates)
            counts['rule_added']=sum(r['added'] for r in candidates);counts['rule_removed']=sum(r['removed'] for r in candidates)
            status='PARTIAL' if counts['pending_documents'] or failures else 'COMPLETE'
            report=dict(identity=identity,status=status,counts=dict(counts),seconds=monotonic()-started,
                candidates=candidates,failures=failures,publication='PROPOSAL_ONLY',live_writes=0,
                native_pages_included=0,operational_admission=False,
                note='Readings are alternative candidates; do not sum overlapping pages or replace Effective. Recheck revision/protection before any admission.')
            write_json(str(output/'summary.json'),report)
            progress.finish(status='success' if status=='COMPLETE' else 'partial',details=
                f"processed={counts['processed_documents']} reused={counts['reused_documents']} pending={counts['pending_documents']} failed={counts['failed_documents']} candidates={len(candidates)} report={output/'summary.json'}")
    return report
