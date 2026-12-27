"""Read-only gold audit and incremental whole-Workspace candidate inventory."""
from collections import Counter
import json
import logging
from pathlib import Path
import re
import sqlite3
from contextlib import closing

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation,compact_progress
from core.workspace.global_parser_replay import need
from core.pipeline_audit.dataset import load_datasets
from core.pipeline_audit.inputs import Inputs
from core.pipeline_audit.findings import audit_gold
from core.pipeline_audit.signatures import signatures
from core.pipeline_audit.review_export import review_proposal
from core.pipeline_audit.journal import SCHEMA,code_policy,initialize,registry,existing,persist,update_meta,verify_upstream_transition
from core.pipeline_audit.report import report,publish

logger=logging.getLogger(__name__)


def safe_out(workspace,out):
    out=Path(out).resolve()
    root=(workspace.parent/'diagnostics').resolve()
    need(out.is_relative_to(root) and out.suffix=='.sqlite' and not out.is_symlink(),
         'audit_diagnostics_sqlite_required')
    return out


def selection(row):
    lot,doc,ref,n,payload=row;page=json.loads(payload)
    return dict(lot=lot,doc_key=doc,ref=ref,page_no=n,
        source_digest=page['page_record'].get('source_digest'),
        layout_revision=page['geometry'].get('layout_revision'),
        state=page['quality'].get('functional_state'),layout_family=None)


def error_code(exc):
    text=str(exc)
    return text if re.fullmatch(r'[a-z0-9_]{1,120}',text) else type(exc).__name__


def page_record(sel,record,inp):
    p=inp['page'];sig=signatures(p,inp['geo_status'],inp['geometry'],inp['visual'],
                                inp['obligation'],inp['replay'],visual_bound=inp['visual_bound'])
    components=dict(source=inp['source_status'],geometry=inp['geo_status'],visual=inp['visual_status'],
                     replay=inp['replay_status'],obligations=inp['obligation_status'])
    base=dict(lot=sel['lot'],ref=sel['ref'],doc_key=sel['doc_key'],source_digest=sel['source_digest'],
        page_no=sel['page_no'],layout_revision=sel['layout_revision'],input_sha=inp['input_hash'],
        components=components,coverage_certified=False,publication='PROPOSAL_ONLY',
        status='POTENTIAL_ONLY',cohort=sel['arm'] if record else 'UNLABELED_GLOBAL',
        source_status=inp['source_status'],layout_family=sel.get('layout_family'),
        current_functional_state=p['quality']['functional_state'],
        signature_ids=[s['signature_id'] for s in sig],
        replay_receipt_sha=(inp['replay'] or {}).get('receipt_sha'),
        replay_raw_semantic_change_discrepancy=(inp['replay'] or {}).get('raw_semantic_change_discrepancy'))
    if not record:return base,[],sig
    gold=audit_gold(record,p,inp['identity'],inp['replay'],inp['source_status'])
    metrics=gold['metrics'];eff=metrics.get('effective',{})
    defect=eff.get('defect') is True
    existing_gap=any(g.get('status')=='OPEN' for g in p.get('gaps',[]))
    # A missing predictor or abstention never counts as a false-negative.
    producers_pending=any(components[k]=='NOT_RUN' or components[k].startswith('HOLD')
                          for k in ('geometry','visual','replay','obligations'))
    detector_positive=(inp['obligation_signal']=='SUSPECT')
    structural_positive=any(s['status']=='POTENTIAL_ONLY' for s in sig)
    base.update(status=gold['status'],label_status=gold['label_status'],metrics=metrics,
        case_key=record['case_key'],dataset_id=record['dataset_id'],gold_id=record['gold_id'],
        exposure=record['exposure'],
        consequences=dict(effective_defect=defect,
            false_ready=defect and eff.get('operational_ready') is True,
            baseline_open_gap=existing_gap,
            defect_with_existing_open_gap=defect and existing_gap,
            detector_positive=detector_positive,
            defect_with_explicit_obligation=defect and detector_positive,
            defect_with_observed_candidate_signature=defect and structural_positive,
            defect_diagnostics_pending=defect and producers_pending,
            defect_obligation_not_signaled=defect and not producers_pending and not detector_positive,
            replay_gold_improvement=bool(metrics.get('replay_effective') and
                metrics['replay_effective']['matched']>eff.get('matched',0)),
            replay_gold_loss=bool(metrics.get('replay_effective') and
                metrics['replay_effective']['matched']<eff.get('matched',0))))
    return base,gold['findings'],sig


def audit(workspace,out,revision,triples,visual,replays,obligations,geometry_db,
          *,scope='gold',limit=None,allow_partial=False,block=None):
    workspace=Path(workspace).resolve();out=safe_out(workspace,out)
    # Discover datasets and immutable exposure anchors before opening producers.
    datasets,cases,exposure=load_datasets(triples,revision)
    identity=dict(schema=SCHEMA,revision=revision,consumer_policy=code_policy(),
                  dataset_seals=[(d['manifest_id'],d['baseline_id'],d['gold_id']) for d in datasets])
    # Round-trip tuple normalization avoids a JSON-resume mismatch.
    identity=json.loads(json.dumps(identity))
    counts=Counter()
    with Inputs(workspace,revision,visual,replays,obligations,geometry_db) as source,closing(initialize(out,identity)) as db:
        verify_upstream_transition(db,source.status())
        registry(db,datasets,exposure)
        expected=source.live.execute('select count(*) from pages').fetchone()[0]
        if scope=='global':
            block_complete=bool(block and source.replays.get(block) and source.replays[block][2])
            need(source.global_complete() or (allow_partial and (limit is not None or block_complete)),
                 'full_global_audit_requires_completed_producers_or_bounded_partial')
            iterable=source.documents(limit=limit,block=block)
            scoped_expected=(source.live.execute('select count(*) from pages where lot like ?',
                (block+'/%',)).fetchone()[0] if block else expected)
            total=scoped_expected if limit is None else min(scoped_expected,limit)
        else:
            iterable=list(cases.values())
            total=len(iterable) if limit is None else min(limit,len(iterable));iterable=iterable[:total]
        with progress_operation(f'Pipeline audit | {scope} | revision={revision}',total=total) as op:
            for item in iterable:
                if scope=='gold':
                    record=item;sel=record['selection']
                else:
                    sel=selection(item);record=cases.get((sel['lot'],sel['ref']))
                    if record:sel=record['selection']
                lot,ref=sel['lot'],sel['ref'];op.set_activity(record['case_key'][:12] if record else lot)
                try:
                    inp=source.page(sel,record)
                    if existing(db,lot,ref)==inp['input_hash']:
                        counts['reused']+=1;op.advance();continue
                    p,find,sig=page_record(sel,record,inp)
                    review=review_proposal(record,inp,source.live) if record else None
                except (ValueError,TypeError,KeyError,IndexError,AssertionError,OSError) as exc:
                    reason=error_code(exc)
                    logger.warning('Audit page HOLD | %s',reason)
                    p=dict(lot=lot,ref=ref,doc_key=sel['doc_key'],page_no=sel['page_no'],
                           source_digest=sel['source_digest'],layout_revision=sel['layout_revision'],
                           input_sha=fingerprint([sel,reason,source.status()]),status='HOLD_INPUT',
                           cohort=sel.get('arm','UNLABELED_GLOBAL'),reason=reason,
                           components={},coverage_certified=False,publication='PROPOSAL_ONLY')
                    find=[];sig=[];review=None
                persist(db,p,find,sig,review);counts['new_or_updated']+=1;counts[p['status']]+=1
                if counts['new_or_updated']%50==0:db.commit()
                op.advance()
            db.commit()
            upstream=source.status();update_meta(db,'upstream',upstream)
            counts['selected_scope_pages']=total
            if block:counts['block']=block
            # Live Workspace is pinned by read transaction and no code here can write it.
            with closing(sqlite3.connect(workspace.as_uri()+'?mode=ro',uri=True)) as check:
                check.execute('PRAGMA query_only=ON')
                need(check.execute("select value from metadata where key='revision'").fetchone()==(revision,),
                     'workspace_revision_changed')
            need(code_policy()==identity['consumer_policy'],'audit_consumer_changed_during_run')
            s,regressions,reviews,packets=report(db,identity,upstream,scope,expected,dict(counts))
            publish(out,s,regressions,reviews,packets,exposure)
            update_meta(db,'latest_report',dict(id=s['id'],path=str(out.parent/'audit-report.json')))
            op.finish(status='partial' if counts['HOLD_INPUT'] else 'success',details=str(dict(counts)))
    return s
