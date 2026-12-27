"""Read-only inspection of append-only, unadmitted reanalysis results."""
from contextlib import closing
from pathlib import Path

from core.pipeline.fingerprints import fingerprint
from api.analysis_history import (_read_db,_fail,_int,_text,_digest,_json,_evidence_text, EVIDENCE_ENCODING,MAX_RESPONSE,MAX_SEAL_IDS)

SCHEMA='nursind.analysis_reanalysis_bridge.v1'
RESULT_SCHEMA='nursind.analysis_reanalysis.v1'
SECTIONS=frozenset({'searches','derived_hypotheses','gap_transitions','gap_transition_rollup','candidate_changes','receipt_decisions','receipt_witnesses'})
MAX_WITNESSES=128
MAX_WITNESS_BYTES=32*1024*1024
META='result_id,run_id,base_job_id,lot,ref,base_output_digest,policy_sha,stimulus_digest,previous_result_id,previous_output_digest,observed_revision,source_digest,layout_revision,page_sha,predecessor_json,status,output_digest,created'


def _base_output(base,job,page):
    row=base.execute('SELECT output_digest,summary_json FROM iterations WHERE job_id=? AND lot=? AND ref=? AND iteration=1',(job['job_id'],page['lot'],page['ref'])).fetchone()
    if row is None:return None
    args=(job['job_id'],page['lot'],page['ref'],1);count=base.execute('SELECT count(*) FROM evidence WHERE job_id=? AND lot=? AND ref=? AND iteration=?',args).fetchone()[0]
    if count>MAX_SEAL_IDS:_fail(409,'reanalysis_base_seal_limit')
    ids=[r[0] for r in base.execute('SELECT evidence_id FROM evidence WHERE job_id=? AND lot=? AND ref=? AND iteration=? ORDER BY evidence_id',args)]
    if not all(_digest(i) for i in ids) or fingerprint({'summary':_json(row['summary_json']),'evidence_ids':ids})!=row['output_digest']:_fail(409,'reanalysis_base_seal_mismatch')
    return row['output_digest']


def _metadata(ledger,row,job,page,block,base_output):
    data=dict(row)
    if any(not _digest(data.get(k)) for k in ('result_id','base_output_digest','policy_sha','stimulus_digest','output_digest')):_fail(409,'reanalysis_result_invalid')
    if data['result_id']!=fingerprint([job['job_id'],page['lot'],page['ref'],data['stimulus_digest']]):_fail(409,'reanalysis_result_identity')
    if data['base_output_digest']!=base_output or data['base_job_id']!=job['job_id'] or data['lot']!=page['lot'] or data['ref']!=page['ref']:_fail(409,'reanalysis_base_identity')
    for key in ('source_digest','layout_revision','page_sha'):
        if data[key]!=page[key]:_fail(409,'reanalysis_page_identity')
    predecessor=_json(data.pop('predecessor_json'))
    if predecessor!=page['predecessor']:_fail(409,'reanalysis_predecessor_identity')
    run=ledger.execute('SELECT base_job_id,block,policy_sha,status FROM runs WHERE run_id=?',(data['run_id'],)).fetchone()
    if not run or tuple(run)[:3]!=(job['job_id'],block,data['policy_sha']):_fail(409,'reanalysis_run_identity')
    if data['status'] not in ('HOLD','REANALYZED_EVIDENCE_ONLY'):_fail(409,'reanalysis_result_invalid')
    data['predecessor']=predecessor;data['run_status']=run['status'];data['seal_status']='recorded';data['publication']='none';data['canonical_changes']=0
    return data


def _result_payload(raw,encoding,meta):
    result=_json(_evidence_text(raw,encoding))
    if not isinstance(result,dict) or result.get('schema')!=RESULT_SCHEMA or result.get('publication')!='none' or result.get('canonical_changes')!=0 or result.get('coverage_complete') is not False or result.get('status')!=meta['status']:_fail(409,'reanalysis_result_contract')
    if fingerprint({k:v for k,v in result.items() if k!='output_digest'})!=result.get('output_digest') or result['output_digest']!=meta['output_digest']:_fail(409,'reanalysis_output_seal_mismatch')
    identity=result.get('identity')
    if identity is not None:
        if not isinstance(identity,dict) or any(identity.get(k)!=meta[k] for k in ('source_digest','layout_revision','page_sha','predecessor','lot','ref')) or result.get('prior_job_id')!=meta['base_job_id'] or result.get('prior_iteration')!=1 or result.get('prior_output_digest')!=meta['base_output_digest']:_fail(409,'reanalysis_result_identity')
    elif meta['status']!='HOLD':_fail(409,'reanalysis_result_identity')
    if result.get('previous_reanalysis_digest') is not None and result['previous_reanalysis_digest']!=meta.get('previous_output_digest'):_fail(409,'reanalysis_previous_seal_mismatch')
    return result


def _previous(ledger,meta,job,page,block,base_output,encoding):
    ident=meta.get('previous_result_id');digest=meta.get('previous_output_digest')
    if ident is None and digest is None:return 'none'
    if not _digest(ident) or not _digest(digest) or ident==meta['result_id']:_fail(409,'reanalysis_previous_identity')
    row=ledger.execute(f'SELECT {META},result_json FROM results WHERE result_id=?',(ident,)).fetchone()
    if row is None:_fail(409,'reanalysis_previous_missing')
    d=dict(row);raw=d.pop('result_json');previous=_metadata(ledger,d,job,page,block,base_output)
    if previous['output_digest']!=digest or previous['policy_sha']!=meta['policy_sha']:_fail(409,'reanalysis_previous_seal_mismatch')
    _result_payload(raw,encoding,previous)
    return 'verified_immediate_predecessor'


def _witnesses(root,raw,encoding,result):
    witnesses=_json(_evidence_text(raw,encoding))
    if not isinstance(witnesses,list) or any(not isinstance(w,dict) for w in witnesses):_fail(409,'reanalysis_witness_invalid')
    # Stored output is sealed; raw file witnesses are independently verified
    # within an explicit diagnostic-root and total byte/count budget. Missing
    # historical files never imply accepted evidence.
    seen={};out=[];total_bytes=0;diagnostics=(root/'diagnostics').resolve()
    from core.workspace.analysis_reanalysis_bridge import verify_file
    for w in witnesses:
        rid=w.get('receipt_sha256');norm=w.get('normalized_sha256');file_sha=w.get('file_sha256')
        if not all(_digest(x) for x in (rid,norm,file_sha)):_fail(409,'reanalysis_witness_invalid')
        if rid in seen and seen[rid]!=norm:_fail(409,'reanalysis_witness_conflict')
        seen[rid]=norm
        clean={k:v for k,v in w.items() if k!='file'};status='unavailable';checked=False
        try:
            raw_path=Path(w['file']);paths=[raw_path] if raw_path.is_absolute() else [root.parent/raw_path,root/raw_path]
            candidates={p.resolve() for p in paths if p.is_file() and p.resolve().is_relative_to(diagnostics)}
            if len(candidates)==1:
                path=next(iter(candidates));size=path.stat().st_size
                if size<=MAX_WITNESS_BYTES-total_bytes and len(out)<MAX_WITNESSES:
                    total_bytes+=size;value=verify_file(path,root);checked=True
                    # The normalizer may store relative vs absolute spelling;
                    # exact original path string is part of normalized digest.
                    value['receipt_file']=w['file']
                    status='verified' if value['receipt_sha256']==rid and value['file_sha256']==file_sha and fingerprint(value)==norm and all(value.get(k)==w.get(k) for k in ('source_digest','layout_revision','page_sha')) else 'changed'
                else:status='verification_budget_exceeded'
            elif len(candidates)>1:status='ambiguous_path'
        except (OSError,ValueError,TypeError,KeyError):status='invalid_or_changed'
        clean.update(file_seal_status=status,file_checked=checked);out.append(clean)
    for decision in result.get('receipt_decisions',[]):
        rid=decision.get('receipt_sha256');norm=decision.get('receipt_normalized_digest')
        if norm is not None and seen.get(rid)!=norm:_fail(409,'reanalysis_receipt_seal_mismatch')
    return out


def _section_page(items,q):
    offset=_int(q,'offset',0,0,10000000);limit=_int(q,'limit',100,1,200)
    out=[];size=0
    import json
    for item in items[offset:offset+limit]:
        n=len(json.dumps(item,ensure_ascii=False,separators=(',',':')).encode('utf-8'))
        if size+n>MAX_RESPONSE:
            if not out:_fail(413,'reanalysis_item_too_large')
            break
        size+=n;out.append(item)
    return dict(items=out,total=len(items),offset=offset,limit=limit,next_offset=offset+len(out) if offset+len(out)<len(items) else None)


def get(history,base,path,job,page,envelope,q,route):
    """Base connection and ledger are independent read snapshots, never writes."""
    block=envelope['block'];ledger_path=path.with_name('reanalysis.sqlite')
    if ledger_path.resolve()!=ledger_path or not ledger_path.is_relative_to(history.root):_fail(409,'reanalysis_path_invalid')
    list_route=route.endswith('/reanalysis')
    if not ledger_path.is_file():
        if list_route:return {**envelope,'results':[],'total':0,'state':'NOT_STARTED','publication':'none'}
        _fail(404,'reanalysis_not_started')
    with closing(_read_db(ledger_path)) as ledger:
        config=dict(ledger.execute('SELECT key,value FROM metadata'))
        if config.get('schema')!=SCHEMA or config.get('evidence_encoding')!=EVIDENCE_ENCODING:_fail(409,'reanalysis_schema_incompatible')
        encoding=config['evidence_encoding'];args=(job['job_id'],page['lot'],page['ref']);base_output=_base_output(base,job,page)
        total=ledger.execute('SELECT count(*) FROM results WHERE base_job_id=? AND lot=? AND ref=?',args).fetchone()[0]
        if total and not base_output:_fail(409,'reanalysis_base_missing')
        if list_route:
            offset=_int(q,'offset',0,0,10000000);limit=_int(q,'limit',25,1,100)
            rows=ledger.execute(f'SELECT {META} FROM results WHERE base_job_id=? AND lot=? AND ref=? ORDER BY created DESC,result_id DESC LIMIT ? OFFSET ?',(*args,limit,offset))
            return {**envelope,'results':[_metadata(ledger,r,job,page,block,base_output) for r in rows],'offset':offset,'limit':limit,'total':total,'state':'AVAILABLE' if total else 'NO_RESULT','publication':'none'}
        ident=_text(q,'result_id',maximum=64)
        if not _digest(ident):_fail(400,'reanalysis_invalid_result_id')
        row=ledger.execute(f'SELECT {META},result_json,receipt_witnesses_json FROM results WHERE base_job_id=? AND lot=? AND ref=? AND result_id=?',(*args,ident)).fetchone()
        if row is None:_fail(404,'reanalysis_result_not_found')
        record=dict(row);raw_result=record.pop('result_json');raw_witnesses=record.pop('receipt_witnesses_json');meta=_metadata(ledger,record,job,page,block,base_output);result=_result_payload(raw_result,encoding,meta)
        previous=_previous(ledger,meta,job,page,block,base_output,encoding);witnesses=_witnesses(history.root,raw_witnesses,encoding,result)
        section=_text(q,'section',required=False,maximum=32) or 'searches'
        if section not in SECTIONS:_fail(400,'reanalysis_invalid_section')
        arrays={k:result.get(k,[]) for k in SECTIONS if k!='receipt_witnesses'};arrays['receipt_witnesses']=witnesses
        if any(not isinstance(v,list) for v in arrays.values()):_fail(409,'reanalysis_result_contract')
        summary={k:result[k] for k in ('schema','status','publication','canonical_changes','coverage_complete','identity','prior_output_digest','prior_iteration','prior_job_id','previous_reanalysis_digest','coverage_comparison','stop_reasons','output_digest') if k in result}
        summary['receipt_verification_hold_count']=len(result.get('receipt_verification_holds',[]));summary['missing_prior_receipt_count']=len(result.get('missing_prior_receipts',[]))
        witnessed={w['receipt_sha256'] for w in witnesses if w['file_seal_status']=='verified'}
        decisions={d.get('receipt_sha256') for d in result.get('receipt_decisions',[])}
        receipt_status='no_receipt_witness' if not witnesses and not decisions else 'verified' if witnesses and len(witnessed)==len({w['receipt_sha256'] for w in witnesses}) and decisions<=witnessed else 'historical_or_unverified'
        meta.update(seal_status='verified',previous_seal_status=previous,base_seal_status='verified_index',receipt_seal_status=receipt_status)
        return {**envelope,'reanalysis':meta,'summary':summary,'section':section,'section_counts':{k:len(v) for k,v in arrays.items()},'publication':'none','canonical_changes':0,'physical_overlay_allowed':False,**_section_page(arrays[section],q)}
