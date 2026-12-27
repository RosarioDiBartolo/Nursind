"""Explicit protected scoped D9 v2. Stable page references preserve source rows.

Unlike additive source-free v1, this contract admits named date changes and
source-bearing additions only with complete sealed before/after projection,
gap and source receipts. No global parser relabel and no broad fallback.
"""
from copy import deepcopy
from datetime import datetime, date, timedelta
import json
from pathlib import Path
import zlib

from core.drive.io_json import load_json, write_json
from core.drive.scan.inventory import location
from core.documents.checkpoint_runtime import resolve_document
from core.events.extraction.ocr_recovery_overlay import load_approved, apply_overlay
from core.events.extraction.versioning import current_parser
from core.integration.revision_values import event_attributes
from core.parsing import calendar_dow
from core.pipeline.checkpoint_store import require_complete
from core.pipeline.fingerprints import fingerprint, file_digest
from core.semantic.input_coverage import verify_inputs
from core.semantic.models import validate_document, event_pairing_status
from core.semantic.parser_compatibility import plan_document, choose_patch, valid_hold, PRESERVE_EVENT_SELECTORS
from core.semantic.source import pending_path
from core.workspace.parsed import active, inventory_token, _protected_identity_snapshot, _check_hold_result, _verified_date_page
from core.workspace.projection import build_document, identities, proof_document
from core.workspace.scoped_parser import (SCHEMA as MANIFEST_SCHEMA, _full_ready, _locks, _page_projections,
    _retain_projection_bytes, _unchanged_projection, verify_scope_manifest, append_scope, scoped_page_proofs)
from core.workspace.store import Workspace, dump

SCHEMA='nursind.scoped_parser_patch.v2'
SEAL_KEYS={'before_detail_digest','after_detail_digest','before_rows_digest','after_rows_digest',
           'before_parsed_gaps_digest','after_parsed_gaps_digest','before_effective_gaps_digest','after_effective_gaps_digest'}


def source_rows_digest(db, lot, doc=None):
    if doc is None:
        sql='SELECT rowid AS source_rowid,* FROM sources WHERE lot=? ORDER BY rowid';args=(lot,)
    else:
        sql=('SELECT s.rowid AS source_rowid,s.* FROM pages p CROSS JOIN sources s ON p.lot=s.lot AND p.ref=s.ref '
             'WHERE p.lot=? AND p.doc=? ORDER BY s.rowid');args=(lot,doc)
    return fingerprint([dict(row) for row in db.execute(sql,args)])


def projection_digests(detail, rows, parsed):
    """The external independent replay uses exactly these canonical digests."""
    return dict(detail_digest=fingerprint(detail),rows_digest=fingerprint(rows),
                parsed_gaps_digest=fingerprint(parsed['gaps']),effective_gaps_digest=fingerprint(detail['page']['gaps']))


def _decode_projection(raw):
    from core.workspace.canonical_page_state import sealed_projection_row

    detail,rows=raw
    return json.loads(zlib.decompress(detail)),[(r[0],sealed_projection_row(json.loads(r[1]),r[0]),*r[2:]) for r in rows]


def _projection_map(projected):
    details={r[1]:r[2] for r in projected['details']};rows={ref:[] for ref in details}
    for r in projected['rows']:
        rows[r[1]].append(tuple(r[2:]))
    return {ref:(detail,sorted(rows[ref],key=lambda row:row[0])) for ref,detail in details.items()}


def _check_seal(proof, stage, raw, parsed):
    detail,rows=_decode_projection(raw)
    for key,value in projection_digests(detail,rows,parsed).items():
        if proof.get(stage+'_'+key)!=value:
            raise ValueError(f'Protected {stage} projection/gap seal changed: {key}')
    return detail


def _scope_manifest(old, request, new_hashes):
    scope=deepcopy(old.get('scoped_parser',{'schema':MANIFEST_SCHEMA,'documents':{},'base_generation':old['generation']}))
    for key,proof in request['documents'].items():
        append_scope(scope,key,dict(previous_generation=old['generation'],previous_digest=proof['previous_digest'],
            digest=proof['candidate_digest'],input_fingerprint=proof['input_fingerprint'],run=request['run'],
            patch=request['patch']['id'],parse=proof['parse'],reuse=proof['reuse'],hold=proof['hold'],contract=SCHEMA,
            proof_digest=fingerprint([proof,{r:request['additions'][r] for r in proof['parse'] if r in request['additions']},
                {r:request['date_changes'][r] for r in proof['parse'] if r in request['date_changes']},
                {r:request['holds'][r] for r in proof['hold']}])))
    scope.update(predecessor_generation=old['generation'],predecessor_parser_revision=old['parser_revision'])
    info=dict(old,document_hashes=new_hashes,scoped_parser=scope)
    info['parser_revision']=fingerprint([old['parser_revision'],scope])
    info['generation']=fingerprint([MANIFEST_SCHEMA,old['generation'],info['parser_revision'],new_hashes])
    verify_scope_manifest(info)
    return info


def _validate_request(old, revision, request, candidates):
    required={'schema','revision','generation','run','patch','documents','additions','date_changes','holds','source_digest','ready_digest'}
    if set(request)!=required or request['schema']!=SCHEMA or request['revision']!=revision or request['generation']!=old['generation']:
        raise ValueError('Stale or malformed protected scoped request')
    if old.get('storage')!='sqlite' or not request['documents'] or candidates.keys()!=request['documents'].keys():
        raise ValueError('Incomplete protected scoped document set')
    run=request['run']; raw=request['patch'];prior=old['parser']
    if raw.get('selector') not in PRESERVE_EVENT_SELECTORS or raw.get('scope')!='page' or 'hold' in raw:
        raise ValueError('Protected scoped request requires explicit recognized page patch')
    if run['parser_fingerprint']!=fingerprint([current_parser(),run['config']]):
        raise ValueError('Protected replay does not match installed parser')
    parsed=set();held=set();seen=set()
    for key,proof in request['documents'].items():
        if set(proof)!={'previous_digest','candidate_digest','input_fingerprint','parse','reuse','hold','source_rows_digest','overlay_digest','projections'}:
            raise ValueError('Malformed protected document receipt')
        groups=[proof[k] for k in ('parse','reuse','hold')]; refs=set().union(*map(set,groups))
        if not proof['parse'] or len(refs)!=sum(map(len,groups)) or refs & seen or refs!=set(proof['projections']):
            raise ValueError('Incomplete or conflicting protected page scope')
        if any(ref.rsplit('#p',1)[0]!=key for ref in refs) or any(set(p)!=SEAL_KEYS for p in proof['projections'].values()):
            raise ValueError('Invalid protected page seal identity')
        seen|=refs;parsed.update(proof['parse']);held.update(proof['hold'])
    adds=request['additions'];dates=request['date_changes'];holds=request['holds']
    if parsed!=set(adds)|set(dates) or held!=set(holds):
        raise ValueError('Every protected parsed page requires exact additions or dates')
    hold=dict(generation=old['generation'],workspace_revision=revision,pages=holds,expected_ready_added=sum(len(p['events']) for p in adds.values()))
    if adds:hold['additions']=adds
    if dates:hold['date_changes']=dates
    if not valid_hold(hold):raise ValueError('Invalid protected READY or HOLD proof')
    patch=dict(raw,hold=hold);accepted,why=choose_patch([patch],prior,run)
    if accepted is None:raise ValueError('Unverified protected patch ancestry: '+str(why))
    return patch,hold


def _effective_input(root,row,source,recovery_entries):
    raw=Path(source['document']);payload=load_json(str(raw));source_sha=source['source_sha256']
    if file_digest(source['pdf'])!=source_sha or payload['extraction']['source_sha256']!=source_sha:
        raise ValueError('Protected PDF source changed')
    # Always begin with immutable Extract JSON. Existing approved overlay must
    # be explicit, source-bound and applied exactly once, never already patched.
    if payload.get('ocr_recovery_overlay'):
        raise ValueError('Protected Extract contains an unexpected prior overlay')
    return apply_overlay(payload,recovery_entries,source_doc=row['doc_json']) if recovery_entries else payload


def _date_value_transition(before,after,proof):
    date_keys={'event_ts','date','dow','daily_row_id'}
    if {k:v for k,v in before.items() if k not in date_keys}!={k:v for k,v in after.items() if k not in date_keys}:
        raise ValueError('Protected date-only update changed a non-date event field')
    if before.get('event_ts')!=proof['old_ts'] or after.get('event_ts')!=proof['new_ts']:
        raise ValueError('Protected event timestamp differs from seal')
    if (before.get('event_time_hhmm'),before.get('event_kind'))!=(proof['time'],proof['direction']):
        raise ValueError('Protected time or direction changed')
    a,b=(datetime.strptime(proof[k],'%Y-%m-%d %H:%M:%S').date() for k in ('old_ts','new_ts'))
    # A printed 24:00 can carry the previous calendar date. Preserve the
    # observed offset; never infer a different one or normalize into a duplicate.
    printed=a-timedelta(days=1) if proof['time']=='24:00' else a
    if before.get('date'):
        if date.fromisoformat(before['date'])!=printed or after.get('date')!=(printed+(b-a)).isoformat():
            raise ValueError('Protected printed date changed inconsistently')
    elif after.get('date') is not None:
        raise ValueError('Protected date update introduced an unsealed printed date field')
    if before.get('dow') is not None:
        expected={calendar_dow(x+(b-a)) for x in {a,printed} if calendar_dow(x)==before['dow']}
        if after.get('dow') not in expected:raise ValueError('Protected weekday does not corroborate date change')
    elif after.get('dow') is not None:raise ValueError('Unexpected weekday change')


def retain_scoped_date_order(original,candidate,date_proofs):
    """Normalize only the known parser ordering side-effect BEFORE sealing.

    This cannot authorize a different event, value, source or date. The final
    candidate hash and projected seal must be generated from the returned doc.
    Publication never invokes this helper or modifies staged candidate bytes.
    """
    result=deepcopy(candidate)
    prev={p['page_ref']:p for p in original['pages']};current={p['page_ref']:p for p in result['pages']}
    for ref,proof in date_proofs.items():
        if ref not in prev or ref not in current:raise ValueError('Date order proof refers to another document')
        old={e['id']:e for e in prev[ref]['entities'] if e['type']=='event'};new={e['id']:e for e in current[ref]['entities'] if e['type']=='event'}
        for ident,expected in proof['events'].items():
            before,after=old[ident],new[ident]
            if (fingerprint(before['anchor'])!=expected['anchor_digest'] or fingerprint(after['anchor'])!=expected['anchor_digest']
                    or type(before['value'].get('_semantic_order')) is not int or type(after['value'].get('_semantic_order')) is not int):
                raise ValueError('Date order normalization lacks exact anchor or integer order')
            after['value']['_semantic_order']=before['value']['_semantic_order']
            _date_value_transition(before['value'],after['value'],expected)
    orders=[e['value'].get('_semantic_order') for p in result['pages'] for e in p['entities'] if e['type']=='event']
    if any(type(o) is not int for o in orders) or len(orders)!=len(set(orders)):
        raise ValueError('Date normalization produces duplicate/unknown semantic order')
    validate_document(result);return result


def _event_transition(before,after,adds,dates,run):
    old={e['id']:e for e in before['entities'] if e['type']=='event'};new={e['id']:e for e in after['entities'] if e['type']=='event'}
    if set(new)!=set(old)|set(adds) or set(old)&set(adds) or not set(dates)<=set(old):
        raise ValueError('Protected event identity additions/removals differ from seal')
    for ident,e in old.items():
        revised=new[ident]
        if ident not in dates:
            if fingerprint(e)!=fingerprint(revised):raise ValueError('Protected previous event entity changed')
            continue
        proof=dates[ident];_date_value_transition(e['value'],revised['value'],proof)
        if fingerprint(e['anchor'])!=proof['anchor_digest'] or fingerprint(revised['anchor'])!=proof['anchor_digest']:
            raise ValueError('Protected date anchor changed')
        # Date reassociation can move a parser event to the corrected daily row;
        # all remaining entity metadata stays exact except the new parser run.
        keys={'parent_id','value','provenance'}
        if fingerprint({k:v for k,v in e.items() if k not in keys})!=fingerprint({k:v for k,v in revised.items() if k not in keys}):
            raise ValueError('Protected date entity metadata changed')
        prev_prov=e['provenance'];new_prov=revised['provenance']; allowed={'parser_version','parser_run_id','code_fingerprint'}
        if (prev_prov.get('origin')!='parser' or new_prov.get('origin')!='parser'
            or {k:v for k,v in prev_prov.items() if k not in allowed}!={k:v for k,v in new_prov.items() if k not in allowed}
            or any(new_prov.get(k)!=run[v] for k,v in (('parser_version','parser_version'),('parser_run_id','run_id'),('code_fingerprint','code_fingerprint')))):
            raise ValueError('Protected date provenance is not exact installed parser')
        if event_pairing_status(e)!='READY' or event_pairing_status(revised)!='READY':raise ValueError('Protected date update was not READY')
    def key(e):return (e['value'].get('event_ts'),e['value'].get('event_kind'),e['value'].get('event_time_hhmm'))
    # Never duplicate another existing parser/AI/manual clock through an
    # addition/date repair. Legitimate repeated clocks need a separate explicit
    # duplicate evidence path, not this protected patch.
    for ident in set(adds)|set(dates):
        e=new[ident]
        if e['provenance']['origin']!='parser' or event_pairing_status(e)!='READY':raise ValueError('Protected addition/date is not parser READY')
        if any(other!=ident and key(v)==key(e) for other,v in new.items()):raise ValueError('Protected event duplicates another clock')


def _protect_manual_gap_dispositions(before,after):
    current={g['gap_id']:g for g in after['gaps']}
    for g in before['gaps']:
        if g['status'] in {'MANUAL_CLOSED','UNRESOLVABLE','ACCEPTED','NOT_REVIEWABLE'} or g.get('manual_confirmation_revision'):
            if g['gap_id'] not in current or fingerprint(current[g['gap_id']])!=fingerprint(g):
                raise ValueError('Protected manual gap disposition changed')


def _validate_document(ws,db,lot,old,request,patch,doc,rows,recovery,root):
    key=doc['document_id'];proof=request['documents'][key];prior=old['parser'];run=request['run']
    prior_scopes=scoped_page_proofs(old,key)
    if prior_scopes:
        verify_scope_manifest(old)
        from core.workspace.derived_page_admission import verify_derived_receipts
        verify_derived_receipts(root,old)
        if set(prior_scopes)-set(proof['hold']):
            raise ValueError('Previously scoped pages require explicit exact HOLD')
    original=ws._baseline(db,lot,key,parsed=old)[0][0]
    if (old['document_hashes'][key]!=proof['previous_digest'] or fingerprint(original)!=proof['previous_digest']
            or fingerprint(doc)!=proof['candidate_digest']):raise ValueError('Protected document hash changed')
    validate_document(doc)
    if source_rows_digest(db,lot,key)!=proof['source_rows_digest']:raise ValueError('Protected ordered source rows changed')
    file_id=original['pages'][0]['page_record']['source_file_id'];entries=recovery.get(file_id,[])
    if (fingerprint(entries) if entries else None)!=proof['overlay_digest']:raise ValueError('Protected target overlay receipt changed')
    row=rows[file_id];source=resolve_document(root,file_id);payload=_effective_input(root,row,source,entries);sha=source['source_sha256']
    if original['source_digest']!=sha or doc['source_digest']!=sha:raise ValueError('Protected document source changed')
    decision=plan_document(patch=patch,prior=prior,current=run,manifest=old,doc=original,payload=payload,row=row,input_dir=str(root/'documents'),allow_mixed_hold=True)
    if (decision['reason']!='declared_patch' or decision['input_fingerprint']!=proof['input_fingerprint']
            or any(decision.get(k,[])!=proof[k] for k in ('parse','reuse','hold'))):
        raise ValueError('Protected exact origin/input/impact mismatch: '+decision['reason'])
    previous={p['page_ref']:p for p in original['pages']};current={p['page_ref']:p for p in doc['pages']}
    if list(previous)!=list(current) or set(previous)!=set(proof['projections']):raise ValueError('Protected document page set/order changed')
    for ref in proof['reuse']+proof['hold']:
        if fingerprint(previous[ref])!=fingerprint(current[ref]):raise ValueError('Protected retained Parsed page changed')
    for ref in proof['parse']:
        p=current[ref]; origin=p['page_record'].get('parser_run',{})
        if any(origin.get(k)!=run[k] for k in ('parser_version','parser_fingerprint','run_id')):raise ValueError('Protected candidate run changed')
        additions=request['additions'].get(ref);dates=request['date_changes'].get(ref)
        for evidence in (additions,dates):
            if evidence:
                _verified_date_page(p,evidence,new=True)
                prior_page=previous[ref]['integration_context']['page']
                if (prior_page.get('source_mismatch') or prior_page.get('source_digest')!=evidence['source_digest']
                    or previous[ref]['diagnostics']['layout_revision']!=evidence['layout_revision']):raise ValueError('Protected prior PDF/layout source changed')
        if dates:_verified_date_page(previous[ref],dates,new=False)
        _event_transition(previous[ref],p,(additions or {}).get('events',{}),(dates or {}).get('events',{}),run)
    return original


def _replace_in_place(db,lot,doc,selected):
    """Stable document/page primary keys leave source FK rowids untouched."""
    key=doc['document_id']
    db.execute('UPDATE documents SET payload=? WHERE lot=? AND id=?',(dump({k:v for k,v in doc.items() if k!='pages'}),lot,key))
    for ordinal,p in enumerate(doc['pages']):
        ref=p['page_ref']
        if ref not in selected:continue
        record=p['page_record'];r=db.execute('SELECT doc,ordinal,number,employee,filename FROM pages WHERE lot=? AND ref=?',(lot,ref)).fetchone()
        if tuple(r)!=(key,ordinal,int(record['page_no']),record.get('source_employee'),record.get('source_file_name')):
            raise ValueError('Protected page identity changed')
        db.execute('UPDATE pages SET payload=? WHERE lot=? AND ref=?',(dump({k:v for k,v in p.items() if k not in ('entities','gaps')}),lot,ref))
        db.execute('DELETE FROM parsed_entities WHERE lot=? AND ref=?',(lot,ref));db.execute('DELETE FROM parsed_gaps WHERE lot=? AND ref=?',(lot,ref))
        entities=[]
        for i,e in enumerate(p['entities']):
            attrs=event_attributes(e) if e['type']=='event' else {}
            entities.append((lot,ref,i,e['id'],e['type'],attrs.get('date'),attrs.get('time'),attrs.get('direction'),dump(e)))
        db.executemany('INSERT INTO parsed_entities VALUES(?,?,?,?,?,?,?,?,?)',entities)
        db.executemany('INSERT INTO parsed_gaps VALUES(?,?,?,?,?,?,?)',((lot,ref,i,g['gap_id'],g['type'],g['status'],dump(g)) for i,g in enumerate(p['gaps'])))


def _apply(ws,db,lot,root,old,request,candidates,rows,recovery,patch,hold):
    before=_protected_identity_snapshot(db,lot);full=_full_ready(db,lot)
    if source_rows_digest(db,lot)!=request['source_digest'] or fingerprint(sorted(full.items()))!=request['ready_digest']:
        raise ValueError('Protected full source/READY baseline changed')
    new_hashes=dict(old['document_hashes']);prior_raw={};retained={};originals={}
    for key,doc in candidates.items():
        if doc['document_id']!=key:raise ValueError('Protected candidate key mismatch')
        original=_validate_document(ws,db,lot,old,request,patch,doc,rows,recovery,root);originals[key]=original
        proof=request['documents'][key];old_pages={p['page_ref']:p for p in original['pages']}
        raw=_page_projections(db,lot,old_pages);prior_raw.update(raw)
        for ref,page in old_pages.items():_check_seal(proof['projections'][ref],'before',raw[ref],page)
        retained.update({ref:raw[ref] for ref in proof['reuse']+proof['hold']});new_hashes[key]=fingerprint(doc)
    info=_scope_manifest(old,request,new_hashes)
    for key,doc in candidates.items():
        proof=request['documents'][key];by_page={p['page_ref']:p for p in doc['pages']};sources=ws._sources(db,lot,key)
        projected=build_document(lot,doc,dict(info,document_hashes={key:new_hashes[key]}),sources);new_raw=_projection_map(projected)
        if set(new_raw)!=set(by_page):raise ValueError('Protected composition page set changed')
        for ref,p in by_page.items():
            seal=proof['projections'][ref];old_detail,_=_decode_projection(prior_raw[ref]);new_detail,_=_decode_projection(new_raw[ref])
            if ref in retained:
                if not _unchanged_projection(prior_raw[ref],new_raw[ref]):raise ValueError('Protected retained projection changed')
                _check_seal(seal,'after',prior_raw[ref],p)
            else:
                _check_seal(seal,'after',new_raw[ref],p)
                additions=request['additions'].get(ref);dates=request['date_changes'].get(ref)
                a=(additions or {}).get('events',{});d=(dates or {}).get('events',{})
                _event_transition(old_detail['page'],new_detail['page'],a,d,request['run'])
                _protect_manual_gap_dispositions(old_detail['page'],new_detail['page'])
                for evidence in (additions,dates):
                    if evidence:_verified_date_page(new_detail['page'],evidence,new=True)
                if dates:_verified_date_page(old_detail['page'],dates,new=False)
                # Old integration observations/decisions and revision identities
                # must remain exact; no silent detach, re-match or deletion.
                if fingerprint(old_detail['decisions'])!=fingerprint(new_detail['decisions']):raise ValueError('Protected AI observation decisions changed')
                if fingerprint(old_detail['page'].get('entity_revisions',[]))!=fingerprint(new_detail['page'].get('entity_revisions',[])):
                    raise ValueError('Protected manual/AI revisions changed')
        _replace_in_place(db,lot,doc,set(proof['parse']))
        ws._write_projection(db,lot,projected,identities(new_hashes[key],sources,proof_packets=proof_document(info,key)))
        if source_rows_digest(db,lot,key)!=proof['source_rows_digest']:raise ValueError('Protected per-document source order/bytes changed')
    _retain_projection_bytes(db,lot,retained)
    _check_hold_result(before,_protected_identity_snapshot(db,lot),hold)
    revised=_full_ready(db,lot)
    date_map={(ref,ident):p for ref,entry in request['date_changes'].items() for ident,p in entry['events'].items()}
    for key,value in full.items():
        if key in date_map:_date_value_transition(value,revised[key],date_map[key])
        elif revised.get(key)!=value:raise ValueError('Protected prior full READY payload changed')
    if source_rows_digest(db,lot)!=request['source_digest']:raise ValueError('Protected lot source order/bytes changed')
    for key,doc in candidates.items():
        stored=ws._baseline(db,lot,key,parsed=info)[0][0]
        if fingerprint(stored)!=new_hashes[key]:raise ValueError('Protected stored document differs from candidate')
    db.execute('UPDATE lots SET manifest=? WHERE id=?',(dump(info),lot))
    ws._record(db,'protected_scoped_parser_patch',lot,detail={'previous':old['generation'],'generation':info['generation'],'documents':sorted(candidates),'added':hold['expected_ready_added'],'date_changes':sum(len(z['events']) for z in request['date_changes'].values())})
    return info


def promote_protected_scoped(root,request,candidates):
    """Explicit sealed v2 admission, one SQLite transaction and recoverable pointer."""
    root=Path(root).resolve();path,lot=location(root);ws=Workspace(path);pointer=root/'parsed/run_manifest.json';pending=pending_path(root)
    with _locks(ws,lot,root):
        if pending.exists():raise ValueError('Pending parser publication; recover before protected promotion')
        rows={r['file_id']:r for r in verify_inputs(root,check_files=False)};recovery=load_approved(root,lot)
        with ws.transaction(write=True) as db:
            old=active(db,lot);revision=ws._revision(db)
            if load_json(str(pointer))!=old or old['extract_inventory']!=inventory_token(db,lot):raise ValueError('Protected baseline pointer or Extract changed')
            require_complete(db,lot);ws._require_projection(db,lot)
            if old['parser'].get('ocr_recovery_revision')!=(fingerprint(recovery) if recovery else None):raise ValueError('Protected overlay generation changed')
            patch,hold=_validate_request(old,revision,request,candidates)
            info=_apply(ws,db,lot,root,old,request,candidates,rows,recovery,patch,hold)
            if load_approved(root,lot)!=recovery or old['extract_inventory']!=inventory_token(db,lot):raise ValueError('Protected inputs changed during promotion')
            write_json(str(pending),dict(phase='scoped',old=old,new=info))
        write_json(str(pointer),info);pending.unlink();return info

def dry_run_protected_scoped(root,request,candidates):
    """Read-only exact admission preflight; never stage or promote a lot."""
    import sqlite3
    from contextlib import closing
    root=Path(root).resolve();path,lot=location(root);ws=Workspace(path)
    pointer=root/'parsed/run_manifest.json';pending=pending_path(root)
    if pending.exists():raise ValueError('Pending parser publication; recover before dry run')
    rows={r['file_id']:r for r in verify_inputs(root,check_files=False)};recovery=load_approved(root,lot)
    with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)) as db:
        db.row_factory=sqlite3.Row;db.execute('BEGIN')
        old=active(db,lot);revision=ws._revision(db)
        if load_json(str(pointer))!=old or old['extract_inventory']!=inventory_token(db,lot):raise ValueError('Protected baseline pointer or Extract changed')
        require_complete(db,lot);ws._require_projection(db,lot)
        if old['parser'].get('ocr_recovery_revision')!=(fingerprint(recovery) if recovery else None):raise ValueError('Protected overlay generation changed')
        patch,hold=_validate_request(old,revision,request,candidates)
        if source_rows_digest(db,lot)!=request['source_digest'] or fingerprint(sorted(_full_ready(db,lot).items()))!=request['ready_digest']:raise ValueError('Protected full source/READY baseline changed')
        new_hashes=dict(old['document_hashes']);originals={}
        for key,doc in candidates.items():
            originals[key]=_validate_document(ws,db,lot,old,request,patch,doc,rows,recovery,root)
            new_hashes[key]=fingerprint(doc)
        info=_scope_manifest(old,request,new_hashes)
        for key,doc in candidates.items():
            proof=request['documents'][key];previous={p['page_ref']:p for p in originals[key]['pages']}
            prior=_page_projections(db,lot,previous)
            projected=build_document(lot,doc,dict(info,document_hashes={key:new_hashes[key]}),ws._sources(db,lot,key));new=_projection_map(projected)
            for page in doc['pages']:
                ref=page['page_ref'];seal=proof['projections'][ref]
                before=_check_seal(seal,'before',prior[ref],previous[ref])
                if ref in proof['reuse']+proof['hold']:
                    if not _unchanged_projection(prior[ref],new[ref]):raise ValueError('Protected retained projection changed')
                    _check_seal(seal,'after',prior[ref],page)
                else:
                    after=_check_seal(seal,'after',new[ref],page)
                    adds=request['additions'].get(ref);dates=request['date_changes'].get(ref)
                    _event_transition(before['page'],after['page'],(adds or {}).get('events',{}),(dates or {}).get('events',{}),request['run'])
                    _protect_manual_gap_dispositions(before['page'],after['page'])
                    for evidence in (adds,dates):
                        if evidence:_verified_date_page(after['page'],evidence,new=True)
                    if dates:_verified_date_page(before['page'],dates,new=False)
                    if fingerprint(before['decisions'])!=fingerprint(after['decisions']) or fingerprint(before['page'].get('entity_revisions',[]))!=fingerprint(after['page'].get('entity_revisions',[])):raise ValueError('Protected integration decisions/revisions changed')
        if load_approved(root,lot)!=recovery or load_json(str(pointer))!=old or pending.exists():raise ValueError('Protected inputs changed during dry run')
        return dict(status='DRY_RUN_VERIFIED',generation=info['generation'],revision=revision,scoped_parser=info['scoped_parser'],expected_ready_added=hold['expected_ready_added'],publication='shadow')
