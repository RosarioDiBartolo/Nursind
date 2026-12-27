"""Protected metadata-only parser gap proof admission.

Existing canonical Parsed page JSON and scoped manifest; no new catalog,
sources, raw gap/entity changes, OCR or parser execution. Only explicit sealed
input and existing lock/pending-pointer protocol can publish.
"""
from collections import Counter,defaultdict
from contextlib import ExitStack
from copy import deepcopy
import json
from pathlib import Path
import zlib
from core.drive.io_json import load_json,write_json
from core.drive.scan.inventory import location
from core.events.extraction.ocr_recovery_overlay import load_approved
from core.pipeline.checkpoint_store import require_complete
from core.pipeline.fingerprints import fingerprint,file_digest
from core.semantic.source import pending_path
from core.semantic.models import validate_document
from core.workspace.parser_gap_proofs import FIELD,strip_packets,sealed
from core.workspace.parsed import active,inventory_token
from core.workspace.scoped_parser import (SCHEMA as MANIFEST_SCHEMA,METADATA_CONTRACT,append_scope,
    verify_scope_manifest,scoped_page_proofs,_locks,_page_projections,_unchanged_projection,_full_ready)
from core.workspace.protected_scoped_parser import source_rows_digest,_projection_map,_decode_projection,projection_digests
from core.workspace.projection import (build_document,identities,proof_document,LEGACY_COMPATIBLE,POLICY)
from core.workspace.store import Workspace,dump

SCHEMA='nursind.parser_gap_proof_metadata_admission.v1'


def need(ok,message):
    if not ok:raise ValueError(message)


def make_manifest(old,key,candidate,packets,proof_digest):
    verify_scope_manifest(old)
    scope=deepcopy(old['scoped_parser']);head=scope['documents'][key]
    prior_origins=scoped_page_proofs(old,key)
    packet_ids={p['page_ref']:p['packet_id'] for p in packets}
    need(set(packet_ids)<=set(prior_origins) and len(packet_ids)==len(packets),'metadata_targets_not_prior_protected_parser_origins')
    need(not proof_document(old,key),'existing_metadata_proof_scope_requires_explicit_migration')
    receipt=dict(contract=METADATA_CONTRACT,previous_generation=old['generation'],previous_digest=old['document_hashes'][key],
                digest=fingerprint(candidate),input_fingerprint=head['input_fingerprint'],run=deepcopy(head['run']),
                patch='parser-gap-proof-metadata-v1',parse=[],reuse=[p['page_ref'] for p in candidate['pages']],hold=[],
                metadata_proofs=packet_ids,proof_digest=proof_digest)
    append_scope(scope,key,receipt)
    scope.update(predecessor_generation=old['generation'],predecessor_parser_revision=old['parser_revision'])
    hashes=dict(old['document_hashes']);hashes[key]=receipt['digest']
    info=dict(old,document_hashes=hashes,scoped_parser=scope)
    info['parser_revision']=fingerprint([old['parser_revision'],scope])
    info['generation']=fingerprint([MANIFEST_SCHEMA,old['generation'],info['parser_revision'],hashes])
    verify_scope_manifest(info)
    need(scoped_page_proofs(info,key)==prior_origins,'parser_origin_relabel')
    return info


def ready_rows(db,lot,doc):
    return [tuple(r) for r in db.execute('select r.lot,r.ref,r.entity_id,r.payload from pages p cross join ready_projection r on r.lot=p.lot and r.ref=p.ref where p.lot=? and p.doc=? order by r.ref,r.entity_id',(lot,doc))]


def raw_rows(db,lot,doc):
    """Retain exact Parsed entity/gap rowid and serialized bytes."""
    result={}
    for table in ('parsed_entities','parsed_gaps'):
        result[table]=fingerprint([tuple(r) for r in db.execute(f'select r.rowid,r.* from pages p cross join {table} r on r.lot=p.lot and r.ref=p.ref where p.lot=? and p.doc=? order by r.ref,r.ordinal',(lot,doc))])
    return result


def prepared(ws,db,lot,packets,proof,*,lot_source_digest):
    key=proof['document'];old=active(db,lot);need(old['generation']==proof['old_generation'],'stale_document_generation')
    need(source_rows_digest(db,lot)==lot_source_digest and source_rows_digest(db,lot,key)==proof['source_rows_digest'],'source_rows_changed')
    original,=ws._baseline(db,lot,key,parsed=old)[0]
    need(fingerprint(original)==proof['old_document_digest']==old['document_hashes'][key],'old_document_changed')
    prev={p['page_ref']:p for p in original['pages']};prior=_page_projections(db,lot,prev)
    sources=ws._sources(db,lot,key);selected={p['page_ref']:p for p in packets}
    need(len(selected)==len(packets) and set(selected)<=set(prev),'bad_proof_scope')
    candidate=deepcopy(original)
    for page in candidate['pages']:
        ref=page['page_ref']
        if ref not in selected:continue
        packet=selected[ref]
        need(sealed(packet,'packet_id') and packet['admitted_revision']==ws._revision(db) and packet['lot']==lot
             and not any(s['ref']==ref for s in sources) and FIELD not in page['integration_context'],'proof_packet_or_prior_source_changed')
        need(page['page_record']['source_digest']==packet['source_digest'] and page['diagnostics']['layout_revision']==packet['layout_revision'],'proof_source_layout_changed')
        page['integration_context'][FIELD]=[packet]
        test=deepcopy(page);test['integration_context'].pop(FIELD)
        need(test==prev[ref],'metadata_only_transition_failed')
    validate_document(candidate)
    need(fingerprint(candidate)==proof['candidate_document_digest'],'candidate_document_changed')
    info=make_manifest(old,key,candidate,packets,fingerprint(proof))
    projected=build_document(lot,candidate,dict(info,document_hashes={key:fingerprint(candidate)}),sources);new=_projection_map(projected)
    need(set(new)==set(prior)==set(prev),'projection_scope_changed')
    before_ready=ready_rows(db,lot,key)
    need(sorted(projected['ready'])==sorted(before_ready) and fingerprint(sorted(before_ready))==proof['ready_projection_sha'],'READY_rows_changed')
    retained={};covered=0;selected_count=0
    for p in candidate['pages']:
        ref=p['page_ref'];bd,br=_decode_projection(prior[ref]);ad,ar=_decode_projection(new[ref]);bp,ap=bd['page'],ad['page'];seal=proof['pages'][ref]
        need(projection_digests(bd,br,prev[ref])==seal['before'],'prior_projection_changed')
        if ref not in selected:
            need(_unchanged_projection(prior[ref],new[ref]),'unselected_projection_changed');retained[ref]=prior[ref]
            # Earlier dry computes pure projection digests; preserve actual
            # old bytes on unchanged siblings even tolerated empty schema drift.
            need(projection_digests(ad,ar,p)==seal['after'],'unselected_dry_projection_changed')
            continue
        need(projection_digests(ad,ar,p)==seal['after'],'target_dry_projection_changed')
        log=ap.get('parser_gap_proof_replay') or []
        need(log and log[0]['status']=='COVERED' and log[0]['covered']==sorted(g['gap_id'] for g in selected[ref]['proofs']),'coverage_proof_not_exact')
        need(strip_packets(ap)==bp and all(ad[k]==bd[k] for k in bd if k!='page'),'nonproof_effective_fields_changed')
        b=next(r[1] for r in br if r[0]=='effective');a=next(r[1] for r in ar if r[0]=='effective')
        fields=('events','state','delivery_gap','delivery_counts','review_status','manual_reviewed','manual_classification','manual_closed','ready_by_origin')
        need(all(a[k]==b[k] for k in fields) and next(r for r in ar if r[0]=='parsed')==next(r for r in br if r[0]=='parsed'),'protected_page_state_or_raw_projection_changed')
        covered+=len(log[0]['covered']);selected_count+=1
    # Keep untouched sibling projection bytes in projected result rather than
    # writing then restoring. Only selected page detail and effective row differ.
    projected['details']=[r if r[1] not in retained else (lot,r[1],retained[r[1]][0]) for r in projected['details']]
    projected['rows']=[r if r[1] not in retained else (lot,r[1],*next(row for row in retained[r[1]][1] if row[0]==r[2])) for r in projected['rows']]
    return dict(lot=lot,key=key,old=old,info=info,candidate=candidate,projected=projected,
                prior=prior,retained=retained,selected=selected,packets=packets,
                keys=identities(fingerprint(candidate),sources,proof_packets=True),raw_sha=raw_rows(db,lot,key),
                ready=before_ready,lot_ready=_full_ready(db,lot),lot_sources=lot_source_digest,
                detached=fingerprint([tuple(r) for r in db.execute('select * from detached_sources where lot=? order by id,generation',(lot,))]),
                counts=dict(covered=covered,selected=selected_count,siblings=len(retained),document_pages=len(prev),ready=len(before_ready)))


def apply_prepared(ws,db,item):
    lot,key=item['lot'],item['key'];old=item['old'];info=item['info']
    need(active(db,lot)==old,'manifest_compare_and_swap_failed')
    for p in item['candidate']['pages']:
        if p['page_ref'] not in item['selected']:continue
        # The only canonical data mutation: metadata in the page payload.
        ref=p['page_ref'];before=db.execute('select payload from pages where lot=? and ref=? and doc=?',(lot,ref,key)).fetchone()
        need(before is not None,'missing_page_preimage')
        payload=json.loads(before[0]);expected=deepcopy(payload);expected['integration_context'][FIELD]=[item['selected'][ref]]
        candidate_payload={k:v for k,v in p.items() if k not in ('entities','gaps')}
        need(candidate_payload==expected,'canonical_payload_not_metadata_only')
        cur=db.execute('update pages set payload=? where lot=? and ref=? and doc=? and payload=?',(dump(candidate_payload),lot,ref,key,before[0]))
        need(cur.rowcount==1,'page_compare_and_swap_failed')
    ws._write_projection(db,lot,item['projected'],item['keys'])
    need(raw_rows(db,lot,key)==item['raw_sha'] and ready_rows(db,lot,key)==item['ready'] and _full_ready(db,lot)==item['lot_ready'],'raw_or_READY_data_changed')
    need(source_rows_digest(db,lot)==item['lot_sources'] and fingerprint([tuple(r) for r in db.execute('select * from detached_sources where lot=? order by id,generation',(lot,))])==item['detached'],'sources_changed')
    after=_page_projections(db,lot,item['prior'])
    need(all(after[ref]==raw for ref,raw in item['retained'].items()),'sibling_bytes_changed')
    stored,=ws._baseline(db,lot,key,parsed=info)[0];need(fingerprint(stored)==info['document_hashes'][key],'stored_metadata_document_changed')
    db.execute('update lots set manifest=?,projection_policy=? where id=?',(dump(info),POLICY,lot))
    return info


def publish_batch(ws,roots,plan,dry,*,lot_source_digests,external_check,expected_generations=None,expected_counts=None,interrupt_after_pending=False,interrupt_after_commit=False):
    """One global writer CAS and existing per-lot pending-pointer protocol.

    Called only by real guarded entry point or exact isolated fixture with
    explicit source-scope digests. Two lot pointers recover independently
    against a single atomic DB commit. No receipt is represented as a parser run.
    """
    need(LEGACY_COMPATIBLE,'projection_policy_compatibility_not_verified')
    need(sealed(plan,'id') and sealed(dry,'id') and plan['revision']==dry['revision'],'invalid_plan_or_dry')
    groups=defaultdict(list)
    for p in plan['packets']:groups[p['lot']].append(p)
    proofs={x['lot']:x for x in dry['documents']}
    need(set(groups)==set(proofs)==set(roots)==set(lot_source_digests),'lot_scope_mismatch')
    need(all(location(root)==(ws.path,lot) for lot,root in roots.items()),'workspace_pointer_scope_mismatch')
    with ExitStack() as stack:
        for lot in sorted(roots):stack.enter_context(_locks(ws,lot,roots[lot]))
        need(not any(pending_path(root).exists() for root in roots.values()),'pending_pointer_requires_recovery')
        with ws.transaction(write=True) as db:
            ws._check(db,plan['revision'])
            external_check(db,roots)
            items=[]
            for lot in sorted(roots):
                old=active(db,lot);need(load_json(str(roots[lot]/'parsed/run_manifest.json'))==old,'pointer_changed')
                ws._require_projection(db,lot)
                items.append(prepared(ws,db,lot,groups[lot],proofs[lot],lot_source_digest=lot_source_digests[lot]))
            counts=Counter()
            for item in items:counts.update(item['counts'])
            generations={i['lot']:i['info']['generation'] for i in items}
            need(expected_generations is None or generations==expected_generations,'guarded_generation_changed')
            need(expected_counts is None or dict(counts)==expected_counts,'guarded_counts_changed')
            for item in items:apply_prepared(ws,db,item)
            external_check(db,roots)
            revision=ws._record(db,'protected_parser_gap_proof_metadata','Blocco 1',detail=dict(lots=sorted(roots),plan=plan['id'],counts=dict(counts)))
            for item in items:
                write_json(str(pending_path(roots[item['lot']])),dict(phase='scoped',old=item['old'],new=item['info']))
            if interrupt_after_pending:raise RuntimeError('fixture_interruption_before_commit')
        if interrupt_after_commit:raise RuntimeError('fixture_interruption_after_commit')
        for item in items:
            root=roots[item['lot']];write_json(str(root/'parsed/run_manifest.json'),item['info']);pending_path(root).unlink()
        return dict(schema=SCHEMA,revision=revision,counts=dict(counts),generations={i['lot']:i['info']['generation'] for i in items},publication='COMMITTED_AND_VERIFIED')

