"""Read-only page-specific summaries from the fixed Astra proposal journals."""
from collections import Counter
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
import zlib

from api.attendance_preview import summary as attendance_summary
from api.attendance_discovery import summary as attendance_discovery_summary
from api.analysis_history import _digest, _fail, _lot_scope, _read_db, _text
from core.pipeline.fingerprints import code_digest, file_digest, fingerprint
from core.punch_coverage.contract import FRAME, check_box
from core.workspace import coverage_obligations as cov, global_parser_replay as replay

SCHEMA='nursind.coverage_diagnostics_api.v1'
MAX_ITEMS=60
MAX_PAYLOAD=16*1024*1024
CODE=re.compile(r'^[A-Za-z0-9_.:-]{1,128}$')


def code(value,default='OTHER'):
    return value if isinstance(value,str) and CODE.fullmatch(value) else default


def counts(values):
    return {code(k):v for k,v in list(values.items())[:64] if type(v) is int and 0<=v<=10**9}


def unpack(raw):
    if not isinstance(raw,bytes):raise ValueError('invalid_payload')
    decoder=zlib.decompressobj();data=decoder.decompress(raw,MAX_PAYLOAD+1)
    if len(data)>MAX_PAYLOAD or not decoder.eof or decoder.unconsumed_tail or decoder.unused_data:raise ValueError('payload_limit')
    obj=json.loads(data)
    if not isinstance(obj,dict):raise ValueError('invalid_payload')
    return obj


def meta(db,key):
    row=db.execute('select value from meta where key=?',(key,)).fetchone()
    if row is None:return None
    if not isinstance(row[0],str) or len(row[0])>MAX_PAYLOAD:raise ValueError('metadata_limit')
    result=json.loads(row[0])
    if not isinstance(result,dict):raise ValueError('invalid_metadata')
    return result


def visual_producer():
    base=Path(__file__).resolve().parents[1]/'core'/'punch_coverage'
    return code_digest([base/n for n in ('visual_coverage_cli.py','visual_coverage.py','visual.py','missing_token_geometry.py','inventory.py','missing_token_shadow.py')])


def state(status,reason=None,**extra):
    return dict(status=status,reason=reason,coverage_complete_claimed=False,**extra)


def safe_read(root,path,callback):
    # The caller supplies only fixed, revision-derived paths; no paths are accepted from the query.
    if not path.is_file():return state('NOT_RUN','journal_not_available'),None,False
    if path.resolve()!=path or not path.is_relative_to(root):return state('UNAVAILABLE','journal_path_invalid'),None,False
    try:
        with closing(_read_db(path)) as db:
            if not db.execute("select 1 from sqlite_master where type='table' and name='meta'").fetchone():return state('PENDING','journal_initializing'),None,False
            return callback(db)
    except sqlite3.Error as exc:
        if getattr(exc,'sqlite_errorcode',None) in (sqlite3.SQLITE_BUSY,sqlite3.SQLITE_LOCKED):return state('PENDING','journal_busy'),None,False
        return state('UNAVAILABLE','journal_unavailable'),None,False
    except (OSError,ValueError,TypeError,KeyError,OverflowError,zlib.error):return state('UNAVAILABLE','journal_invalid'),None,False


def box(value,allowed):
    if not allowed or value is None:return None
    try:return list(check_box(value))
    except (TypeError,ValueError):return None


def visual_summary(db,revision,block,identity,detail_sha,frame):
    seal=meta(db,'seal')
    if not seal:return state('PENDING','journal_initializing'),None,False
    if seal.get('revision')!=revision or seal.get('block') not in (None,block) or seal.get('policy')!='visual-coverage.v1' or seal.get('producer')!=visual_producer():return state('STALE','visual_producer_seal_mismatch'),None,False
    row=db.execute('select status,detail_sha,payload from pages where lot=? and ref=?',(identity['lot'],identity['ref'])).fetchone()
    if not row:
        summary=meta(db,'summary') or {};return state('UNAVAILABLE' if summary.get('status')=='COMPLETE' else 'PENDING','page_not_in_journal'),seal,False
    if row[1]!=detail_sha:return state('STALE','page_detail_changed'),seal,False
    result=unpack(row[2]);vi=result.get('identity') or {};status=code(row[0])
    if status!=result.get('status') or status not in ('HOLD','CANDIDATES','INDETERMINATE') or result.get('coverage_complete_claimed') is not False:return state('UNAVAILABLE','visual_receipt_invalid'),seal,False
    if not vi:return state('HOLD','visual_evidence_unavailable',limits=[]),seal,False
    if result.get('policy')!=seal['policy']:return state('STALE','visual_receipt_policy_mismatch'),seal,False
    if (vi.get('source_digest')!=identity['source_digest'] or vi.get('page_no')!=identity['page_no'] or vi.get('page_key')!=fingerprint([identity['lot'],identity['ref']]) or identity['layout_revision'] and vi.get('layout_revision')!=identity['layout_revision']):return state('STALE','visual_page_identity_mismatch'),seal,False
    bound=result.get('frame_bound') is True
    if bound and (result.get('coordinate_frame')!=FRAME or any(vi.get(k)!=identity.get(k) for k in ('rotation_ccw','width','height'))):return state('STALE','visual_frame_mismatch'),seal,False
    allowed=bool(bound and frame)
    candidates=result.get('candidates') or [];items=[]
    for i,c in enumerate(candidates[:MAX_ITEMS]):
        items.append(dict(key=f'visual-{i}',kind=code(c.get('kind')),status=code(c.get('status')),scope=code(c.get('scope')),bbox=box(c.get('bbox'),allowed)))
    limits=[code(x) for x in (result.get('limits') or [])[:32]]
    return state(status,'visual_frame_unbound' if not bound else 'visual_limits' if limits else None,
        frame_bound=allowed,raster_status=code(result.get('raster_status')),limits=limits,counts=counts(result.get('counts') or {}),candidate_count=len(candidates),listed=len(items),items=items,
        no_candidates_is_blank=False,blank_verified=False),seal,allowed


def replay_summary(db,revision,block,identity,doc,detail,live):
    seal=meta(db,'identity')
    if not seal:return state('PENDING','journal_initializing'),None,False
    if seal.get('revision')!=revision or seal.get('selection') not in (None,block) or seal.get('schema')!=replay.SCHEMA or seal.get('replay_code')!=file_digest(Path(replay.__file__)) or seal.get('parser')!=replay.current_parser() or seal.get('composition')!=replay.POLICY:return state('STALE','replay_producer_seal_mismatch'),None,False
    row=db.execute('select status,receipt from documents where lot=? and doc=?',(identity['lot'],doc)).fetchone()
    if not row:
        n,p=db.execute('select count(*),coalesce(sum(pages),0) from documents').fetchone();complete=n==seal.get('documents') and p==seal.get('pages')
        return state('UNAVAILABLE' if complete else 'PENDING','document_not_in_journal'),seal,False
    receipt=unpack(row[1]);status=row[0]
    if status=='HOLD':return state('HOLD',code(receipt.get('reason'),'replay_document_hold')),seal,False
    rs=[r for r in receipt.get('receipts',[]) if r.get('ref')==identity['ref']]
    if status!='REPLAYED' or len(rs)!=1 or receipt.get('publication')!='PROPOSAL_ONLY' or receipt.get('source_digest')!=identity['source_digest'] or not _digest(receipt.get('candidate_digest')):return state('UNAVAILABLE','replay_receipt_invalid'),seal,False
    r=rs[0]
    if r.get('source_digest')!=identity['source_digest'] or r.get('layout_revision')!=identity['layout_revision'] or r.get('baseline_detail_sha')!=fingerprint(detail) or not _digest(r.get('candidate_detail_sha')):return state('STALE','replay_page_identity_mismatch'),seal,False
    sources=replay.Workspace._sources(None,live,identity['lot'],doc)
    if receipt.get('source_rows_digest')!=fingerprint(sources) or set(r.get('sources',[]))!={s['id'] for s in sources if s['ref']==identity['ref']}:return state('STALE','replay_sources_changed'),seal,False
    d=r.get('effective') or {};page=detail['page']
    if d.get('before')!=len(replay.event_map(page)) or d.get('gap_before')!=fingerprint(page['gaps']) or d.get('state_before')!=page['quality'].get('functional_state'):return state('STALE','replay_delta_baseline_changed'),seal,False
    delta=counts({k:d.get(k) for k in ('before','after','added_occurrences','removed_occurrences')})
    if len(delta)!=4:return state('UNAVAILABLE','replay_delta_invalid'),seal,False
    delta.update(semantic_changed=len(d.get('semantic_changed_ids') or []),gaps_changed=d.get('gap_before')!=d.get('gap_after'))
    return state('REPLAYED',None,delta=delta,isolated_simulation=True,publication='PROPOSAL_ONLY'),seal,False


def obligation_summary(db,revision,block,identity,detail_sha,allowed,visual_seal,replay_seal):
    seal=meta(db,'seal')
    if not seal:return state('PENDING','journal_initializing'),None,False
    if seal.get('revision')!=revision or seal.get('block') not in (None,block) or seal.get('schema')!=cov.SCHEMA or seal.get('producer')!=cov.policy_digest():return state('STALE','obligation_producer_seal_mismatch'),None,False
    if (visual_seal and visual_seal not in seal.get('visual',[])) or (replay_seal and replay_seal not in seal.get('replay',[])):return state('STALE','obligation_upstream_seal_mismatch'),seal,False
    row=db.execute('select status,detail_sha,payload from pages where lot=? and ref=?',(identity['lot'],identity['ref'])).fetchone()
    if not row:
        summary=meta(db,'summary') or {};complete=summary.get('processed') is not None and summary.get('processed')==summary.get('expected_pages')
        return state('UNAVAILABLE' if complete else 'PENDING','page_not_in_journal'),seal,False
    if row[1]!=detail_sha:return state('STALE','page_detail_changed'),seal,False
    obj=unpack(row[2]);i=obj.get('identity') or {};status=row[0]
    if status not in ('UNRESOLVED','INDETERMINATE') or status!=obj.get('status') or obj.get('publication')!='PROPOSAL_ONLY' or obj.get('coverage_complete_claimed') is not False:return state('UNAVAILABLE','obligation_receipt_invalid'),seal,False
    if any(i.get(k)!=identity.get(k) for k in ('lot','ref','source_digest','page_no','page_sha','layout_revision','rotation_ccw','frame','width','height')):return state('STALE','obligation_page_identity_mismatch'),seal,False
    all_items=obj.get('obligations') or [];items=[]
    for n,item in enumerate(sorted(all_items,key=lambda x:x.get('status')!='OPEN')[:MAX_ITEMS]):
        items.append(dict(key=f'obligation-{n}',kind=code(item.get('reason')),producer=code(item.get('producer')),status=code(item.get('status')),proposal=code(item.get('proposal')),bbox=box(item.get('bbox'),allowed)))
    return state(status,None,total=len(all_items),listed=len(items),status_counts=counts(Counter(code(x.get('status')) for x in all_items)),proposal_counts=counts(Counter(code(x.get('proposal')) for x in all_items)),items=items,
        no_candidates_is_blank=False,blank_verified=False,publication='PROPOSAL_ONLY'),seal,allowed


def get(workspace,block,catalog_revision,q):
    lot=_text(q,'lot');ref=_text(q,'ref')
    if not _lot_scope(block,lot):_fail(400,'analysis_invalid_lot')
    workspace=Path(workspace).resolve();root=workspace.parent;diag=root/'diagnostics'
    with closing(_read_db(workspace)) as live:
        r=live.execute("select value from metadata where key='revision'").fetchone()
        if not r or int(r[0])!=int(catalog_revision):_fail(409,'coverage_workspace_revision_changed')
        rev=int(r[0]);row=live.execute('select p.doc,d.payload from pages p join detail_projection d using(lot,ref) where p.lot=? and p.ref=?',(lot,ref)).fetchone()
        if row is None:_fail(404,'analysis_page_not_found')
        detail=unpack(row[1]);page=detail['page'];identity=cov.binding(lot,ref,page);detail_sha=sha256(row[1]).hexdigest()
        layout=(page.get('integration_context') or {}).get('spatial_context') or {};geom=page.get('geometry') or {}
        frame=identity['frame']==FRAME and not ((page.get('integration_context') or {}).get('page') or {}).get('source_mismatch') and not any(layout.get(k) or geom.get(k) for k in ('ocr_deskew_degrees','deskew_angle','deskew_degrees','deskew'))
        visual,vseal,allowed=safe_read(root,diag/f'visual-coverage-v1-rev{rev}'/'all.sqlite',lambda db:visual_summary(db,rev,block,identity,detail_sha,frame))
        parser,rseal,_=safe_read(root,diag/'global-parser-replay'/('b1.sqlite' if block=='Blocco 1' else 'b2.sqlite'),lambda db:replay_summary(db,rev,block,identity,row[0],detail,live))
        obligations,_,_=safe_read(root,diag/'coverage-obligations-v1'/'full.sqlite',lambda db:obligation_summary(db,rev,block,identity,detail_sha,allowed,vseal,rseal))
        attendance=attendance_summary(workspace,live,rev,lot,row[0])
        attendance['discovery']=attendance_discovery_summary(workspace,live,rev,lot,ref)
        return dict(schema=SCHEMA,workspace_revision=rev,page=dict(lot=lot,ref=ref,doc=row[0],number=identity['page_no'],source_digest=identity['source_digest'],layout_revision=identity['layout_revision']),freshness=dict(overlay_allowed=allowed,coordinate_space=FRAME if allowed else None),visual=visual,replay=parser,obligations=obligations,attendance=attendance,coverage_complete_claimed=False,publication='PROPOSAL_ONLY')
