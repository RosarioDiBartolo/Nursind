"""Read-only, revision-bound history of Analyze Documents sidecar jobs."""
from contextlib import closing, contextmanager
import json
from pathlib import Path
import re
import sqlite3
import zlib

from core.pipeline.fingerprints import fingerprint
from core.workspace.block_catalog import read_blocks

SCHEMA = 'nursind.analyze_documents.v1'
API_SCHEMA = 'nursind.analyze_history_api.v1'
ROUTES = frozenset({
    '/api/workspace/analysis/status', '/api/workspace/analysis/jobs',
    '/api/workspace/analysis/pages', '/api/workspace/analysis/history',
    '/api/workspace/analysis/iteration', '/api/workspace/analysis/reanalysis',
    '/api/workspace/analysis/reanalysis/result', '/api/workspace/analysis/coverage-diagnostics',
    '/api/workspace/analysis/ocr-readings',
})
BLOCK_SLUGS = {'Blocco 1': 'blocco-1', 'Blocco 2-input': 'blocco-2-input'}
PAGE_STATES = frozenset({'PENDING','COMPLETE_ANALYSIS','HOLD','STALE','ERROR'})
JOB_STATES = frozenset({'RUNNING','PAUSED_BUDGET','COMPLETE_ANALYSIS','COMPLETE_WITH_HOLD','ERROR'})
HEX = re.compile(r'^[0-9a-f]{64}$')
IDENT = re.compile(r'^[A-Za-z0-9_.-]{1,128}$')
MAX_JSON = 8 * 1024 * 1024
# Workspace lot manifests are trusted stored metadata, not transported evidence.
MAX_WORKSPACE_MANIFEST = 64 * 1024 * 1024
MAX_SEAL_IDS = 20000
MAX_RESPONSE = 4 * 1024 * 1024
EVIDENCE_ENCODING = 'json-or-zlib-v1'


class AnalysisHistoryError(Exception):
    def __init__(self,status,code):
        super().__init__(code);self.status=status;self.code=code


def _fail(status,code):
    raise AnalysisHistoryError(status,code)


def _read_db(path):
    conn=sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True,timeout=1.0)
    try:
        conn.row_factory=sqlite3.Row;conn.execute('PRAGMA query_only=ON');conn.execute('BEGIN')
        return conn
    except BaseException:
        conn.close();raise


def _json(value):
    if not isinstance(value,str) or len(value)>MAX_JSON:_fail(409,'analysis_payload_invalid')
    try:
        return json.loads(value,parse_constant=lambda _: _fail(409,'analysis_payload_invalid'))
    except (ValueError,TypeError,RecursionError):_fail(409,'analysis_payload_invalid')


def _workspace_manifest_fingerprint(value):
    """Hash the exact canonical trusted Workspace manifest independently of API evidence limits."""
    if not isinstance(value,str) or len(value)>MAX_WORKSPACE_MANIFEST:return None
    try:
        data=json.loads(value,parse_constant=lambda _: (_ for _ in ()).throw(ValueError('invalid JSON constant')))
        return fingerprint(data) if isinstance(data,dict) else None
    except (ValueError,TypeError,RecursionError):return None


def _evidence_text(raw,encoding):
    if isinstance(raw,str):return raw
    if not isinstance(raw,bytes) or encoding!=EVIDENCE_ENCODING:_fail(409,'analysis_evidence_encoding_invalid')
    try:
        decoder=zlib.decompressobj();decoded=decoder.decompress(raw,MAX_JSON+1)
        if len(decoded)>MAX_JSON or not decoder.eof or decoder.unconsumed_tail or decoder.unused_data:_fail(409,'analysis_evidence_decompression_invalid')
        return decoded.decode('utf-8')
    except (zlib.error,UnicodeError):_fail(409,'analysis_evidence_decompression_invalid')


def assert_thumbnail_binding(payload,q,layout_source,orientation):
    source=q.get('expected_source_sha256');layout=q.get('expected_layout_revision')
    if source is None and layout is None:return
    if not _digest(source) or not _digest(layout) or layout_source!='semantic' or orientation!='ocr':_fail(400,'analysis_thumbnail_binding_invalid')
    pages=payload.get('layout',{}).get('pages',[])
    if payload.get('extraction',{}).get('source_sha256')!=source or len(pages)!=1 or fingerprint(pages[0])!=layout:_fail(409,'analysis_thumbnail_identity_changed')
    from core.workspace.semantic_geometry import frame_status
    if frame_status(pages[0]) != 'verified':_fail(409,'analysis_thumbnail_geometry_unknown')


def _obj(value):
    result=_json(value)
    if not isinstance(result,dict):_fail(409,'analysis_payload_invalid')
    return result


def _int(q,key,default,minimum,maximum):
    value=q.get(key,default)
    if isinstance(value,bool) or not re.fullmatch(r'[0-9]+',str(value)):_fail(400,'analysis_invalid_'+key)
    number=int(value)
    if not minimum<=number<=maximum:_fail(400,'analysis_invalid_'+key)
    return number


def _text(q,key,*,required=True,maximum=4096):
    value=q.get(key)
    if value is None and not required:return None
    if not isinstance(value,str) or not value or len(value)>maximum or '\x00' in value:_fail(400,'analysis_invalid_'+key)
    return value


def _digest(value):return isinstance(value,str) and HEX.fullmatch(value) is not None


def _lot_scope(block,lot):
    return isinstance(lot,str) and lot.startswith(block+'/') and all(x not in ('','.','..') for x in lot.split('/')) and '\\' not in lot


class AnalysisHistory:
    def __init__(self,workspace):
        self.workspace=Path(workspace).resolve();self.root=self.workspace.parent

    def _block(self,q):
        block=_text(q,'block',maximum=128)
        if block not in BLOCK_SLUGS:_fail(404,'analysis_unknown_block')
        catalog=read_blocks(self.workspace)
        if not any(x['scope']==block for x in catalog['blocks']):_fail(404,'analysis_unknown_block')
        expected=self.root/'diagnostics'/'analyze-documents'/BLOCK_SLUGS[block]/'analysis.sqlite'
        # Never accept a path from the request or escape the authorized runs root.
        if expected.resolve()!=expected or not expected.is_relative_to(self.root):_fail(409,'analysis_sidecar_path_invalid')
        return block,expected,catalog['workspace_revision']

    @contextmanager
    def _db(self,path):
        if not path.is_file():_fail(404,'analysis_not_started')
        with closing(_read_db(path)) as db:
            schema=db.execute("select value from metadata where key='schema'").fetchone()
            if not schema or schema[0]!=SCHEMA:_fail(409,'analysis_schema_incompatible')
            yield db

    @staticmethod
    def _job(db,block,q):
        ident=_text(q,'job_id',required=False,maximum=128)
        if ident is not None and not IDENT.fullmatch(ident):_fail(400,'analysis_invalid_job_id')
        if ident is None:
            row=db.execute('SELECT * FROM jobs WHERE block=? ORDER BY created DESC,job_id DESC LIMIT 1',(block,)).fetchone()
        else:row=db.execute('SELECT * FROM jobs WHERE block=? AND job_id=?',(block,ident)).fetchone()
        if row is None:_fail(404,'analysis_job_not_found')
        return row

    @staticmethod
    def _job_json(row,revision):
        result=dict(row)
        if result['status'] not in JOB_STATES or not _digest(result['policy_sha']):_fail(409,'analysis_job_invalid')
        result['summary']=_obj(result.pop('summary_json') or '{}');result['workspace_revision']=revision
        result['snapshot_status']='current' if result['snapshot_revision']==revision else 'historical'
        result['analysis_completion_is_coverage']=False # job completion never asserts source coverage
        return result

    @staticmethod
    def _page_json(row,block):
        result=dict(row)
        if not _lot_scope(block,result['lot']) or result['status'] not in PAGE_STATES:_fail(409,'analysis_page_invalid')
        if any(result.get(k) is not None and not _digest(result[k]) for k in ('source_digest','layout_revision','page_sha','manifest_sha')):_fail(409,'analysis_page_invalid')
        result['summary']=_obj(result.pop('summary_json') or '{}');result['predecessor']=_obj(result.pop('predecessor_json') or '{}')
        result['analysis_completion_is_coverage']=False
        return result

    @staticmethod
    def _page(db,job,block,q):
        lot=_text(q,'lot');ref=_text(q,'ref')
        if not _lot_scope(block,lot):_fail(400,'analysis_invalid_lot')
        row=db.execute('SELECT * FROM pages WHERE job_id=? AND lot=? AND ref=?',(job['job_id'],lot,ref)).fetchone()
        if row is None:_fail(404,'analysis_page_not_found')
        return row

    def _freshness(self,p):
        # Historical evidence is always readable, but showing it on the live
        # page requires exact source, layout, Effective and document provenance.
        verdict={'status':'unavailable','overlay_allowed':False,'workspace_revision':None,
                 'source_match':False,'layout_match':False,'page_match':False,
                 'composition_match':False,'projection_match':False,'manifest_match':False,'orientation_known':False}
        with closing(_read_db(self.workspace)) as db:
            revision=db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()
            verdict['workspace_revision']=revision[0] if revision else None
            current=db.execute('''SELECT p.doc,d.payload,l.manifest,k.composition_key,k.projection_key
                FROM pages p JOIN detail_projection d ON d.lot=p.lot AND d.ref=p.ref
                JOIN lots l ON l.id=p.lot JOIN document_projection k ON k.lot=p.lot AND k.doc=p.doc
                WHERE p.lot=? AND p.ref=?''',(p['lot'],p['ref'])).fetchone()
            if not current:return verdict
            try:
                # This is the single exact current page only, not a bulk scan.
                live=json.loads(zlib.decompress(current['payload']))['page']
                ctx=(live.get('integration_context') or {}).get('page') or {}
                record_source=live.get('page_record',{}).get('source_digest');context_source=ctx.get('source_digest');source=record_source or context_source
                geometry=live.get('geometry') or {};layout=geometry.get('layout_revision');rotation=geometry.get('rotation_ccw')
                verdict.update(source_match=bool(_digest(source) and source==p.get('source_digest') and (not record_source or not context_source or record_source==context_source) and not ctx.get('source_mismatch') and not live.get('page_record',{}).get('source_mismatch')),
                        layout_match=bool(_digest(layout) and layout==p.get('layout_revision')),
                        page_match=fingerprint(live)==p.get('page_sha') and current['doc']==p.get('doc'),
                        composition_match=current['composition_key']==p.get('composition_key'),
                        projection_match=current['projection_key']==p.get('projection_key'),
                        manifest_match=bool(p.get('manifest_sha') and _workspace_manifest_fingerprint(current['manifest'])==p.get('manifest_sha')),
                        orientation_known=type(rotation) is int and rotation in (0,90,180,270))
                exact=all(verdict[k] for k in ('source_match','layout_match','page_match','composition_match','projection_match','manifest_match'))
                usable=p['status'] in {'COMPLETE_ANALYSIS','HOLD'} and exact
                from core.workspace.semantic_geometry import verified_page_frame
                allowed=usable and verified_page_frame(live)
                verdict.update(status='exact_current_page' if allowed else 'orientation_unverified' if usable else 'historical_or_changed',overlay_allowed=allowed)
            except (TypeError,ValueError,KeyError,zlib.error):verdict['status']='unavailable'
        return verdict

    @staticmethod
    def _iteration_json(row):
        data=dict(row)
        if not _digest(data['input_digest']) or not _digest(data['output_digest']):_fail(409,'analysis_iteration_invalid')
        data['summary']=_obj(data.pop('summary_json'));data['input_digest_status']='recorded';data['output_digest_status']='recorded'
        return data

    def get(self,route,q):
        if route not in ROUTES:_fail(404,'analysis_unknown_route')
        try:
            block,path,revision=self._block(q)
            if route.endswith('/ocr-readings'):
                from api.ocr_readings import get as ocr_readings_get
                return ocr_readings_get(self.workspace,block,revision,q)
            if route.endswith('/coverage-diagnostics'):
                from api.coverage_diagnostics import get as diagnostics_get
                return diagnostics_get(self.workspace,block,revision,q)
            if route.endswith('/status') and not path.is_file():
                return {'schema':API_SCHEMA,'block':block,'workspace_revision':revision,'state':'NOT_STARTED','job':None}
            with self._db(path) as db:
                envelope={'schema':API_SCHEMA,'block':block,'workspace_revision':revision}
                if route.endswith('/jobs'):
                    offset=_int(q,'offset',0,0,10000000);limit=_int(q,'limit',20,1,100)
                    rows=db.execute('SELECT * FROM jobs WHERE block=? ORDER BY created DESC,job_id DESC LIMIT ? OFFSET ?',(block,limit,offset)).fetchall()
                    total=db.execute('SELECT count(*) FROM jobs WHERE block=?',(block,)).fetchone()[0]
                    return {**envelope,'jobs':[self._job_json(r,revision) for r in rows],'offset':offset,'limit':limit,'total':total}
                try:job=self._job(db,block,q)
                except AnalysisHistoryError as exc:
                    if route.endswith('/status') and q.get('job_id') is None and exc.code=='analysis_job_not_found':return {**envelope,'state':'NOT_STARTED','job':None}
                    raise
                job_data=self._job_json(job,revision);envelope['job']=job_data
                if route.endswith('/status'):
                    return {**envelope,'state':job_data['status']}
                if route.endswith('/pages'):
                    status=_text(q,'status',required=False,maximum=32);lot=_text(q,'lot',required=False)
                    if status is not None and status not in PAGE_STATES:_fail(400,'analysis_invalid_status')
                    if lot is not None and not _lot_scope(block,lot):_fail(400,'analysis_invalid_lot')
                    offset=_int(q,'offset',0,0,10000000);limit=_int(q,'limit',50,1,200)
                    where=['job_id=?'];args=[job['job_id']]
                    if status is not None:where.append('status=?');args.append(status)
                    if lot is not None:where.append('lot=?');args.append(lot)
                    clause=' AND '.join(where);total=db.execute(f'SELECT count(*) FROM pages WHERE {clause}',args).fetchone()[0]
                    rows=db.execute(f'SELECT * FROM pages WHERE {clause} ORDER BY lot,ref LIMIT ? OFFSET ?',(*args,limit,offset)).fetchall()
                    return {**envelope,'pages':[self._page_json(r,block) for r in rows],'offset':offset,'limit':limit,'total':total}
                page=self._page(db,job,block,q);data=self._page_json(page,block);fresh=self._freshness(data);envelope.update(page=data,freshness=fresh)
                if fresh['workspace_revision'] is not None:
                    envelope['workspace_revision']=fresh['workspace_revision'];envelope['job']=self._job_json(job,fresh['workspace_revision'])
                args=(job['job_id'],page['lot'],page['ref'])
                if route.endswith('/reanalysis') or route.endswith('/reanalysis/result'):
                    from api.analysis_history_bridge import get as bridge_get
                    return bridge_get(self,db,path,job,data,envelope,q,route)
                if route.endswith('/history'):
                    offset=_int(q,'offset',0,0,10000000);limit=_int(q,'limit',25,1,100)
                    rows=db.execute('SELECT * FROM iterations WHERE job_id=? AND lot=? AND ref=? ORDER BY iteration LIMIT ? OFFSET ?',(*args,limit,offset)).fetchall()
                    total=db.execute('SELECT count(*) FROM iterations WHERE job_id=? AND lot=? AND ref=?',args).fetchone()[0]
                    return {**envelope,'iterations':[self._iteration_json(r) for r in rows],'offset':offset,'limit':limit,'total':total}
                iteration=_int(q,'iteration',None,0,100000);row=db.execute('SELECT * FROM iterations WHERE job_id=? AND lot=? AND ref=? AND iteration=?',(*args,iteration)).fetchone()
                if row is None:_fail(404,'analysis_iteration_not_found')
                kind=_text(q,'kind',required=False,maximum=128);offset=_int(q,'offset',0,0,10000000);limit=_int(q,'limit',100,1,200)
                args=(*args,iteration);counts={r[0]:r[1] for r in db.execute('SELECT kind,count(*) FROM evidence WHERE job_id=? AND lot=? AND ref=? AND iteration=? GROUP BY kind',args)}
                iteration_data=self._iteration_json(row)
                if sum(counts.values())<=MAX_SEAL_IDS:
                    ids=[z[0] for z in db.execute('SELECT evidence_id FROM evidence WHERE job_id=? AND lot=? AND ref=? AND iteration=? ORDER BY evidence_id',args)]
                    if not all(_digest(i) for i in ids) or fingerprint({'summary':iteration_data['summary'],'evidence_ids':ids})!=iteration_data['output_digest']:_fail(409,'analysis_iteration_seal_mismatch')
                    iteration_data['output_digest_status']='verified_index'
                else:iteration_data['output_digest_status']='recorded_limit_exceeded'
                where='job_id=? AND lot=? AND ref=? AND iteration=?'
                if kind is not None:where+=' AND kind=?';args=(*args,kind)
                total=db.execute(f'SELECT count(*) FROM evidence WHERE {where}',args).fetchone()[0]
                rows=db.execute(f'SELECT * FROM evidence WHERE {where} ORDER BY kind,evidence_id LIMIT ? OFFSET ?',(*args,limit,offset))
                encoding_row=db.execute("SELECT value FROM metadata WHERE key='evidence_encoding'").fetchone();encoding=encoding_row[0] if encoding_row else 'json'
                if encoding not in ('json',EVIDENCE_ENCODING):_fail(409,'analysis_evidence_encoding_invalid')
                evidence=[];response_bytes=0
                for r in rows:
                    item=dict(r);raw=_evidence_text(item.pop('payload_json'),encoding);size=len(raw.encode('utf-8'))
                    if response_bytes+size>MAX_RESPONSE:
                        if not evidence:_fail(413,'analysis_evidence_too_large')
                        break
                    payload=_json(raw);response_bytes+=size
                    if fingerprint([item['kind'],payload])!=item['evidence_id']:_fail(409,'analysis_evidence_seal_mismatch')
                    item['payload']=payload;item['payload_sha256']=fingerprint(payload);item['evidence_id_verified']=True;evidence.append(item)
                return {**envelope,'iteration':iteration_data,'evidence':evidence,'kind_counts':counts,'offset':offset,'limit':limit,'total':total,'next_offset':offset+len(evidence) if offset+len(evidence)<total else None}
        except AnalysisHistoryError:raise
        except sqlite3.Error as exc:
            if getattr(exc,'sqlite_errorcode',None) in (sqlite3.SQLITE_BUSY,sqlite3.SQLITE_LOCKED):_fail(503,'analysis_snapshot_busy')
            _fail(409,'analysis_history_unavailable')
        except (OSError,ValueError,KeyError,TypeError,OverflowError):_fail(409,'analysis_history_unavailable')
