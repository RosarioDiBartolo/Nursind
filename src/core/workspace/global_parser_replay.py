"""Read-only full parser replay against the active frozen OCR, with durable isolated receipts."""
from collections import Counter, defaultdict
from contextlib import closing
from pathlib import Path
import json, sqlite3, time, zlib
from copy import deepcopy

from core.pipeline.fingerprints import fingerprint, file_digest
from core.events.extraction.versioning import current_parser, new_run
from core.events.extraction.service import _process_one_document
from core.events.extraction.writers import EVENT_COLUMNS, PAGE_COLUMNS
from core.semantic.direct_parse import columns
from core.integration.catalog import catalogue_records
from core.semantic.parsing import convert_views
from core.semantic.models import validate_document, event_pairing_status
from core.integration.revision_values import event_attributes
from core.workspace.store import Workspace
from core.workspace.projection import build_document, POLICY

SCHEMA='nursind.global_frozen_parser_replay.v2'

def code_watch(paths=None):
    root=Path(__file__).resolve().parents[1]
    files=[* (root/'events/extraction').rglob('*.py'), *(root/'semantic').glob('*.py'), *(root/'workspace'/n for n in ('composition.py','projection.py','store.py','period_recovery.py','calendar_recovery.py','manual_evidence.py','missing_row_evidence.py','missing_row_detection.py','period_diagnostics.py','strategy_projection.py','semantic_geometry.py','global_parser_replay.py')), *(root/'integration').glob('*.py'), root/'parsing.py']
    return {str(p):(p.stat().st_mtime_ns,p.stat().st_size) for p in (map(Path, paths) if paths is not None else files)}


def packed(obj): return zlib.compress(json.dumps(obj,ensure_ascii=False,separators=(',',':')).encode(),1)
def unpack(raw): return json.loads(zlib.decompress(raw))
def need(ok,why):
    if not ok: raise ValueError(why)
def ro(path):
    c=sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True);c.row_factory=sqlite3.Row;return c

def revision(db): return int(db.execute("select value from metadata where key='revision'").fetchone()[0])

def frozen_input(raw, original):
    """Use EXACT canonical spatial context, never a newer raw layout by accident."""
    payload=deepcopy(raw)
    need(raw['extraction']['source_sha256']==original['source_digest'],'source_digest_mismatch')
    by_no={int(x['page_no']):x for x in raw.get('layout',{}).get('pages',[])}
    layouts=[]
    for p in original['pages']:
        n=int(p['page_record']['page_no']);rev=p.get('geometry',{}).get('layout_revision')
        context=p.get('integration_context',{}).get('spatial_context')
        layout=context if context and fingerprint(context)==rev else by_no.get(n)
        need(layout and fingerprint(layout)==rev and int(layout['page_no'])==n,'frozen_layout_unbound')
        need(p['page_record'].get('source_digest')==original['source_digest'] and not p['page_record'].get('source_mismatch'),'page_source_unbound')
        layouts.append(layout)
    need(len(layouts)==int(payload['document']['page_count']),'source_page_count_mismatch')
    payload['layout']=dict(payload.get('layout',{}),pages=layouts)
    # Full text fallback must match the frozen layouts too, not the current artifact.
    if any(fingerprint(by_no.get(int(x['page_no'])))!=fingerprint(x) for x in layouts):
        payload['document']['full_text']='\n'.join(str(l['text']) for x in layouts for l in x['lines'])
    return payload

def parse_frozen(root, key, original, payload, run):
    rec=original['pages'][0]['page_record']; row={'doc_json':str(Path(key).resolve()),'file_id':rec.get('source_file_id'),'file_name':rec.get('source_file_name'),'employee':rec.get('source_employee'),'employee_id':rec.get('source_employee_id'),'drive_path':rec.get('source_drive_path'),'file_link':rec.get('source_file_link')}
    result,events,pages,_,_=_process_one_document(row,input_dir=str(root/'documents'),max_unmatched_examples_per_file=run['config']['max_unmatched_examples_per_file'],payload_override=payload)
    need(result['status']=='ok','parser_'+str(result.get('error_code','failed')))
    return convert_frozen(root, key, original, payload, run, pages, events), result['_input_fingerprint']


def convert_frozen(root, key, original, payload, run, pages, events):
    rec = original['pages'][0]['page_record']
    records={p['page_ref']:columns(p,PAGE_COLUMNS) for p in pages}
    need(len(records)==len(pages) and set(records)=={p['page_ref'] for p in original['pages']},'page_identity_changed')
    grouped,order=defaultdict(list),{};offset=int(rec.get('_semantic_order',0))
    for i,raw in enumerate(events):
        e=columns(raw,EVENT_COLUMNS);ref=f"{e['source_doc_json']}#p{e['source_page_no']}"
        need(ref in records and e['event_id'] and e['event_id'] not in order,'event_identity_changed')
        grouped[ref].append(e);order[e['event_id']]=offset+i
    views=catalogue_records(root,run,records,grouped,(dict(p.get('_evidence',{}),page_ref=p['page_ref']) for p in pages),document_payload=payload)
    doc,=convert_views(views,order,offset)
    need(doc['document_id']==key and doc['source_digest']==original['source_digest'],'document_identity_changed')
    validate_document(doc)
    return doc

def event_map(page):
    return {e['id']:e for e in page.get('entities',[]) if e['type']=='event' and event_pairing_status(e)=='READY'}
def literals(page):
    return Counter(tuple(event_attributes(e).get(k) for k in ('date','time','direction')) for e in event_map(page).values())
def delta(before,after):
    a,b=event_map(before),event_map(after);la,lb=literals(before),literals(after)
    return dict(before=len(a),after=len(b),added_occurrences=sum((lb-la).values()),removed_occurrences=sum((la-lb).values()),added_ids=sorted(b.keys()-a.keys()),removed_ids=sorted(a.keys()-b.keys()),changed_ids=sorted(k for k in a.keys()&b.keys() if fingerprint(a[k])!=fingerprint(b[k])),semantic_changed_ids=sorted(k for k in a.keys()&b.keys() if event_attributes(a[k])!=event_attributes(b[k])),gap_before=fingerprint(before['gaps']),gap_after=fingerprint(after['gaps']),state_before=before['quality'].get('functional_state'),state_after=after['quality'].get('functional_state'))

def replay_document(db,lot,key,manifest,run):
    docs,_=Workspace._baseline(None,db,lot,key,parsed=manifest);original,=docs
    need(fingerprint(validate_document(original))==manifest['document_hashes'][key],'baseline_hash_mismatch')
    src=Path(key);root=Path('runs')/lot
    raw=json.loads(src.read_bytes());payload=frozen_input(raw,original)
    sources=Workspace._sources(None,db,lot,key)
    candidate,input_hash=parse_frozen(root,key,original,payload,run)
    info=dict(manifest,document_hashes={key:fingerprint(candidate)})
    projected=build_document(lot,candidate,info,sources)
    details={r[1]:unpack(r[2]) for r in projected['details']}
    rows={r[1]:json.loads(r[3]) for r in projected['rows'] if r[2]=='effective'}
    base_pages={p['page_ref']:p for p in original['pages']}
    base_details={r['ref']:unpack(r['payload']) for r in db.execute('select d.ref,d.payload from pages p join detail_projection d on p.lot=d.lot and p.ref=d.ref where p.lot=? and p.doc=?',(lot,key))}
    base_rows={r['ref']:json.loads(r['payload']) for r in db.execute("select x.ref,x.payload from pages p join explorer_projection x on p.lot=x.lot and p.ref=x.ref where p.lot=? and p.doc=? and x.stage='effective'",(lot,key))}
    need(set(base_pages)==set(details)==set(base_details)==set(rows)==set(base_rows),'projection_scope_changed')
    receipts=[]
    for p in candidate['pages']:
        ref=p['page_ref'];a=base_pages[ref];old=base_details[ref];new=details[ref]
        receipts.append(dict(ref=ref,origin=a['page_record'].get('parser_run'),source_digest=original['source_digest'],layout_revision=a['geometry']['layout_revision'],parsed=delta(a,p),effective=delta(old['page'],new['page']),delivery_before=base_rows[ref].get('delivery_gap'),delivery_after=rows[ref].get('delivery_gap'),ai_before=old['coverage'],ai_after=new['coverage'],sources=[s['id'] for s in sources if s['ref']==ref],baseline_detail_sha=fingerprint(old),candidate_detail_sha=fingerprint(new)))
    return dict(input_fingerprint=input_hash,source_digest=original['source_digest'],raw_digest=file_digest(src),source_rows_digest=fingerprint(sources),publication='PROPOSAL_ONLY',baseline_digest=fingerprint(original),candidate_digest=fingerprint(candidate),receipts=receipts),candidate,details

def run_replay(workspace,output,block=None,limit=None):
    workspace=workspace.resolve();output=output.resolve();need(output!=workspace and output.parent!=workspace.parent,'isolated_output_required')
    output.parent.mkdir(parents=True,exist_ok=True)
    with closing(ro(workspace)) as db,closing(sqlite3.connect(output)) as out:
        out.executescript('CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL); CREATE TABLE IF NOT EXISTS documents(lot TEXT,doc TEXT,status TEXT,pages INTEGER,receipt BLOB,candidate BLOB,details BLOB,seconds REAL,PRIMARY KEY(lot,doc));')
        db.execute('BEGIN');rev=revision(db)
        manifests={r['id']:json.loads(r['manifest']) for r in db.execute('select id,manifest from lots') if r['id'].startswith(('Blocco 1/','Blocco 2-input/')) and (block is None or r['id'].startswith(block+'/'))}
        inventory=[(r['lot'],r['id'],r['n']) for r in db.execute('select d.lot,d.id,count(p.ref) n from documents d join pages p on p.lot=d.lot and p.doc=d.id group by d.lot,d.id order by d.lot,d.id') if r['lot'] in manifests]
        identity=dict(schema=SCHEMA,revision=rev,parser=current_parser(),composition=POLICY,replay_code=file_digest(Path(__file__)),manifest_digest=fingerprint(manifests),selection=block,inventory=fingerprint(inventory),pages=sum(n for _,_,n in inventory),documents=len(inventory))
        old=dict(out.execute('select key,value from meta'))
        if old:need(json.loads(old['identity'])==identity,'replay_snapshot_or_policy_changed');run=json.loads(old['run'])
        else:
            run=new_run({'max_unmatched_examples_per_file':0});out.executemany('insert into meta values(?,?)',[('identity',json.dumps(identity)),('run',json.dumps(run))]);out.commit()
        done=set(out.execute('select lot,doc from documents'));db.rollback();nprocessed=0;watch=code_watch()
        need(current_parser()==identity['parser'],'parser_changed_before_replay')
        for lot,key,num in inventory:
            if (lot,key) in done:continue
            if limit is not None and nprocessed>=limit:break
            start=time.monotonic();need(code_watch(watch)==watch,'producer_files_changed');db.execute('BEGIN');need(revision(db)==rev,'workspace_revision_changed')
            try:
                receipt,doc,detail=replay_document(db,lot,key,manifests[lot],run);status='REPLAYED';a,b=packed(doc),packed(detail)
            except Exception as exc:
                status='HOLD';receipt={'error':type(exc).__name__,'reason':str(exc)[:300]};a=b=None
            finally:db.rollback()
            need(revision(db)==rev,'workspace_revision_changed')
            need(code_watch(watch)==watch,'producer_files_changed')
            out.execute('insert into documents values(?,?,?,?,?,?,?,?)',(lot,key,status,num,packed(receipt),a,b,time.monotonic()-start));out.commit();nprocessed+=1
            if nprocessed<=5 or nprocessed%25==0:print(f'{nprocessed} new docs: {lot} {status}, {num} pages',flush=True)
        need(current_parser()==identity['parser'],'parser_changed_during_replay')
        summary=out.execute('select status,count(*),sum(pages),sum(seconds) from documents group by status').fetchall()
        print(json.dumps({'identity':identity,'summary':summary},ensure_ascii=False),flush=True);return summary
