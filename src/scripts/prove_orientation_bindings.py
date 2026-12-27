"""Bounded read-only historical omitted-zero orientation proof and optional ROI plan."""
import argparse
from collections import Counter
from contextlib import closing
import json
from pathlib import Path
from _bootstrap import bootstrap
bootstrap()
from core.pipeline.fingerprints import file_digest,fingerprint
from core.workspace.geometry_recovery import read_db,page_from,need,verify,seal,write
from core.workspace.expected_punch_gaps import snapshot_revision,producer
from core.workspace.orientation_binding import prove,local_plan


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--workspace',required=True,type=Path)
    p.add_argument('--selection',required=True,type=Path)
    p.add_argument('--selection-sha',required=True)
    p.add_argument('--revision',required=True,type=int)
    p.add_argument('--out',required=True,type=Path)
    p.add_argument('--cache',type=Path)
    p.add_argument('--cache-sha')
    p.add_argument('--census-sha')
    p.add_argument('--high-triage',type=Path)
    p.add_argument('--high-triage-sha')
    p.add_argument('--census',type=Path)
    args=p.parse_args(argv)
    need(file_digest(args.selection)==args.selection_sha and 'diagnostics' in args.out.resolve().parts and not args.out.exists(),'orientation_selection_or_output_invalid')
    selection=verify(json.loads(args.selection.read_bytes()))
    rows=selection.get('results',selection.get('pages',[]))
    need(0<len(rows)<=30 and len({(r['lot'],r['ref']) for r in rows})==len(rows),'orientation_selection_limit')
    need(bool(args.cache)==bool(args.census),'orientation_cache_census_pair')
    if args.cache:
        need(args.cache_sha and args.census_sha and file_digest(args.cache)==args.cache_sha and file_digest(args.census)==args.census_sha,'orientation_cache_census_seal')
    need(bool(args.high_triage)==bool(args.high_triage_sha),'orientation_high_triage_seal_required')
    high_rows=[]
    if args.high_triage:
        need(file_digest(args.high_triage)==args.high_triage_sha,'orientation_high_triage_seal')
        high=verify(json.loads(args.high_triage.read_bytes()))
        need(high['schema']=='nursind.expected_punch.high_confidence_replay_triage.v1','orientation_high_triage_schema')
        high_rows=high['records']
    records=[]
    with closing(read_db(args.workspace)) as db:
        db.execute('BEGIN')
        need(snapshot_revision(db)==args.revision,'workspace_revision_changed')
        for r in rows:
            page=page_from(db,r['lot'],r['ref'])
            if page['integration_context']['page']['source_digest']!=r['source_digest'] or page['geometry']['layout_revision']!=r['layout_revision']:
                records.append(dict(lot=r['lot'],ref=r['ref'],status='HOLD_SELECTION_CHANGED'));continue
            proof=prove(args.workspace,db,r['lot'],page)
            record=dict(lot=r['lot'],ref=r['ref'],status=proof['status'],proof=proof)
            if args.cache and proof['rotation_ccw_resolved']==0:
                with closing(read_db(args.cache)) as index,closing(read_db(args.census)) as history:
                    md=dict(index.execute('SELECT key,value FROM metadata'))
                    need(md['revision']==str(args.revision) and md['producer']==producer(),'orientation_cache_stale')
                    row=index.execute('SELECT page_sha,gaps FROM candidate_pages WHERE lot=? AND ref=?',(r['lot'],r['ref'])).fetchone()
                    historical=history.execute('SELECT record FROM page_results WHERE lot=? AND ref=?',(r['lot'],r['ref'])).fetchone()
                    if row:
                        need(row[0]==fingerprint(page),'orientation_candidate_page_changed')
                        record['roi_plan']=local_plan(args.workspace,db,r['lot'],page,proof,json.loads(row[1]),json.loads(historical[0]) if historical else None,high_records=[x for x in high_rows if x['lot']==r['lot'] and x['ref']==r['ref']
                            and (not r.get('triage_row_sha256') or fingerprint(x)==r['triage_row_sha256'])])
            records.append(record)
    with closing(read_db(args.workspace)) as db:need(snapshot_revision(db)==args.revision,'workspace_changed_during_orientation_proof')
    result=seal(dict(schema='nursind.orientation_binding_batch.v1',workspace_revision=args.revision,selection_sha256=args.selection_sha,cache_sha256=args.cache_sha,census_sha256=args.census_sha,high_triage_sha256=args.high_triage_sha,
        counts=dict(Counter(r['status'] for r in records)),roi_counts=dict(sum((Counter(r.get('roi_plan',{}).get('counts',{})) for r in records),Counter())),records=records,publication='none'))
    write(args.out,result)
    print(json.dumps({k:v for k,v in result.items() if k!='records'},ensure_ascii=False))
    return 0


if __name__=='__main__':raise SystemExit(main())
