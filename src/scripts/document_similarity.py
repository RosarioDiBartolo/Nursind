"""Read-only generic census of page similarity; no OCR or semantic classification."""
import argparse
import json
from pathlib import Path
import cv2
from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.pipeline.progress import progress_operation
from core.tools.benchmark_storage import location,seal
from core.tools.document_similarity_inputs import snapshot,sample_indices,collect
from core.tools.document_similarity_report import comparable,group_report
from core.tools.document_similarity_membership import build_membership


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--run',type=Path,required=True)
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--visual-per-lot',type=int,default=24)
    p.add_argument('--radius',type=float,default=.36)
    p.add_argument('--min-group',type=int,default=5)
    p.add_argument('--revision',type=int)
    p.add_argument('--membership-only',action='store_true',help='Rebuild sidecar from checked existing receipts only')
    p.add_argument('--json',action='store_true');p.add_argument('--verbose',action='store_true')
    a=p.parse_args();setup_logging(a.verbose);cv2.setNumThreads(1)
    if a.visual_per_lot<0 or not 0<a.radius<=1 or not 2<=a.min_group<=24:p.error('invalid clustering parameters')
    root=Path(__file__).resolve().parents[2];run=a.run.resolve()
    if run.parent!=root/'runs':p.error('run must be a named block under runs')
    output=location(a.out);output.mkdir(parents=True,exist_ok=True)
    if a.membership_only:
        total=build_membership(output)
        summary=dict(members=total,output=str(output/'membership.sqlite'))
        print(json.dumps(summary) if a.json else f'Membership | members={total} | output={summary["output"]}')
        return 0
    db=root/'runs/.workspace.sqlite'
    with progress_operation('Similarity | snapshot') as work:
        rev,records=snapshot(db,run.name)
        if not records or a.revision is not None and rev!=a.revision:raise ValueError('missing or stale revision')
        work.finish(details=f'revision={rev} pages={len(records)}')
    chosen=sample_indices(records,a.visual_per_lot)
    vectors,counts=collect(records,root,output/'features.sqlite',chosen)
    with progress_operation('Similarity | density clustering') as work:
        report,groups=group_report(records,{i:v[0] for i,v in vectors.items() if v[0] is not None},'layout',a.radius,a.min_group)
        comparison=comparable(records,vectors,chosen,a.radius,a.min_group)
        work.finish(details=f'groups={report["clusters"]} common_sample={comparison["common"]}')
    import sqlite3
    with sqlite3.connect(db.resolve().as_uri()+'?mode=ro',uri=True) as conn:
        final=int(conn.execute("select value from metadata where key='revision'").fetchone()[0])
    result=seal(output/'report.json',dict(schema='nursind.document_similarity.v1',workspace_revision=rev,final_revision=final,
        status='snapshot' if rev==final else 'stale_snapshot',pages=len(records),cache=counts,layout=report,comparison=comparison))
    seal(output/'page-search.json',dict(schema='nursind.page_search.v1',title='Similarità strutturale',scope=dict(block=run.name,lots=sorted({r['lot'] for r in records})),
        workspace_revision=rev,groups=groups))
    build_membership(output)
    print(json.dumps(result,ensure_ascii=True) if a.json else f'Similarity | pages={len(records)} clusters={report["clusters"]} noise={report["noise"]} unknown={report["unknown"]} common_sample={comparison["common"]} revision={rev}/{final} | {output}')
    return 0 if rev==final else 2


if __name__=='__main__':raise SystemExit(main())
