"""Build the existing regional-receipt index once, before obligations census."""
import argparse
from contextlib import closing
import json
import logging
from pathlib import Path
import time
from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease
from core.workspace import analysis_recovery_queue as historical
from core.workspace import analyze_documents as analysis

LOG=logging.getLogger(__name__)
SCHEMA='nursind.targeted_ocr.prior_index.v1'


def build(runs,index,revision,max_bytes):
    require=lambda condition,msg: None if condition else (_ for _ in ()).throw(ValueError(msg))
    root=(runs/'diagnostics').resolve()
    require(index.resolve().is_relative_to(root) and index.name.endswith('.receipts.sqlite'),'isolated receipt index required')
    with run_lease(root/'targeted-ocr-f3.lock'),progress_operation('Historical local OCR receipt index') as progress:
        with closing(analysis.read_db(runs/'.workspace.sqlite')) as live:
            require(analysis.Workspace._revision(live)==revision,'workspace_revision_changed')
        paths={p.resolve() for p in historical.receipt_files(runs)}
        total=sum(p.stat().st_size for p in paths)
        require(total<=max_bytes,'prior inventory exceeds approved byte budget')
        progress.phase(f'Index {len(paths)} regional receipt files ({total} bytes)')
        with closing(historical.initialize(index)) as db:
            stats=historical.refresh_receipts(db,runs)
            file_count=db.execute('select count(*) from files').fetchone()[0]
            count=db.execute('select count(*) from regions').fetchone()[0]
            require(file_count==len(paths),'prior receipt inventory changed')
            digest=fingerprint([tuple(r) for r in db.execute(
                'select source,page,layout,words,bbox,receipt,status from regions order by source,page,path,ordinal')])
        report=dict(schema=SCHEMA,revision=revision,index_path=str(index.resolve()),
                historical_schema=historical.SCHEMA,historical_policy=historical.policy(),
                historical_digest=digest,files=file_count,regions=count,bytes=total,refresh=stats,
                publication='DIAGNOSTIC_ONLY',new_ocr_calls=0)
        report['id']=fingerprint(report)
        progress.finish(status='success',details=f'{file_count} files, {count} regions, zero OCR')
    return report


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--runs',type=Path,default=Path('runs'));p.add_argument('--revision',type=int,required=True)
    p.add_argument('--index',type=Path,required=True);p.add_argument('--out',type=Path,required=True)
    p.add_argument('--max-mib',type=int,default=128);p.add_argument('--json',action='store_true');p.add_argument('--verbose',action='store_true')
    a=p.parse_args();setup_logging(verbose=a.verbose);start=time.monotonic()
    if not 1<=a.max_mib<=256 or not a.out.resolve().is_relative_to((a.runs/'diagnostics').resolve()) or a.out.exists():
        p.error('new diagnostic report and bounded receipt byte budget required')
    # Never run against the index of a census which has begun.
    census=a.index.with_name(a.index.name.removesuffix('.receipts.sqlite')+'.sqlite')
    if census.exists():p.error('matching census already exists; do not compete with its producer')
    report=build(a.runs,a.index,a.revision,a.max_mib*1024**2)
    a.out.parent.mkdir(parents=True,exist_ok=True)
    with a.out.open('x',encoding='utf-8') as f:json.dump(report,f,ensure_ascii=False,indent=2)
    LOG.info('Prior index COMPLETE %.1fs | %s',time.monotonic()-start,a.out)
    print(json.dumps(report,ensure_ascii=False) if a.json else f"Historical local receipt index: {report['files']} files, {report['regions']} regions; {a.out}")


if __name__=='__main__':main()
