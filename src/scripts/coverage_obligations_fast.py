"""Resume the original coverage obligations census with isolated memoization."""
import argparse
from contextlib import closing
import json
import logging
from pathlib import Path

from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.pipeline.fingerprints import fingerprint
from core.pipeline.task_store import run_lease
from core.tools.coverage_obligations_fast import accelerate_analyze
from core.workspace import coverage_obligations as cov

LOG=logging.getLogger(__name__)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--runs',type=Path,default=Path('runs'))
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--revision',type=int,required=True)
    p.add_argument('--seal-id',required=True,help='Exact existing journal seal fingerprint')
    p.add_argument('--visual',type=Path,action='append',required=True)
    p.add_argument('--replay',type=Path,action='append',required=True)
    p.add_argument('--verify-pages',type=int,default=8)
    p.add_argument('--exclusive-confirmed',action='store_true',
                   help='Operator verified original census process has exited')
    p.add_argument('--json',action='store_true');p.add_argument('--verbose',action='store_true')
    a=p.parse_args();setup_logging(verbose=a.verbose)
    if not a.exclusive_confirmed:p.error('stop and verify the original census before continuing')
    if not a.out.is_file() or not a.out.resolve().is_relative_to((a.runs/'diagnostics').resolve()):
        p.error('existing isolated obligations journal required')
    with run_lease(a.out.with_suffix('.fast-resume.lock')):
        with closing(cov.ro(a.out)) as db:
            seal=json.loads(db.execute("select value from meta where key='seal'").fetchone()[0])
            cov.require(fingerprint(seal)==a.seal_id and seal['revision']==a.revision
                        and seal['producer']==cov.policy_digest() and seal['schema']==cov.SCHEMA
                        and not seal.get('selection'),'same full journal seal required')
        LOG.info('Same-seal continuation rev=%d | original coordinator exclusive confirmed | parity pages=%d',
                 a.revision,a.verify_pages)
        with accelerate_analyze(verify_pages=a.verify_pages):
            result=cov.run(a.runs,a.out,a.revision,seal.get('block'),None,a.visual,a.replay)
    print(json.dumps(result) if a.json else f"Coverage census: {result['processed']}/{result['expected_pages']} "
          f"pages, queued={result['queued']}, no OCR or canonical changes. Report: {a.out}")


if __name__=='__main__':main()
