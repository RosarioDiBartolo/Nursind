"""Probe local execution budget; does not launch regional OCR."""
import argparse
from dataclasses import asdict
import json
import logging
from pathlib import Path

import psutil
from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging
from core.tools.local_ocr_resources import HostSample,choose_profile,GIB

LOG=logging.getLogger(__name__)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--project',type=Path,default=Path('runs'))
    p.add_argument('--disk-queue',type=float,nargs='+',help='Three measured physical disk queue samples for the project drive, chronological')
    p.add_argument('--upstream-active',action='store_true',help='A sealed producer is still running')
    p.add_argument('--current-workers',type=int,choices=(0,1,2,4),default=0)
    p.add_argument('--json',action='store_true')
    p.add_argument('--verbose',action='store_true')
    a=p.parse_args()
    if a.disk_queue is not None and len(a.disk_queue)!=3:
        p.error('--disk-queue requires exactly 3 measured samples; otherwise omit')
    setup_logging(verbose=a.verbose)
    LOG.info('Local OCR resource probe: three host samples, no OCR or data mutation')
    physical=psutil.cpu_count(logical=False) or 1
    logical=psutil.cpu_count() or physical
    samples=[]
    for idx in range(3):
        sample=HostSample(psutil.cpu_percent(interval=1),psutil.virtual_memory().available/GIB,
                          psutil.disk_usage(str(a.project.resolve())).free/GIB,
                          a.disk_queue[idx] if a.disk_queue is not None else None)
        samples.append(sample)
        LOG.info('Resource sample %d/3 | CPU %.1f%% | Available %.1f GiB | Project free %.1f GiB',
                 idx+1,sample.cpu_percent,sample.available_gib,sample.project_free_gib)
    profile=choose_profile(samples,physical_cores=physical,logical_cores=logical,
                           upstream_active=a.upstream_active,current_workers=a.current_workers)
    result={'status':'ADVISORY_ONLY','physical_cores':physical,'logical_cores':logical,
            'profile':asdict(profile),'host_samples':[asdict(s) for s in samples],
            'new_ocr_calls':0,'unwired':True}
    LOG.info('Resource probe COMPLETE | workers=%d intra=%d inter=%d | %s',
             profile.workers,profile.intra_op_threads,profile.inter_op_threads,profile.reason)
    print(json.dumps(result) if a.json else
          f"Local OCR advisory: {profile.workers} workers x {profile.intra_op_threads} intra-op, "
          f"inter-op {profile.inter_op_threads}; {profile.reason}. No OCR started.")
    return 0


if __name__=='__main__':raise SystemExit(main())
