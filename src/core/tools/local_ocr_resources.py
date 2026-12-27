"""Local regional OCR scheduling guards, not an OCR executor.

Pure profile choice, conservative physical reservation planning and frozen source
bytes. Callers must hold the global coordinator lease and use a single writer.
"""
from collections import defaultdict
from dataclasses import dataclass
from hashlib import sha256
import math
from pathlib import Path
import re

from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.contract import FRAME

GIB = 1024**3
MAX_SOURCE_BYTES = 128 * 1024**2
MAX_BATCH = 30


@dataclass(frozen=True)
class HostSample:
    cpu_percent: float
    available_gib: float
    project_free_gib: float
    project_disk_queue: float | None = None


@dataclass(frozen=True)
class Profile:
    workers: int
    intra_op_threads: int
    inter_op_threads: int
    reason: str

    @property
    def paused(self):
        return self.workers == 0


def choose_profile(samples, *, physical_cores, logical_cores, upstream_active=False,
                   current_workers=0):
    """Conservative ramp-up; a fresh overload downsizes/stops future dispatch."""
    if not samples or physical_cores < 1 or logical_cores < physical_cores:
        raise ValueError('invalid resource sample or CPU topology')
    if current_workers not in (0,1,2,4):
        raise ValueError('invalid current worker count')
    for s in samples:
        values = (s.cpu_percent,s.available_gib,s.project_free_gib)
        if not all(math.isfinite(v) and v>=0 for v in values) or s.cpu_percent>100:
            raise ValueError('invalid host measurements')
        if s.project_disk_queue is not None and (not math.isfinite(s.project_disk_queue)
                                                 or s.project_disk_queue<0):
            raise ValueError('invalid disk queue')
    if upstream_active:
        return Profile(0,1,1,'UPSTREAM_ACTIVE_WAIT')
    last = samples[-1]
    if (last.available_gib < 6 or last.project_free_gib < 12 or last.cpu_percent >= 85
            or (last.project_disk_queue is not None and last.project_disk_queue >= 8)):
        return Profile(0,1,1,'RESOURCE_PRESSURE_WAIT')
    if (last.project_disk_queue is None or last.project_disk_queue > 2
            or last.cpu_percent > 65 or last.available_gib < 12
            or last.project_free_gib < 20):
        return Profile(1,1,1,'CONSERVATIVE_IO_CPU_OR_MEMORY')
    # Only three consecutive observed healthy samples may ramp above one.
    def healthy(s):
        return (s.project_disk_queue is not None and s.project_disk_queue <= 2
                and s.cpu_percent <= 65 and s.available_gib >= 12 and s.project_free_gib >= 20)
    def excellent(s):
        return (healthy(s) and s.project_disk_queue <= 1 and
                s.cpu_percent <= 35 and s.available_gib >= 16)
    recent = samples[-3:]
    if physical_cores>=4 and len(recent)==3 and all(excellent(s) for s in recent) and current_workers>=2:
        return Profile(4,1,1,'HEALTHY_SCALE_TO_FOUR')
    if physical_cores>=4 and len(recent)==3 and all(healthy(s) for s in recent):
        return Profile(2,2,1,'HEALTHY_TWO_WORKERS')
    return Profile(1,1,1,'START_OR_OBSERVE')


def region(entry):
    """Normalize already sealed producer-selected ROI metadata, never a new ROI."""
    i = entry['identity']
    source,layout = i['source_digest'],i['layout_revision']
    bbox = entry['bbox']; words=entry['words']
    if (not all(isinstance(s,str) and re.fullmatch('[0-9a-f]{64}',s) for s in (source,layout))
            or type(i['page_no']) is not int or i['page_no']<1 or i.get('frame')!=FRAME
            or i.get('rotation_ccw') not in (0,90,180,270)
            or len(bbox)!=4 or not all(type(v) in (float,int) and math.isfinite(v) for v in bbox)
            or not (0<=bbox[0]<bbox[2]<=1 and 0<=bbox[1]<bbox[3]<=1)
            or any(type(w) is not int or w<0 for w in words)):
        raise ValueError('invalid source/frame/region reservation')
    return (source,i['page_no']), (layout,i['rotation_ccw']), tuple(bbox), frozenset(words)


def conflict(a,b):
    if a[0]!=b[0]:
        return False
    # Different layouts/rotations for the same physical page are incomparable:
    # conservatively hold, even if normalized coordinates appear disjoint.
    if a[1]!=b[1]:
        return True
    x,y=a[2],b[2]
    return bool(a[3]&b[3] or (min(x[2],y[2])>max(x[0],y[0])
                             and min(x[3],y[3])>max(x[1],y[1])))


def plan_reservations(entries, *, prior, review_state, workers, producer_verified,
                      history_complete):
    """A proposal for coordinator reservations, not execution admission.

    prior includes prior receipts and in-flight/uncertain reservations, expressed
    in the same bound frame. The coordinator must verify all aliases' review
    states under the shared lease; UNKNOWN never becomes unreviewed.
    """
    if not producer_verified or not history_complete:
        raise ValueError('unverified producer or incomplete receipt inventory')
    if workers not in (1,2,4) or not 1<=len(entries)<=MAX_BATCH:
        raise ValueError('invalid worker/batch ceiling')
    ids=[e['id'] for e in entries]
    if len(set(ids))!=len(ids):
        raise ValueError('duplicate supplied ROI ID')
    historical=[region(e) for e in prior]
    accepted,held=[],[]
    seen=[]
    for e in entries:  # already deterministic ranked selection
        r=region(e)
        if e['id']!=fingerprint([r[0][0],r[0][1],r[1][0],r[1][1],e['bbox']]):
            raise ValueError('region identity mismatch')
        if (e.get('execution_admissible') is not True or
                e.get('strategy') not in ('LOCAL_OCR','CHECK_LOCAL_INK') or
                e.get('publication')!='PROPOSAL_ONLY'):
            reason='HOLD_NOT_ADMISSIBLE'
        elif review_state.get(r[0])!='UNREVIEWED':
            reason='HOLD_REVIEWED_OR_UNKNOWN'
        elif any(conflict(r,p) for p in historical):
            reason='HOLD_PRIOR_OR_INFLIGHT_OVERLAP'
        elif any(conflict(r,p) for p in seen):
            reason='HOLD_BATCH_PHYSICAL_OVERLAP'
        else:
            accepted.append(e);seen.append(r);continue
        held.append({'id':e['id'],'reason':reason})
    # Assign all selected regions of one content-addressed PDF to one worker.
    # Preserve within-source rank; balance by region count, not speculative OCR cost.
    groups=defaultdict(list)
    for e in accepted:
        groups[e['identity']['source_digest']].append(e['id'])
    lanes=[[] for _ in range(workers)];loads=[0]*workers
    for digest,roi_ids in sorted(groups.items(),key=lambda x:-len(x[1])):
        idx=min(range(workers),key=lambda j:(loads[j],j))
        lanes[idx].append({'source_digest':digest,'roi_ids':roi_ids})
        loads[idx]+=len(roi_ids)
    return {'status':'RESERVATION_PROPOSAL_ONLY','accepted_ids':[e['id'] for e in accepted],
            'held':held,'worker_source_groups':lanes,'new_ocr_calls':0,
            'requires_global_lease_and_single_writer':True}


def read_verified_source(path,expected_digest,*,max_bytes=MAX_SOURCE_BYTES):
    """Hash exact bytes once; the future worker opens those immutable bytes."""
    path=Path(path)
    if type(max_bytes) is not int or not 1<=max_bytes<=MAX_SOURCE_BYTES:
        raise ValueError('invalid bounded cache size')
    if not isinstance(expected_digest,str) or not re.fullmatch('[0-9a-f]{64}',expected_digest):
        raise ValueError('invalid expected source hash')
    if path.is_symlink() or not path.is_file() or path.stat().st_size>max_bytes:
        raise ValueError('source unavailable or exceeds bounded cache')
    with path.open('rb') as f:
        raw=f.read(max_bytes+1)
    if len(raw)>max_bytes or sha256(raw).hexdigest()!=expected_digest:
        raise ValueError('source bytes mismatch or exceeds bounded cache')
    return raw


def reverify_source_before_commit(path,expected_digest):
    """One streaming recheck per source group, before coordinator receipts."""
    path=Path(path)
    if path.is_symlink() or not path.is_file() or path.stat().st_size>MAX_SOURCE_BYTES:
        raise ValueError('source changed before commit')
    h=sha256(); total=0
    with path.open('rb') as f:
        for chunk in iter(lambda:f.read(1024**2),b''):
            total+=len(chunk)
            if total>MAX_SOURCE_BYTES:
                raise ValueError('source changed before commit')
            h.update(chunk)
    if h.hexdigest()!=expected_digest:
        raise ValueError('source changed before commit')
