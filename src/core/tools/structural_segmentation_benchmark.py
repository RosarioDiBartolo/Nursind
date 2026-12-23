"""Frozen-raster structural benchmark; predictions are reusable, gold scoring is separate."""
from collections import Counter, defaultdict
import logging
from pathlib import Path
from statistics import median
from time import perf_counter
import cv2
import numpy as np
import psutil
from core.pipeline.fingerprints import code_digest
from core.drive.fs_utils import atomic_output
from core.pipeline.progress import progress_operation
from core.tools.benchmark_storage import checked, location, receipt, seal
from core.tools.structural_benchmark_dataset import SCHEMA as DATASET
from core.tools.structural_benchmark_reference import SCHEMA as REFERENCE, validate
from core.tools.structural_segmentation import METHODS, segment
from core.tools.structural_segmentation_metrics import KINDS, rates, score

LOGGER=logging.getLogger(__name__)
PRED='nursind.structural.prediction.v1'; REPORT='nursind.structural.benchmark.v1'
SKIPPED={'S4_table_transformer':'torch/transformers not available locally; no download',
         'S5_paddle_slanet':'paddle/paddleocr not available locally; no download',
         'S6_paddle_slanext':'paddle/paddleocr not available locally; no download'}


def load_gold(root,case,dataset):
    paths=sorted((root/'references'/case['case_id']).glob('*.json'))
    if not paths: return None,None
    label=receipt(paths[-1],REFERENCE)
    if label.get('dataset_identity')!=dataset: raise ValueError('Reference dataset mismatch')
    return validate(label,case)['sections']['geometry'],label['identity']


def predict(path, case, method, out, implementation, resume):
    key=dict(case_id=case['case_id'],raster_sha256=case['raster']['sha256'],method=method,implementation=implementation)
    cache=out/'predictions'/method/f"{case['case_id']}.json"
    if resume and cache.is_file():
        previous=receipt(cache,PRED)
        if all(previous.get(k)==v for k,v in key.items()): return previous,True
    gray=cv2.imdecode(np.fromfile(path,dtype=np.uint8),cv2.IMREAD_GRAYSCALE)
    if gray is None or list(gray.shape)!=[case['raster']['height'],case['raster']['width']]: raise ValueError('Raster dimensions mismatch')
    process=psutil.Process(); rss=process.memory_info().rss; start=perf_counter()
    items=segment(gray,method); seconds=perf_counter()-start
    return seal(cache,dict(key,schema=PRED,items=items,seconds=seconds,rss_delta_bytes=process.memory_info().rss-rss)),False


def overlay(path,predicted,section,target):
    image=cv2.imdecode(np.fromfile(path,dtype=np.uint8),cv2.IMREAD_COLOR)
    h,w=image.shape[:2]
    for items,color in ((predicted,(180,80,20)),(section['items'],(20,170,20))):
        for item in items:
            if item['kind'] not in ('cell','region'): continue
            x0,y0,x1,y1=item['bbox']; cv2.rectangle(image,(int(x0*w),int(y0*h)),(int(x1*w),int(y1*h)),color,2 if item['kind']=='region' else 1)
    cv2.putText(image,'prediction: blue / verified reference: green',(10,25),0,.55,(0,0,0),2)
    ok,encoded=cv2.imencode('.png',image)
    if not ok: raise ValueError('Overlay encoding failed')
    with atomic_output(target,'wb') as stream: stream.write(encoded.tobytes())


def aggregate(rows):
    result={}
    for (method,stratum),group in rows.items():
        valid=[r for r in group if r['status']=='success']; metrics={}
        for coverage in ('complete','partial'):
            scored=[r['metrics'] for r in valid if r['gold_coverage']==coverage and r['metrics'] is not None]
            metrics[coverage]={'pages':len(scored),'kinds':{k:rates({field:sum(m[k][field] for m in scored) for field in ('tp','gold','predicted')},coverage=='complete') for k in KINDS} if scored else {}}
        result.setdefault(method,{})[stratum]=dict(cases=len(group),success=len(valid),reused=sum(r['reused'] for r in valid),seconds_p50=median(r['seconds'] for r in valid) if valid else None,
            seconds_total=sum(r['seconds'] for r in valid),rss_delta_bytes_max=max((r['rss_delta_bytes'] for r in valid),default=None),
            geometry_counts={k:sum(r['counts'].get(k,0) for r in valid) for k in KINDS},metrics=metrics)
    return result


def run(dataset_path, output, *, resume=False, threshold=.5):
    root=location(dataset_path); out=location(output)
    if root==out or out.is_relative_to(root): raise ValueError('B2 output must be separate from immutable B1')
    if not 0<threshold<=1: raise ValueError('Invalid IoU threshold')
    out.mkdir(parents=True,exist_ok=resume)
    dataset=receipt(root/'manifest.json',DATASET)
    source=Path(__file__).with_name('structural_segmentation.py')
    implementation=code_digest([source])+':opencv-'+cv2.__version__
    rows=[]; groups=defaultdict(list)
    with progress_operation('Structural benchmark B2 | segmentation',total=len(dataset['cases'])*len(METHODS)) as work:
        for case in dataset['cases']:
            gold,ref=load_gold(root,case,dataset['identity'])
            for method in METHODS:
                work.set_activity(f"case={case['case_id']} method={method}")
                row=dict(case_id=case['case_id'],stratum=case['stratum'],method=method,reference_identity=ref,gold_coverage=gold['coverage'] if gold else 'not_annotated',gold_verification=gold['verification'] if gold else None)
                try:
                    if not case.get('raster'): raise ValueError('No frozen raster')
                    path=checked(root,case['raster']['path'],case['raster']['sha256'])
                    pred,reused=predict(path,case,method,out,implementation,resume)
                    if gold and gold['verification']=='verified':
                        target=out/'overlays'/method/f"{case['case_id']}.png"
                        overlay(path,pred['items'],gold,target); row['overlay']=target.relative_to(out).as_posix()
                    row.update(status='success',reused=reused,seconds=pred['seconds'],rss_delta_bytes=pred['rss_delta_bytes'],counts=dict(Counter(i['kind'] for i in pred['items'])),metrics=score(pred['items'],gold,threshold),prediction_identity=pred['identity'])
                except (ValueError,OSError,RuntimeError,cv2.error) as exc:
                    row.update(status='failed',error=type(exc).__name__); LOGGER.warning('Segmentation failed case=%s method=%s error=%s',case['case_id'],method,type(exc).__name__)
                rows.append(row); groups[(method,case['stratum'])].append(row); groups[(method,'all')].append(row); work.advance()
        ok=sum(r['status']=='success' for r in rows)
        result=seal(out/'report.json',dict(schema=REPORT,dataset_identity=dataset['identity'],implementation=implementation,threshold=threshold,status='success' if ok==len(rows) else 'partial',methods_skipped=SKIPPED,rows=rows,summary=aggregate(groups)))
        work.finish(status=result['status'],details=f'succeeded={ok} failed={len(rows)-ok} reused={sum(r.get("reused",False) for r in rows)} output={out}')
    return result
