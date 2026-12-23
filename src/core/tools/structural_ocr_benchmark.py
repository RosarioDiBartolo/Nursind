"""Bounded local RapidOCR comparisons on immutable B1 and B2 receipts."""
import json,logging,importlib.metadata
from pathlib import Path
from time import perf_counter
from collections import Counter
import cv2,numpy as np
from core.pipeline.fingerprints import code_digest,fingerprint
from core.pipeline.progress import progress_operation
from core.tools.benchmark_storage import location,receipt,checked,seal
from core.tools.structural_benchmark_dataset import SCHEMA as DATASET
from core.tools.structural_benchmark_reference import SCHEMA as REFERENCE,validate
from core.tools.structural_ocr_crops import STRATEGIES,plan,pixel_box,global_token,dedupe,score,clocks
from core.tools.ocr_benchmark_engines import rapidocr_engine

PRED='nursind.structural.ocr.prediction.v1';REPORT='nursind.structural.ocr.benchmark.v1';LOGGER=logging.getLogger(__name__)


def run(dataset_path,b2_path,output,*,methods=STRATEGIES,segmentation='S2_projection_components',gold_only=True,max_calls=8,budget_seconds=45,resume=False):
    root,b2,out=map(location,(dataset_path,b2_path,output));data=receipt(root/'manifest.json',DATASET)
    if out==root or out.is_relative_to(root) or out==b2 or out.is_relative_to(b2):raise ValueError('Output must be isolated')
    if not methods or set(methods)-set(STRATEGIES) or type(max_calls)!=int or max_calls<1 or budget_seconds<=0:raise ValueError('Invalid strategy or budget')
    out.mkdir(parents=True,exist_ok=resume);engine=None;setup_seconds=None;rows=[]
    implementation=code_digest([Path(__file__),Path(__file__).with_name('structural_ocr_crops.py')])+':rapidocr-'+importlib.metadata.version('rapidocr')
    cases=[]
    for c in data['cases']:
        refs=sorted((root/'references'/c['case_id']).glob('*.json'));label=receipt(refs[-1],REFERENCE) if refs else None
        if label:
            if label['dataset_identity']!=data['identity']:raise ValueError('Wrong reference dataset')
            validate(label,c)
        if not gold_only or label:cases.append((c,label))
    if not cases:raise ValueError('Empty case selection')
    with progress_operation('Structural benchmark B3 | OCR',total=len(cases)*len(methods)) as work:
        for c,label in cases:
            raster=checked(root,c['raster']['path'],c['raster']['sha256']);image=cv2.imdecode(np.fromfile(raster,dtype=np.uint8),cv2.IMREAD_COLOR);h,w=image.shape[:2]
            predpath=b2/'predictions'/segmentation/(c['case_id']+'.json');seg=receipt(predpath,'nursind.structural.prediction.v1') if predpath.is_file() else None
            if seg and (seg['raster_sha256']!=c['raster']['sha256'] or seg['case_id']!=c['case_id']):raise ValueError('B2 input mismatch')
            sections=label['sections'] if label else {};geometry=seg['items'] if seg else []
            for strategy in methods:
                work.set_activity(f'case={c["case_id"]} strategy={strategy}')
                key=dict(case_id=c['case_id'],stratum=c['stratum'],raster_sha256=c['raster']['sha256'],strategy=strategy,segmentation=segmentation,segmentation_identity=seg['identity'] if seg else None,reference_identity=label['identity'] if label else None,implementation=implementation,max_calls=max_calls,budget_seconds=budget_seconds)
                cache=out/'predictions'/segmentation/strategy/(c['case_id']+'.json');old=receipt(cache,PRED) if resume and cache.is_file() else None
                reused=bool(old and all(old.get(k)==v for k,v in key.items()) and old['status'] in ('success','partial','skipped'))
                if reused:row=old
                else:
                    crops,reason=plan(strategy,geometry,sections.get('geometry'));tokens=[];calls=[];started=perf_counter();status='success';error=None
                    if not crops:status='skipped'
                    else:
                        if engine is None:
                            t=perf_counter(); engine=rapidocr_engine(1);setup_seconds=perf_counter()-t
                        started=perf_counter()
                        for crop in crops:
                            if len(calls)>=max_calls or perf_counter()-started>=budget_seconds:
                                status='partial';reason='budget_exhausted';break
                            box=pixel_box(crop['bbox'],w,h,pad=0 if strategy=='O0_full' else 3);x0,y0,x1,y1=box
                            if x1<=x0 or y1<=y0:continue
                            direct=crop['direct'];t=perf_counter()
                            try:
                                result=engine(image[y0:y1,x0:x1].copy(),use_det=not direct,use_cls=False,use_rec=True)
                                elapsed=perf_counter()-t; phases=getattr(result,'elapse_list',None)
                                call={'crop_id':crop['id'],'seconds':elapsed,'detector_calls':int(not direct),'recognizer_calls':int(direct or bool(getattr(result,'txts',None))), 'engine_phases_seconds':[float(v) if v is not None else None for v in (phases if phases is not None else [getattr(result,'elapse',None)])]}
                                calls.append(call)
                                if result.txts is not None:
                                    boxes=getattr(result,'boxes',None)
                                    for i,(text,confidence) in enumerate(zip(result.txts,result.scores)):
                                        if direct or boxes is not None:tokens.append(global_token(text,confidence,None if direct else boxes[i],box,w,h,crop['id'],direct))
                            except (OSError,ValueError,RuntimeError,cv2.error) as exc:
                                calls.append(dict(crop_id=crop['id'],seconds=perf_counter()-t,detector_calls=int(not direct),recognizer_calls=int(direct),error=type(exc).__name__));status='partial';error=type(exc).__name__
                    tokens=dedupe(tokens);row=seal(cache,dict(key,schema=PRED,status=status,reason=reason,error=error,seconds=perf_counter()-started,planned_crops=len(crops),calls=calls,tokens=tokens,clock_candidates=clocks(tokens),metrics=score(tokens,sections),oracle='oracle' in strategy))
                rows.append({**{k:v for k,v in row.items() if k not in ('tokens','clock_candidates','calls')},'reused':reused,'token_count':len(row['tokens']),'clock_count':len(row['clock_candidates']),'detector_calls':sum(c['detector_calls'] for c in row['calls']),'recognizer_calls':sum(c['recognizer_calls'] for c in row['calls'])});work.advance()
                seal(out/'report.json',dict(schema=REPORT,dataset_identity=data['identity'],implementation=implementation,segmentation=segmentation,status='running',rows=rows,setup_seconds=setup_seconds))
        counts=Counter(r['status'] for r in rows);result=seal(out/'report.json',dict(schema=REPORT,dataset_identity=data['identity'],implementation=implementation,segmentation=segmentation,status='complete',rows=rows,counts=dict(counts),setup_seconds=setup_seconds));work.finish(details=f'{dict(counts)} output={out}')
    return result
