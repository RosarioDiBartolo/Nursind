"""Independent, visually labelled exact-crop O6/O7 comparison (no parser)."""
from collections import Counter
from pathlib import Path
from time import perf_counter
import json,importlib.metadata,re
import cv2,numpy as np
from core.pipeline.fingerprints import fingerprint,code_digest
from core.pipeline.progress import progress_operation
from core.tools.benchmark_storage import location,receipt,checked,seal
from core.tools.structural_benchmark_dataset import SCHEMA as DATASET
from core.tools.structural_ocr_crops import pixel_box,global_token,clocks
from core.tools.ocr_benchmark_engines import rapidocr_engine

SCHEMA='nursind.structural.ocr.target.v1'


def run(dataset,targets_path,output,*,resume=False):
    root,out=location(dataset),location(output)
    if out==root or out.is_relative_to(root):raise ValueError('Target output must be separate from immutable dataset')
    data=receipt(root/'manifest.json',DATASET);cases={c['case_id']:c for c in data['cases']};targets=json.loads(Path(targets_path).read_text(encoding='utf-8-sig'))
    if len({t['target_id'] for t in targets})!=len(targets):raise ValueError('Duplicate target identities')
    for t in targets:
        c=cases[t['case_id']];b=t['bbox']
        if t['verification']!='verified_visual' or not t.get('provenance') or t['raster_sha256']!=c['raster']['sha256'] or not (len(b)==4 and 0<=b[0]<b[2]<=1 and 0<=b[1]<b[3]<=1) or t['kind'] not in ('clock','blank','non_clock') or bool(t['expected_clock'])!=(t['kind']=='clock') or (t['expected_clock'] and not re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d|24:00',t['expected_clock'])):
            raise ValueError('Unverified or invalid target')
    out.mkdir(parents=True,exist_ok=resume);engine=None;rows=[];images={};implementation=code_digest([Path(__file__),Path(__file__).with_name('structural_ocr_crops.py')])+':rapidocr-'+importlib.metadata.version('rapidocr')
    with progress_operation('Structural benchmark B3 | verified crops O6/O7',total=len(targets)*2) as work:
        for t in targets:
            c=cases[t['case_id']]
            if c['case_id'] not in images:
                path=checked(root,c['raster']['path'],c['raster']['sha256']);image=cv2.imdecode(np.fromfile(path,dtype=np.uint8),cv2.IMREAD_COLOR);images[c['case_id']]=image
            image=images[c['case_id']];h,w=image.shape[:2];box=pixel_box(t['bbox'],w,h,pad=0);x0,y0,x1,y1=box
            for method in ('O6_detector_recognizer','O7_direct_recognizer'):
                work.set_activity(f'target={t["target_id"]} method={method}');key={'target_identity':fingerprint(t),'case_id':c['case_id'],'raster_sha256':t['raster_sha256'],'method':method,'implementation':implementation}
                path=out/'predictions'/method/(fingerprint(t['target_id'])[:20]+'.json');old=receipt(path,SCHEMA) if resume and path.exists() else None
                if old and all(old.get(k)==v for k,v in key.items()) and old['status']=='success':row=old
                else:
                    if engine is None:engine=rapidocr_engine(1)
                    start=perf_counter();direct=method.startswith('O7');tokens=[];status='success';error=None
                    try:
                        result=engine(image[y0:y1,x0:x1].copy(),use_det=not direct,use_cls=False,use_rec=True)
                        if result.txts is not None:
                            boxes=getattr(result,'boxes',None)
                            for i,(text,confidence) in enumerate(zip(result.txts,result.scores)):
                                if direct or boxes is not None:tokens.append(global_token(text,confidence,None if direct else boxes[i],box,w,h,t['target_id'],direct))
                    except (OSError,ValueError,RuntimeError,cv2.error) as exc:status='failed';error=type(exc).__name__
                    found=[x['time'] for x in clocks(tokens)];expected=t['expected_clock'];raw=' '.join(x['text'] for x in tokens);row=seal(path,dict(key,schema=SCHEMA,target_id=t['target_id'],kind=t['kind'],status=status,error=error,seconds=perf_counter()-start,expected_clock=expected,expected_text=t['expected_text'],raw_text=raw,clock_values=found,clock_hit=bool(expected and expected in found),false_clock=bool(not expected and found),extra_clock_count=max(0,len(found)-int(bool(expected and expected in found))),raw_exact=' '.join(raw.split())==' '.join(t['expected_text'].split()),bbox=t['bbox'],detector_calls=int(not direct),recognizer_calls=int(direct or bool(tokens))))
                rows.append(row);work.advance()
                seal(out/'report.json',dict(schema='nursind.structural.ocr.target_report.v1',dataset_identity=data['identity'],status='running',rows=rows))
        summary={}
        for method in ('O6_detector_recognizer','O7_direct_recognizer'):
            group=[r for r in rows if r['method']==method];ok=[r for r in group if r['status']=='success'];pos=[r for r in ok if r['expected_clock']];neg=[r for r in ok if not r['expected_clock']];summary[method]=dict(success=len(ok),failed=len(group)-len(ok),positives=len(pos),clock_hits=sum(r['clock_hit'] for r in pos),negative_controls=len(neg),false_clock_controls=sum(r['false_clock'] for r in neg),raw_exact=sum(r['raw_exact'] for r in ok),seconds=sum(r['seconds'] for r in ok),detector_calls=sum(r['detector_calls'] for r in ok),recognizer_calls=sum(r['recognizer_calls'] for r in ok))
        result=seal(out/'report.json',dict(schema='nursind.structural.ocr.target_report.v1',dataset_identity=data['identity'],status='complete',rows=rows,summary=summary));work.finish(details=f'crops={len(targets)} methods=2 output={out}')
    return result
