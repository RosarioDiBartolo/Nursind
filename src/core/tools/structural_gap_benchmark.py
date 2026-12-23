"""B4 shadow benchmark: compare B2 geometry and frozen B3 OCR, never run OCR."""
from collections import Counter,defaultdict
import logging
import re
import cv2
import numpy as np
from core.pipeline.progress import progress_operation
from core.tools.benchmark_storage import checked, location, receipt, seal
from core.tools.structural_benchmark_dataset import SCHEMA as DATASET
from core.tools.structural_benchmark_reference import SCHEMA as REFERENCE,validate
from core.tools.structural_segmentation_benchmark import PRED
from core.tools.structural_visual_gaps import diagnose,center_inside
from core.tools.structural_gap_fixtures import scenarios,structural_controls

LOG=logging.getLogger(__name__)
SCHEMA='nursind.structural.visual_gaps.v1'; OCR_SCHEMA='nursind.structural.ocr.prediction.v1'; METHOD='S2_projection_components'


def tokens_at(root,case):
    source=root/'predictions'/METHOD/'O0_full'/f"{case['case_id']}.json"
    if not source.is_file(): return None,None
    pred=receipt(source,OCR_SCHEMA)
    if pred.get('raster_sha256')!=case['raster']['sha256'] or pred.get('case_id')!=case['case_id']:
        raise ValueError('OCR raster identity mismatch')
    if pred.get('status')!='success' or any(t.get('bbox_kind')!='detected' for t in pred['tokens']): return None,pred['identity']
    return [dict(t,confidence=t['confidence']*100 if t.get('confidence') is not None else None) for t in pred['tokens']],pred['identity']


def oracle(root,case,image,words,dataset):
    refs=sorted((root/'references'/case['case_id']).glob('*.json'))
    if not refs: return None
    label=receipt(refs[-1],REFERENCE)
    if label.get('dataset_identity')!=dataset: raise ValueError('Oracle dataset mismatch')
    sections=validate(label,case)['sections'];geo=sections['geometry']
    if geo['verification']!='verified': return None
    regions=geo['items']; results=diagnose(image,regions,words,coordinate_verified=True)
    occupied={p['cell_id']:p['time'] for p in sections['punches']['items'] if p.get('cell_id')} if sections['punches']['verification']=='verified' else {}
    empty=set(sections['empty_cells']['items']) if sections['empty_cells']['verification']=='verified' else set()
    # Separate ground-truth controls, never feed semantic labels into detector.
    controls=[];injections=[]
    for r in results:
        if r['id'] in set(occupied)|empty:
            record=dict(id=r['id'],truth='occupied' if r['id'] in occupied else 'empty',status=r['status'])
            if words is not None and r['id'] in occupied:
                x0,y0,x1,y1=r['bbox']
                overlapping=[t for t in words if max(x0,t['bbox'][0])<min(x1,t['bbox'][2]) and max(y0,t['bbox'][1])<min(y1,t['bbox'][3])]
                clock=occupied[r['id']]
                record['clock_text_in_overlapping_token']=any(re.search(r'(?<!\d)'+re.escape(clock)+r'(?!\d)',t.get('text','')) for t in overlapping)
            controls.append(record)
        if words is None or r['id'] not in occupied or r['status']!='PRESENT': continue
        original=[t for t in words if center_inside(t,r['bbox'])]
        if not any(re.search(r'(?<!\d)'+re.escape(occupied[r['id']])+r'(?!\d)',t.get('text','')) for t in original): continue
        altered=[t for t in words if not center_inside(t,r['bbox'])]
        detected=diagnose(image,[{k:r[k] for k in ('id','kind','bbox')}],altered,coordinate_verified=True)[0]
        injections.append(dict(id=r['id'],bbox=r['bbox'],expected_clock=occupied[r['id']],injection='delete_centered_cell_tokens_may_span_multiple_cells',status=detected['status'],detected=detected['status']=='NO_TOKEN'))
    return dict(reference_identity=label['identity'],geometry_coverage=geo['coverage'],regions=results,controls=controls,injections=injections)


def targeted_control(target_root, case_row):
    """Consume already executed direct-cell OCR only; no extra inference."""
    oracle=case_row.get('oracle') or {}; injections=oracle.get('injections',[])
    results=[]
    for inject in injections:
        record=dict(case_id=case_row['case_id'],cell_id=inject['id'],expected_clock=inject['expected_clock'],
                    detection_triggered=inject['detected'],kind='synthetic_token_deletion_on_verified_real_crop',status='NOT_RUN')
        if target_root is None:
            results.append(record);continue
        file=target_root/'predictions'/METHOD/'O7_direct_cells_oracle'/f"{case_row['case_id']}.json"
        if not file.is_file(): results.append(record);continue
        pred=receipt(file,OCR_SCHEMA)
        if (pred.get('case_id')!=case_row['case_id'] or pred.get('raster_sha256')!=case_row['raster_sha256']
                or pred.get('reference_identity')!=oracle['reference_identity'] or pred.get('strategy')!='O7_direct_cells_oracle'):
            raise ValueError('Targeted OCR identity mismatch')
        call=next((c for c in pred.get('calls',[]) if c['crop_id']==inject['id']),None)
        if call is None: results.append(record);continue
        tokens=[t for t in pred.get('tokens',[]) if inject['id'] in t.get('crops',[])]
        found=any(re.search(r'(?<!\d)'+re.escape(inject['expected_clock'])+r'(?!\d)',t.get('text','')) for t in tokens)
        record.update(status='failed' if call.get('error') else 'success',clock_read_again=found,seconds=call.get('seconds'),
                      target_ocr_identity=pred['identity'],token_count=len(tokens),automatic_recovery=False)
        results.append(record)
    return results


def run(dataset,b2,b3,out, *, targeted=None):
    root=location(dataset);b2=location(b2);b3=location(b3);out=location(out)
    target_root=location(targeted) if targeted else None
    if any(out==p or out.is_relative_to(p) or p.is_relative_to(out) for p in (root,b2,b3,*([target_root] if target_root else []))):
        raise ValueError('Use separate output directory')
    out.mkdir(parents=True,exist_ok=True)
    data=receipt(root/'manifest.json',DATASET);rows=[];counts=defaultdict(Counter)
    with progress_operation('Structural benchmark B4 | visual gaps shadow',total=len(data['cases'])) as work:
        for case in data['cases']:
            work.set_activity(f"case={case['case_id']}")
            row=dict(case_id=case['case_id'],stratum=case['stratum'],raster_sha256=(case.get('raster') or {}).get('sha256'))
            try:
                path=checked(root,case['raster']['path'],case['raster']['sha256'])
                image=cv2.imdecode(np.fromfile(path,dtype=np.uint8),cv2.IMREAD_GRAYSCALE)
                pred=receipt(b2/'predictions'/METHOD/f"{case['case_id']}.json",PRED)
                if pred['raster_sha256']!=case['raster']['sha256']: raise ValueError('Geometry raster mismatch')
                words,ocr_id=tokens_at(b3,case)
                # No valid column/cell matching on B2 seed; abstain from those proposals.
                regions=[i for i in pred['items'] if i['kind'] in ('region','row')]
                findings=diagnose(image,regions,words,coordinate_verified=True)
                gold=oracle(root,case,image,words,data['identity'])
                row.update(status='success' if words is not None else 'NOT_RUN',geometry_identity=pred['identity'],ocr_identity=ocr_id,regions=findings,oracle=gold,
                           semantic_schema='unverified_no_calendar_or_paired_column_inference')
                for name in ('all',case['stratum']): counts[name].update(v['status'] for v in findings)
            except (ValueError,OSError,RuntimeError,cv2.error,TypeError,KeyError) as exc:
                row.update(status='failed',error=type(exc).__name__); LOG.warning('B4 case=%s failed=%s',case['case_id'],type(exc).__name__)
            rows.append(row);work.advance()
        synthetic=list(scenarios());controls=structural_controls();oracle_controls=Counter((c['truth'],c['status']) for r in rows if r.get('oracle') for c in r['oracle']['controls'])
        injections=[i for r in rows if r.get('oracle') for i in r['oracle']['injections']]
        known={k:sum(r[k] for r in synthetic) for k in ('tp','fp','fn','tn')}
        known.update(recall=known['tp']/(known['tp']+known['fn']),false_positive_rate=known['fp']/(known['fp']+known['tn']))
        processed=sum(r['status']=='success' for r in rows)
        targeted_results=[x for r in rows for x in targeted_control(target_root,r)]
        result=seal(out/'report.json',dict(schema=SCHEMA,dataset_identity=data['identity'],status='success' if processed==len(rows) else 'partial',cases=rows,
            geometry_counts={k:dict(v) for k,v in counts.items()},synthetic=synthetic,synthetic_totals=known,structural_controls=controls,
            oracle_partial=dict(controls=[dict(truth=k[0],status=k[1],count=v) for k,v in oracle_controls.items()],injected_cells=len(injections),detected=sum(i['detected'] for i in injections)),recovery='NOT_RUN_no_true_missing_gold_clock',targeted_synthetic_controls=targeted_results))
        work.finish(status=result['status'],details=f'OCR-ready={processed}/{len(rows)} | output={out}')
    return result
