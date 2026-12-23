"""Read-only comparison with historical Extract output (not same-raster OCR)."""
import json
from pathlib import Path
from core.pipeline.progress import progress_operation
from core.tools.benchmark_storage import location,receipt,seal
from core.tools.structural_benchmark_dataset import SCHEMA as DATASET
from core.tools.structural_benchmark_reference import SCHEMA as REFERENCE,validate
from core.tools.structural_ocr_crops import score,clocks


def compare(dataset, output, *, gold_only=True):
    root=location(dataset);out=location(output);data=receipt(root/'manifest.json',DATASET);rows=[];cases=[]
    for c in data['cases']:
        refs=sorted((root/'references'/c['case_id']).glob('*.json'));label=receipt(refs[-1],REFERENCE) if refs else None
        if gold_only and not label:continue
        if label:validate(label,c)
        cases.append((c,label))
    with progress_operation('Structural benchmark B3 | saved Extract comparison',total=len(cases)) as work:
        for c,label in cases:
            work.set_activity(c['case_id']);row={'case_id':c['case_id'],'strategy':'O1_saved_pipeline_non_equivalent','status':'skipped','elapsed_seconds':None}
            try:
                path=Path(c['source_ref']);doc=json.loads(path.read_text(encoding='utf-8-sig'))
                if doc['extraction']['source_sha256']!=c['pdf_sha256']:raise ValueError('source_hash_mismatch')
                page=next(p for p in doc['layout']['pages'] if p['page_no']==c['pdf_page']);w,h=page['width'],page['height'];r=c['raster'];
                comparable=(page.get('rotation_ccw',0)==0 and r['rotation']==0 and abs((w/h)/(r['width']/r['height'])-1)<.01)
                tokens=[dict(text=str(x['text']),confidence=float(x.get('confidence',0))/100,bbox=[x['x0']/w,x['y0']/h,x['x1']/w,x['y1']/h],bbox_kind='historical_layout',crops=['saved_extract']) for x in page['words']]
                sections=(label or {}).get('sections',{});sections=sections if comparable else {k:v for k,v in sections.items() if k=='punches'}
                row.update(status='success',geometry_comparable=comparable,source_layout_page=c['pdf_page'],token_count=len(tokens),clock_count=len(clocks(tokens)),metrics=score(tokens,sections),note='Historical OCR/native extraction; different rendering, preprocessing, version and DPI may apply; no runtime comparison.')
            except (OSError,ValueError,TypeError,KeyError,StopIteration) as exc:row['reason']=type(exc).__name__
            rows.append(row);work.advance()
        out.mkdir(parents=True,exist_ok=True);result=seal(out/'saved-pipeline-report.json',dict(schema='nursind.structural.ocr.saved.v1',dataset_identity=data['identity'],rows=rows));work.finish(details=f'cases={len(rows)} output={out}')
    return result
