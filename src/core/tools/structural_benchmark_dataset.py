"""Frozen structural benchmark inputs; no OCR or operational publication."""
from pathlib import Path
import re
import pymupdf
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.tools.benchmark_storage import location, reserve, seal, receipt, checked

SCHEMA='nursind.structural.dataset.v1'
STRATA=('full_borders','partial_borders','borderless','difficult_scan','complex_mixed')


def prepare(root, name, candidates, *, dpi=150, quota=8):
    if type(dpi) is not int or not 72<=dpi<=400 or type(quota) is not int or quota<1:
        raise ValueError('Invalid raster DPI or quota')
    if len(candidates)!=len(STRATA)*quota or any(sum(c.get('stratum')==s for c in candidates)!=quota for s in STRATA):
        raise ValueError('Dataset must have the declared quota per candidate stratum')
    identities=set()
    for c in candidates:
        sha,page=c.get('pdf_sha256'),c.get('pdf_page')
        if not isinstance(sha,str) or not re.fullmatch('[a-f0-9]{64}',sha) or type(page) is not int or page<1:
            raise ValueError('Candidate requires exact source hash and physical page')
        if (sha,page) in identities: raise ValueError('Duplicate physical page')
        identities.add((sha,page))
        if not c.get('selection_reason') or not c.get('lot'):
            raise ValueError('Candidate requires provenance and stratum rationale')
    out=reserve(location(root,name)); (out/'rasters').mkdir()
    cases=[]
    with progress_operation('Structural benchmark | freeze candidates',total=len(candidates)) as work:
        for c in candidates:
            identity=fingerprint([c['pdf_sha256'],c['pdf_page']]); case_id=identity[:20]
            item={k:c[k] for k in ('lot','pdf_sha256','pdf_page','stratum','selection_reason')}
            item.update(case_id=case_id,stratum_status='candidate',source_status='missing_pdf',raster=None)
            if c.get('source_ref'): item['source_ref']=c['source_ref']
            source=Path(c['pdf_path']) if c.get('pdf_path') else None
            work.set_activity(f'case={case_id}')
            if source and source.is_file():
                try:
                    if file_digest(source)!=c['pdf_sha256']:
                        raise ValueError('hash_mismatch')
                    with pymupdf.open(source) as pdf:
                        page=pdf[c['pdf_page']-1]; pix=page.get_pixmap(dpi=dpi,colorspace=pymupdf.csRGB,alpha=False)
                        path=out/'rasters'/f'{case_id}.png'; pix.save(path)
                        item.update(source_status='verified_pdf',raster={'path':path.relative_to(out).as_posix(),
                            'sha256':file_digest(path),'width':pix.width,'height':pix.height,'dpi':dpi,
                            'coordinate_space':'normalized_upright_raster_top_left_v1','rotation':page.rotation})
                except (OSError,ValueError,RuntimeError,IndexError):
                    item['source_status']='invalid_pdf_or_page'
            cases.append(item); work.advance()
        ready=sum(c['source_status']=='verified_pdf' for c in cases)
        work.finish(status='success' if ready==len(cases) else 'partial',details=f'ready={ready} missing={len(cases)-ready} output={out}')
    return seal(out/'manifest.json',{'schema':SCHEMA,'status':'ready' if ready==len(cases) else 'partial',
        'quota':quota,'dpi':dpi,'cases':cases})


def verify(root):
    root=location(root); data=receipt(root/'manifest.json',SCHEMA)
    with progress_operation('Structural benchmark | verify rasters',total=len(data['cases'])) as work:
        for case in data['cases']:
            if case['raster']:
                checked(root,case['raster']['path'],case['raster']['sha256'])
            work.advance()
        work.finish(details=f'cases={len(data["cases"])}')
    return data
