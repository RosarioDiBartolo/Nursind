"""Bounded, source-bound probes of scheduled OCR tasks; evidence only."""
from copy import deepcopy
from core.documents.pdf_sources import PDFSources
from core.documents.ocr_recovery_reader import CellReader
from core.documents.ocr_recovery_policy import candidates, decision
from core.workspace.recovery_plan import box
from core.pipeline.fingerprints import fingerprint


def probe_task(original,effective,task,store,*,reader=None,row_reader=None,timeout=30):
    if task['status']!='queued' or task['action'] not in ('reread_token','reread_region','reread_row'):
        return {'status':'not_executed','task_id':task['task_id']}
    source=original['integration_context']['page'];geom=original['geometry']
    if (source.get('source_mismatch') or task['page_ref']!=original['page_ref'] or
            task['source_digest']!=source.get('source_digest') or task['layout_revision']!=geom.get('layout_revision') or not box(task['bbox'])):
        raise ValueError('Stale recovery task identity')
    if not isinstance(store,PDFSources):raise TypeError('Verified PDF store required')
    if task['action']=='reread_row':
        from core.documents.missing_row_regional import regional_proposal
        ids={g['gap_id'] for g in task['gaps']}
        gap=next((g for g in effective['gaps'] if g['gap_id'] in ids and g['type']=='missing_daily_row'),None)
        if gap is None:return {'task_id':task['task_id'],'status':'manual_localization_required'}
        return {'task_id':task['task_id'], **(row_reader or regional_proposal)(original,gap,store,timeout=timeout)}
    layout=deepcopy(original['integration_context'].get('spatial_context') or {})
    if (fingerprint(layout)!=task['layout_revision'] or effective.get('geometry',{}).get('layout_revision')!=task['layout_revision']
            or effective.get('integration_context',{}).get('page',{}).get('source_digest')!=task['source_digest']
            or layout.get('width')!=geom.get('width') or layout.get('height')!=geom.get('height')):
        raise ValueError('Incompatible OCR geometry')
    if geom.get('rotation_ccw') not in (0,90,180,270):raise ValueError('Unverified OCR rotation')
    layout['rotation_ccw']=geom['rotation_ccw']
    path=store.resolve(task['source_digest'])
    if path is None:return {'task_id':task['task_id'],'status':'source_missing_or_invalid'}
    import pymupdf
    normalized=task['bbox']; region=[normalized[0]*layout['width'],normalized[1]*layout['height'],normalized[2]*layout['width'],normalized[3]*layout['height']]
    selected=[c for c in candidates(layout) if c['word_index'] in task['word_indices']]
    with pymupdf.open(path) as pdf:
        number=int(source['page_no'])
        if not 1<=number<=len(pdf):raise ValueError('Invalid source page number')
        readings=(reader or CellReader())(pdf[number-1],layout,region)
    if store.resolve(task['source_digest'])!=path:raise ValueError('Source changed during OCR probe')
    result={'task_id':task['task_id'],'status':'proposal_requires_review','readings':readings,'source_digest':task['source_digest'],
            'layout_revision':task['layout_revision'],'bbox':normalized,'word_indices':task['word_indices']}
    if task['action']=='reread_token' and len(selected)==1:
        result['candidate']=selected[0];result['decision']=decision(selected[0],readings)
    return result
