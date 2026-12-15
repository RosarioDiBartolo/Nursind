"""Canonical projections and a distinct, unpublished page editing preview."""
from core.drive.io_json import load_json
from core.integration.service import HISTORY
from core.semantic.review_preview import preview_page
from core.pipeline.fingerprints import fingerprint
from core.semantic.merge import history_revision, effective_inputs_match
from core.semantic.models import CLOSED, event_extraction_status, event_pairing_status
from core.semantic.event_coverage import page_coverage
from core.semantic.page_calendar import page_calendar
from core.integration.revision_values import event_attributes
from core.semantic.publication import manifest, read_page
from core.semantic.source import current_parsed, StaleParsed, pending_path


def available_generations(root):
    if not (root/'parsed/run_manifest.json').exists() and not pending_path(root).exists():
        return {'status':'not_published','parsed':None,'effective':None}
    try:
        parsed = current_parsed(root)
    except StaleParsed:
        return {'status':'stale','parsed':None,'effective':None}
    effective = None
    if (root/'effective/run_manifest.json').exists():
        candidate = manifest(root,'effective')
        if effective_inputs_match(candidate, parsed, history_revision(root), root=root):
            effective = candidate
    return {'status':'current' if effective else 'merge_required','parsed':parsed,'effective':effective}


def punch_display_label(item):
    """Full documentary date, clock and direction; preserve printed 24:00."""
    if event_pairing_status(item) != 'READY':
        return None
    attrs = event_attributes(item)
    full, clock, direction = attrs['date'], attrs['time'], attrs['direction']
    if not full or not clock or direction not in ('E', 'U'):
        return None
    year, month, day = full.split('-')
    verso = 'Entrata (E)' if direction == 'E' else 'Uscita (U)'
    return f'{day}/{month}/{year} · {clock} · {verso}'


def page_projection(root, document_id, ref, layout, generations, *, reader=read_page, published_only=False):
    history_path = root / HISTORY
    history = load_json(str(history_path)) if not published_only and history_path.exists() else []
    result = {'status':generations['status'], 'history_revision':fingerprint(history)}
    if published_only:
        result.pop('history_revision')
    for stage in ('parsed','effective') if published_only else ('parsed','effective','preview'):
        info = generations['parsed'] if stage == 'preview' and not generations['effective'] else generations.get(stage)
        if not info or document_id not in info['document_hashes']:
            result[stage] = None
            continue
        page = reader(root,'parsed' if stage == 'preview' else stage,document_id,ref,info)
        if published_only and stage == 'effective':
            result['ai'] = page.get('ai_review', {}).get('observations', [])
        if stage == 'preview':
            page = preview_page(page,history)
        if stage == 'parsed':
            result['review_revision'] = page['integration_context']['revision']
            result['review_source_digest'] = page['integration_context']['page'].get('source_digest')
        # Never draw anchors from a stale or unrelated layout.
        valid = bool(layout and fingerprint(layout)==page['geometry'].get('layout_revision'))
        items = []
        for item in page['entities'] + page['gaps']:
            gap = 'gap_id' in item
            kind = 'gap' if gap else item['type']
            value = item if gap else item['value']
            origin = 'gap' if gap else item['provenance']['origin']
            label = (item['reason']+' · '+item['status'] if gap else
                f"{value.get('event_kind')} {value.get('event_time_hhmm')}" if kind=='event' else
                value.get('date') if kind=='date' else
                f"{value.get('year')}-{value.get('month'):02d}" if kind=='period' else
                value.get('text') or value.get('line') or kind)
            if kind == 'event' and event_pairing_status(item) != 'READY':
                label += ' · data/abbinamento non risolto'
            ident = item['gap_id'] if gap else item['id']
            anchor = item['anchor']
            boxes = []; point = None
            if valid and anchor.get('layout_revision')==page['geometry']['layout_revision']:
                w,h = layout.get('width'),layout.get('height')
                if w and h:
                    boxes = [[x0*w,y0*h,x1*w,y1*h] for x0,y0,x1,y1 in anchor['boxes']]
                    point = [anchor['point'][0]*w,anchor['point'][1]*h] if anchor.get('point') else None
            from core.semantic.gap_resolution import spatial_status
            items.append({'id':ident,'kind':'semantic_'+kind,'label':label or kind,
                         'anchor_status':spatial_status(anchor), 'gap_status':item.get('status') if gap else None,
                         'resolved_by':item.get('resolved_by',[]),
                         'origin':origin,'detail':item,'entity_hash':fingerprint(item),'boxes':boxes,'point':point,
                         'display_label':punch_display_label(item) if kind=='event' else None,
                         'extraction_status':event_extraction_status(item) if kind=='event' else None,
                         'pairing_status':event_pairing_status(item) if kind=='event' else None,
                         'bbox': [min(b[0] for b in boxes),min(b[1] for b in boxes),
                                  max(b[2] for b in boxes),max(b[3] for b in boxes)] if boxes else None})
        quality = dict(page['quality'])
        original = quality.get('parser')
        computed = 'COMPLETE' if quality.get('effective_complete') and original not in CLOSED else original
        quality.setdefault('parser_state', original)
        quality.setdefault('computed_state', computed)
        quality.setdefault('effective_state', computed)
        quality.setdefault('state_origin', 'integration_computed' if computed != original else 'parser')
        result[stage] = {'generation':None if stage == 'preview' else info['generation'],
                         'published':stage != 'preview','quality':quality,
                         'event_coverage':page_coverage(page) if stage == 'effective' else None,
                         'items':items,'layout_matches':valid,'calendar':page_calendar(page),
                         'observations':page.get('observations', []), 'agent_reviews':page.get('agent_reviews',[]),
                         'entity_revisions':page.get('entity_revisions',[]),
                         'revision_proposals':page.get('revision_proposals',[])}
    return result
