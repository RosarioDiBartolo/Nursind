"""Convert published parser evidence into canonical entities, retaining exact event rows."""
from dataclasses import asdict
from core.integration.catalog import line_key, allowed_page
from core.semantic.anchors import Anchors
from core.semantic.ocr_gaps import ocr_issues
from core.semantic.models import Entity, Gap, Provenance, SpatialAnchor, CLOSED, entity_id


def build_page(page, evidence, events, layout, origin, view):
    ref = page['page_ref']
    anchors = Anchors(layout)
    provenance = Provenance('parser', origin.get('parser_version'), origin.get('run_id'), origin.get('code_fingerprint'))
    entities = {}

    def add(kind, key, value, anchor=None, parent=None):
        e = Entity(entity_id(ref, kind, key), kind, ref, parent or ref, value, provenance,
                   anchor or SpatialAnchor())
        entities[e.id] = e.as_json()
        return e.id

    def row(item):
        key = line_key(item)
        eid = entity_id(ref, 'daily_row', key)
        if eid not in entities:
            add('daily_row', key, {'line': key, 'evidence': item}, anchors.locate(item, row=True))
        return eid

    period = evidence.get('page_date') or {}
    if page.get('page_year') and page.get('page_month'):
        located = [anchors.locate(a) for a in period.get('anchors', [])]
        anchor = next((a for a in located if a.method != 'none'), None)
        add('period', 'page', {'year': int(page['page_year']), 'month': int(page['page_month']),
                               'source': page.get('year_month_source'), 'evidence': period}, anchor)
    for item in evidence.get('rows', []):
        row(item)
    date_evidence = {line_key(d): d for d in evidence.get('row_date_evidence', [])}
    for item in evidence.get('row_dates', []):
        parent = row(item)
        if item.get('date') and not item.get('weekday_mismatch'):
            add('date', [line_key(item), item['date']], item,
                anchors.locate(date_evidence.get(line_key(item), {})), parent)
    for event in events:
        # Native parser publications preserve logical parent even for wrapped rows.
        parent = row(evidence.get("event_row_links", {}).get(event["event_id"], event))
        # Preserve event identity and exact CSV fields, including overnight timestamps.
        add('event', event['event_id'], event, anchors.locate(event, event=True), parent)
    for i, table in enumerate(layout.get('tables', [])):
        parent = add('table', ['native', i], table, anchors.locate(table))
        for j, column in enumerate(table.get('columns', [])):
            if isinstance(column, dict):
                add('column', ['native',i,j],column,anchors.locate(column),parent)
    for i, table in enumerate(evidence.get('inferred_tables', [])):
        parent = add('table', ['inferred', i], table, anchors.locate(table))
        for j, column in enumerate(evidence.get('columns', [])):
            add('column', [i,j], column, anchors.locate(column), parent)
    # Retain printed column headers even where no table boundary can be proven.
    if evidence.get('columns') and not evidence.get('inferred_tables'):
        parent = add('table','column_group',{'kind':'printed_column_group'},SpatialAnchor())
        for j,column in enumerate(evidence['columns']):
            add('column',['header',j],column,anchors.locate(column),parent)
    gaps = []
    targets = view.get('targets', {})
    period_targets = [k for k,v in targets.items() if v['kind']=='period']
    dates = {v.get('line'):k for k,v in targets.items() if v['kind']=='date'}
    for target, info in sorted(view.get('targets', {}).items()):
        item = info.get('evidence', {})
        parent = entity_id(ref, 'daily_row', info.get('line'))
        deps = list(period_targets) if info['kind']!='period' else []
        if info['kind']=='event' and info.get('line') in dates:
            deps.append(dates[info['line']])
        gap = Gap(entity_id(ref,'gap',target), ref, 'unresolved_'+info['kind'], None,
                  parent if parent in entities else ref, item.get('reason') or 'missing_'+info['kind'],
                  anchors.locate(item), view['revision'], True,
                  depends_on=tuple(entity_id(ref,'gap',dep) for dep in deps), integration_target=target)
        gaps.append(asdict(gap))
    if page.get('quality_state') not in CLOSED or page.get('quality_reasons'):
        # A page-level gap explicitly records uncertainty not covered by individual targets.
        reasons = page.get('quality_reasons') or 'unknown_page_quality'
        gaps.append(asdict(Gap(entity_id(ref,'gap','page'), ref,'page_review',None,ref,reasons,
                    SpatialAnchor(),view['revision'],True,status='OPEN')))
    for item in ocr_issues(layout, evidence):
        reason = item['reason']
        gap = asdict(Gap(entity_id(ref,'gap',['ocr',reason,item]), ref, 'ocr_quality', None, ref, reason,
                         anchors.locate(item),view['revision'],True))
        gap['ocr_evidence'] = item
        if not any(g['gap_id'] == gap['gap_id'] for g in gaps):
            gaps.append(gap)
    return {'page_ref':ref,'geometry':anchors.geom,'entities':list(entities.values()),
            'quality':{'parser':page.get('quality_state'),'effective_complete':page.get('quality_state') in CLOSED},
            'diagnostics':evidence, 'page_record':page, 'gaps':gaps}
