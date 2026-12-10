"""Deterministic materialization of accepted integrations, never editing parser entities."""
from collections import defaultdict, Counter
from copy import deepcopy
from datetime import date

from core.drive.io_json import load_json
from core.pipeline.completion import track_progress
from core.pipeline.progress import progress_operation, current_operation
from core.integration.service import HISTORY, reconcile, protected_times, closed_by_integrations
from core.integration.batch import resolved_parent
from core.integration.validation import event_minute
from core.parsing import calendar_dow
from core.pipeline.fingerprints import fingerprint
from core.pipeline.task_store import run_lease
from core.semantic.anchors import normalize_box
from core.semantic.models import Entity, Gap, Provenance, SpatialAnchor, entity_id
from dataclasses import asdict
from core.semantic.publication import input_revision, manifest, read_documents, publish


def history_revision(root):
    path = root/HISTORY
    history = load_json(str(path)) if path.exists() else []
    return fingerprint(history)


def _check_dependencies(entries, views):
    # Iterate to a fixed point: an active child may depend on a superseded parent.
    by_target = defaultdict(list)
    for item in track_progress(entries, total=len(entries), stage='Merge Integrations | indice dipendenze'):
        by_target[item['page_ref'],item['target']].append(item)
    changed = True
    while changed:
        changed = False
        for item in track_progress(entries, total=len(entries), stage='Merge Integrations | controllo dipendenze'):
            if item['status'] != 'active':
                continue
            for dep in item.get('dependencies', []):
                expected = item['date'][:7] if dep.startswith('period:') else item['date']
                value = resolved_parent(views[item['page_ref']],dep)
                if value == expected or any(p['status'] in {'active','redundant'} and p['date']==expected
                         for p in by_target[item['page_ref'],dep]):
                    continue
                item['status'] = 'conflicting'
                changed = True
                break


def _anchor(page,item):
    # A legacy explicit box has no guaranteed layout binding after a reparse.
    geom = page['geometry']
    if not geom.get('layout_revision'):
        return SpatialAnchor()
    saved = item.get('spatial_anchor')
    if saved and saved.get('layout_revision') == geom['layout_revision']:
        return SpatialAnchor(**saved)
    if item.get('revision') == page['integration_context']['revision']:
        box = normalize_box(item.get('bbox'),geom)
        if box:
            return SpatialAnchor(geom['layout_revision'], boxes=(box,), method='direct_bbox')
        gap = next((g for g in page['gaps'] if g.get('integration_target')==item['target']),None)
        if gap:
            return SpatialAnchor(**gap['anchor'])
    return SpatialAnchor()


def _materialize(page, item):
    ref = page['page_ref']
    entities = {e['id']:e for e in page['entities']}
    origin = item.get('source_origin','ai_integration')
    if origin not in {'ai_integration','manual_integration'}:
        raise ValueError(f'Unsupported integration origin: {origin}')
    iid = item.get('proposal_id') or fingerprint([ref,item['target'],item['date'],item.get('time'),item.get('direction')])
    provenance = Provenance(origin,integration_id=iid,base_revision=item['revision'])
    anchor = _anchor(page,item)

    def add(kind,key,value,parent=ref,location=SpatialAnchor()):
        e = Entity(entity_id(ref,kind,key),kind,ref,parent,value,provenance,location).as_json()
        if e['id'] not in entities:
            entities[e['id']] = e
            page['entities'].append(e)
        return e['id']

    if item['kind']=='period':
        y,m = map(int,item['date'].split('-'))
        add('period','page',{'year':y,'month':m},location=anchor)
        return
    line = item['line']
    row = add('daily_row',line,{'line':line,'evidence':{}},location=anchor if item['kind']=='date' else SpatialAnchor())
    add('date',[line,item['date']],{'date':item['date'],'line_id':line},row,
        anchor if item['kind']=='date' else SpatialAnchor())
    if item['kind']=='event':
        record = page['page_record']
        eid = f"{ref}:integration:{item['target']}"
        value = {k:record.get(k) for k in ('source_doc_json','source_file_id','source_file_name','source_employee','source_drive_path','source_file_link')}
        value.update(event_id=eid,source_event_ref=eid,source_origin=origin,parser_id=origin,
            source_page_no=record['page_no'],source_line_id=line,source_line_no=item.get('evidence',{}).get('line_no'),
            event_ts=event_minute(item)+':00',dow=calendar_dow(date.fromisoformat(item['date'])),
            event_time_hhmm=item['time'],event_kind=item['direction'],event_raw=item.get('evidence',{}).get('text') or item['time'])
        add('event',eid,value,row,anchor)


def merge_documents(documents, history):
    with progress_operation('Merge Integrations | copia modello parser'):
        docs = deepcopy(documents)
    pages = {p['page_ref']:p for d in docs for p in d['pages']}
    views = {ref:p['integration_context'] for ref,p in pages.items()}
    entries = reconcile(views,history,protected_times(views))
    _check_dependencies(entries,views)
    by_page = defaultdict(list)
    for item in entries:
        by_page[item['page_ref']].append(item)
    for ref,page in track_progress(pages.items(), total=len(pages), stage='Merge Integrations | materializzazione pagine'):
        items = by_page[ref]
        active = [i for i in items if i['status']=='active']
        for item in sorted(active,key=lambda i:({'period':0,'date':1,'event':2}[i['kind']],i['target'])):
            _materialize(page,item)
        states = {i['target']:i['status'] for i in items}
        known_targets = {g.get('integration_target') for g in page['gaps']}
        for item in items:
            if item['target'] in known_targets or item['status']=='active':
                continue
            page['gaps'].append(asdict(Gap(entity_id(ref,'gap',item['target']),ref,
                'unresolved_'+item['kind'],None,ref,'historical_integration',SpatialAnchor(),
                item['revision'],False,integration_target=item['target'])))
            known_targets.add(item['target'])
        for gap in page['gaps']:
            status = states.get(gap.get('integration_target'))
            if status:
                gap['status'] = {'active':'RESOLVED','redundant':'REDUNDANT','conflicting':'CONFLICTING'}[status]
        recovered = bool(active and closed_by_integrations(views[ref],{i['target'] for i in active}))
        if recovered:
            page['quality']['effective_complete'] = True
            for gap in page['gaps']:
                if gap['type']=='page_review':
                    gap['status']='RESOLVED'
        page['quality']['active_integrations'] = len(active)
        page['page_record']['events_extracted'] = sum(e['type']=='event' for e in page['entities'])
    report = {'counts':dict(Counter(i['status'] for i in entries)), 'history':entries,
              'total_pages':len(pages), 'effective_complete':sum(p['quality']['effective_complete'] for p in pages.values())}
    return docs,report


def _merge_integrations(root):
    current_operation().phase('Merge Integrations | acquisizione lock artefatti')
    with run_lease(root/'events/.event-writer.lock'):
        current_operation().phase('Merge Integrations | verifica revisione e lettura storico')
        parsed = manifest(root,'parsed')
        if parsed['parser_revision'] != input_revision(root):
            raise ValueError('Parsed Documents is stale: run migration or Parse Documents')
        path = root/HISTORY
        history = load_json(str(path)) if path.exists() else []
        docs,report = merge_documents(list(read_documents(root,'parsed',parsed)),history)
        current_operation().finish(status='partial' if report['counts'].get('conflicting') else 'success', details=f"pagine={report['total_pages']} | integrazioni={report['counts']}")
        result = publish(root,'effective',docs,{'parsed_generation':parsed['generation'],
                       'parser_revision':parsed['parser_revision'],'history_revision':fingerprint(history)},report)
        current_operation().details += f" | output={root / 'effective/run_manifest.json'}"
        return result


def merge_integrations(root):
    with progress_operation(f'Merge Integrations | {root}') as progress:
        result = _merge_integrations(root)
        return result
