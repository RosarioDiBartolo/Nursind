"""Deterministic materialization of accepted integrations, never editing parser entities."""
from collections import defaultdict, Counter
from copy import deepcopy
from datetime import date

from core.drive.io_json import load_json
from core.pipeline.completion import track_progress
from core.pipeline.progress import progress_operation, current_operation
from core.integration.service import HISTORY, reconcile, protected_times, closed_by_integrations, canonical_views
from core.integration.validation import event_minute
from core.parsing import calendar_dow
from core.pipeline.fingerprints import fingerprint
from core.pipeline.task_store import run_lease
from core.semantic.gap_resolution import anchor_for, resolve_page, spatial_status
from core.semantic.models import Entity, Gap, Provenance, SpatialAnchor, entity_id
from dataclasses import asdict, replace
from core.semantic.publication import input_revision, manifest, read_documents, publish


def history_revision(root):
    path = root/HISTORY
    history = load_json(str(path)) if path.exists() else []
    return fingerprint(history)


def _materialize(page, item):
    ref = page['page_ref']
    entities = {e['id']:e for e in page['entities']}
    origin = item.get('source_origin','ai_integration')
    if origin not in {'ai_integration','manual_integration'}:
        raise ValueError(f'Unsupported integration origin: {origin}')
    iid = item.get('proposal_id') or fingerprint([ref,item['target'],item['date'],item.get('time'),item.get('direction')])
    provenance = Provenance(origin,integration_id=iid,base_revision=item['revision'])
    anchor = anchor_for(page,item)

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
    # For new supporting entities the source event locates the row, not
    # the exact printed date. Never alter already published parser entities.
    inherited = replace(anchor, method='inherited_event') if anchor.boxes or anchor.point else SpatialAnchor()
    row = add('daily_row',line,{'line':line,'evidence':{}},location=anchor if item['kind']=='date' else inherited)
    add('date',[line,item['date']],{'date':item['date'],'line_id':line},row,
        anchor if item['kind']=='date' else inherited)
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
    views = canonical_views(docs)
    entries = reconcile(views,history,protected_times(views))
    by_page = defaultdict(list)
    for item in entries:
        by_page[item['page_ref']].append(item)
    for ref,page in track_progress(pages.items(), total=len(pages), stage='Merge Integrations | materializzazione pagine'):
        items = by_page[ref]
        active = [i for i in items if i['status']=='active']
        for item in sorted(active,key=lambda i:({'period':0,'date':1,'event':2}[i['kind']],i['target'])):
            _materialize(page,item)
        known_targets = {g.get('integration_target') for g in page['gaps']}
        for item in items:
            if item['target'] in known_targets or item['status']=='active':
                continue
            page['gaps'].append(asdict(Gap(entity_id(ref,'gap',item['target']),ref,
                'unresolved_'+item['kind'],None,ref,'historical_integration',SpatialAnchor(),
                item['revision'],False,integration_target=item['target'])))
            known_targets.add(item['target'])
        if active or items:
            _, recovered = resolve_page(views[ref], page['gaps'], items, page)
            if recovered:
                page['quality']['effective_complete'] = True
        page['quality']['integration_anchors'] = dict(Counter(
            spatial_status(e['anchor']) for e in page['entities']
            if e['provenance']['origin'] != 'parser'))
        page['quality']['active_integrations'] = len(active)
        page['page_record']['events_extracted'] = sum(e['type']=='event' for e in page['entities'])
    report = {'counts':dict(Counter(i['status'] for i in entries)), 'history':entries,
              'total_pages':len(pages), 'effective_complete':sum(p['quality']['effective_complete'] for p in pages.values()),
              'integration_anchors':dict(Counter(spatial_status(e['anchor']) for p in pages.values() for e in p['entities'] if e['provenance']['origin'] != 'parser')),
              'gap_states':dict(Counter(g['status'] for p in pages.values() for g in p['gaps']))}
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
