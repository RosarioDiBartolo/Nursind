"""Protect cross-page chronology when internal revisions change an event timestamp."""
from collections import defaultdict
from core.integration.service import owner
from core.pipeline.completion import track_progress
from core.semantic.models import event_pairing_status


def enforce_integrity(documents, by_page, rebuild):
    blocked=set()
    while True:
        groups=defaultdict(list)
        pages=[p for d in documents for p in d['pages']]
        for page in track_progress(pages,total=len(pages),stage='Revision Engine | integrita cronologica'):
            for e in page['entities']:
                if e['type']=='event' and event_pairing_status(e)=='READY':
                    groups[owner(page['page_record']),e['value']['event_ts'][:16]].append((page,e))
        found=set()
        for peers in groups.values():
            if len(peers)<2: continue
            for page,e in peers:
                if not e.get('revision_ids') or e.get('base_value',{}).get('event_ts')==e['value'].get('event_ts'): continue
                active={r['revision_id'] for r in page.get('entity_revisions',[]) if r['status']=='active' and r['action']!='REVOKE'}
                found.update(active.intersection(e['revision_ids']))
        found-=blocked
        if not found: return documents
        blocked.update(found)
        replacements={}
        for ref,items in by_page.items():
            if any(i.get('revision_id') in found for i in items):
                adjusted=[{**i,'status':'conflicting','conflict_reasons':['GLOBAL_TIME_CONFLICT']}
                          if i.get('revision_id') in blocked else i for i in items]
                by_page[ref]=adjusted
                replacements[ref]=rebuild(ref,adjusted)
        documents=[{**d,'pages':[replacements.get(p['page_ref'],p) for p in d['pages']]} for d in documents]
