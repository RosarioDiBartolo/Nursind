"""Protect page-local punch identity when internal revisions change timestamp or direction."""
from collections import defaultdict
from core.integration.service import collision_key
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
                    value=e['value']
                    groups[(page['page_ref'], collision_key(page['page_record'],value['event_ts'],value['event_kind']))].append((page,e))
        found=set()
        for peers in groups.values():
            if len(peers)<2: continue
            for page,e in peers:
                base=e.get('base_value',{})
                value=e['value']
                if not e.get('revision_ids') or (base.get('event_ts'),base.get('event_kind')) == (value.get('event_ts'),value.get('event_kind')): continue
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
