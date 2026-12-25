"""Apply accepted internal revisions to copies; never execute agent observations."""
from copy import deepcopy

from core.pipeline.fingerprints import fingerprint
from core.integration.revision_values import RANK, event_attributes, revise_event, create_event

OPERATION='ENTITY_REVISION'


def is_entity_revision(item):
    return item.get('operation')==OPERATION


def revision_sources(views, history):
    result=[]
    for item in history:
        if not is_entity_revision(item): continue
        view=views.get(item['page_ref'])
        # A manually accepted Workspace revision is bound to the exact PDF
        # and expected entity, not just to a parser generation. A changed
        # entity conflicts during replay; unchanged entities can retain their
        # manual correction after a parser-only revision.
        valid=bool(view and item.get('source_digest') and not view['page'].get('source_mismatch') and
                   (item['revision']==view['revision'] or item.get('workspace_after_ai') and item['source_origin']=='manual_integration')
                   and item.get('source_digest')==view['page'].get('source_digest'))
        result.append({**item,'status':'active' if valid else 'stale',
                       'conflict_reasons':[] if valid else ['REVISION_STALE']})
    return result


def apply_revisions(page, entries, observations, view):
    if not entries: return page, []
    entities={e['id']:e for e in page['entities']}
    results=[deepcopy(i) for i in entries]
    by_id={i['revision_id']:i for i in results}
    revoked=set()
    for item in results:
        if item['status']!='active' or item['action']!='REVOKE': continue
        target=by_id.get(item.get('revokes'))
        if not target or target['action']=='REVOKE' or RANK[target['source_origin']]>RANK[item['source_origin']]:
            item.update(status='conflicting',conflict_reasons=['INVALID_REVOCATION'])
        else: revoked.add(target['revision_id'])
    observed={i['observation_id']:i for i in observations if i.get('type','event')!='page'}
    processed={}
    for item in results:
        identity=item['revision_id']; action=item['action']
        if identity in revoked:
            item['status']='revoked'; continue
        if item['status']!='active' or action=='REVOKE': continue
        if any(processed.get(i)!='active' for i in item.get('depends_on',[])):
            item.update(status='conflicting',conflict_reasons=['DEPENDENCY_UNRESOLVED']); continue
        support=[observed.get(i) for i in item.get('observation_ids',[])]
        if any(not o or o.get('source_status')!='VERIFIED' for o in support):
            item.update(status='conflicting',conflict_reasons=['EVIDENCE_UNAVAILABLE']); continue
        target=entities.get(item.get('target_id'))
        reason=None
        if action in {'UPDATE','DELETE'}:
            if not target or target['type']!='event': reason='TARGET_MISSING'
            elif fingerprint(target)!=item.get('expected_entity'): reason='ENTITY_CHANGED'
        if not reason and action=='UPDATE':
            attributes=event_attributes(target)
            attributes['row_id']=target['value'].get('daily_row_id')
            for key,value in item['changes'].items():
                prior=target.get('attribute_provenance',{}).get(key,{'origin':target['provenance']['origin']})
                if RANK.get(prior['origin'],0)>RANK[item['source_origin']] and attributes[key]!=value:
                    reason='AUTHORITY_CONFLICT'; break
        if not reason and 'row_id' in item.get('changes',{}):
            row_id=item['changes']['row_id']
            row=entities.get(row_id)
            if row_id is not None:
                full=item['changes'].get('date',event_attributes(target)['date'] if target else None)
                dates={e['value'].get('date') for e in entities.values() if e['type']=='date' and e['parent_id']==row_id and e['value'].get('date')}
                if not row or row['type']!='daily_row' or (dates and full not in dates):reason='ROW_ASSOCIATION_CONFLICT'
        if reason:
            item.update(status='conflicting',conflict_reasons=[reason]); continue
        if action=='CREATE': changed=create_event(item,page,view)
        elif action=='UPDATE': changed=revise_event(target,item,view)
        else:
            changed=deepcopy(target); changed['excluded']=True
            changed.setdefault('attribute_provenance',{})['excluded']={'origin':item['source_origin'],
                'revision_id':identity,'reason':item['reason'],'accepted_at':item.get('accepted_at')}
        # A revision cannot silently duplicate another ready punch in this page.
        stamp=changed['value'].get('event_ts'); direction=changed['value'].get('event_kind')
        if not changed.get('excluded') and stamp and direction and any(
            e['id']!=changed['id'] and not e.get('excluded') and e['type']=='event' and
            (e['value'].get('event_ts'),e['value'].get('event_kind'))==(stamp,direction)
            for e in entities.values()):
            item.update(status='conflicting',conflict_reasons=['DUPLICATE_EVENT']); continue
        if 'row_id' not in item['changes'] and (action=='CREATE' or action=='UPDATE' and 'date' in item['changes']):
            full=changed['value'].get('date')
            rows={e['parent_id'] for e in entities.values() if e['type']=='date' and e['value'].get('date')==full}
            if full and len(rows)==1:
                changed['parent_id']=next(iter(rows)); changed['value']['daily_row_id']=changed['parent_id']
        entities[changed['id']]=changed
        item['effective_entity_id']=changed['id']; processed[identity]='active'
    # Keep historical revisions even when no attribute still comes from them.
    used={p.get('revision_id') for e in entities.values() for p in e.get('attribute_provenance',{}).values()}
    for item in results:
        if item['status']=='active' and item['action'] not in {'CREATE','REVOKE'} and item['revision_id'] not in used:
            item['status']='superseded'
    live={e['id'] for e in entities.values() if not e.get('excluded')}
    gaps=[]
    for original in page['gaps']:
        gap=original
        if original.get('resolved_by') and not set(original['resolved_by']) & live:
            gap={**original,'status':'OPEN','resolved_by':[]}
        gaps.append(gap)
    return {**page,'entities':list(entities.values()),'gaps':gaps,'entity_revisions':results}, results
