"""Selective documentary period recovery in a disposable Effective page."""
from collections import Counter
from copy import deepcopy

from core.integration.revision_values import event_attributes
from core.integration.service import reconcile
from core.pipeline.fingerprints import fingerprint
from core.semantic.anchors import Anchors
from core.semantic.merge import merge_page
from core.semantic.models import event_pairing_status
from core.workspace.attendance_period_evidence import assess_period
from core.workspace.attendance_pairs import instant
from core.workspace.calendar_recovery import _proposals


def _events(page):
    values=[event_attributes(e) for e in page['entities'] if e['type']=='event' and event_pairing_status(e)=='READY']
    return Counter((instant(value),value['direction']) for value in values)


def materialize_period(page):
    """Use existing target/dependency validation; never replace an existing period.

    Caller owns source and review eligibility checks. This function returns
    proposals only; no approvals, source history or operational files are written.
    """
    evidence=assess_period(page)
    result=dict(status='HOLD',reason=evidence['reason'],evidence=evidence,
                candidate=page,proposals=[],added=0,removed=0,duplicates=0)
    if evidence['status']!='CANDIDATE':
        return result
    view=page['integration_context']
    month=evidence['suggested_period']
    if view.get('period') not in (None,'',month):
        return dict(result,reason='existing_period_conflict')
    anchors=Anchors(view['spatial_context'])
    witnesses=[dict(line=r['row_id'],date=r['date']) for r in evidence['rows'] if r['status']=='CONSISTENT']
    uncertain={i for g in page['gaps'] if g['type']=='ocr_quality' and g['status']=='OPEN'
               for i in g['anchor'].get('word_indices',[])}
    proposals=_proposals(page,view,dict(suggested_period=month,witnesses=witnesses),uncertain,anchors)
    for item in proposals:
        item['proposal_id']=fingerprint(['split-printed-period-v1',item['proposal_id'],evidence])
        item['documentary_period_evidence']=evidence
        if item['kind']=='period':
            item['spatial_anchor']=vars(anchors.locate(dict(word_indices=[i for w in evidence['witnesses'] for i in w['word_indices']])))
    items=reconcile({page['page_ref']:view},proposals)
    active=[i for i in items if i['status']=='active']
    if not any(i['kind']=='event' for i in active):
        return dict(result,reason='no_verified_event_target',proposals=items)
    candidate=merge_page(deepcopy(page),view,active,documentary=True)
    resolved={g.get('integration_target') for g in candidate['gaps'] if g['status']=='RESOLVED'}
    if any(i['target'] not in resolved for i in active):
        return dict(result,reason='gap_resolution_incomplete',proposals=items)
    before,after=_events(page),_events(candidate)
    removed=sum((before-after).values())
    added=after-before
    duplicates=sum(n for key,n in added.items() if before[key] or n>1)
    old={e['id']:e for e in page['entities']}
    current={e['id']:e for e in candidate['entities']}
    if removed or duplicates or any(current.get(key)!=value for key,value in old.items()):
        return dict(result,reason='preservation_check_failed',proposals=items)
    row_dates=deepcopy(view.get('row_dates',{}))
    for item in active:
        if item['kind']=='date' and item['line'] in row_dates:
            row_dates[item['line']].update(date=item['date'],weekday_mismatch=False)
    candidate['integration_context']=dict(view,period=month,row_dates=row_dates)
    candidate['quality']['attendance_period_proposal']=dict(evidence=evidence,publication='PROPOSAL_ONLY')
    return dict(result,status='CANDIDATE',reason='verified_additive_materialization',
                candidate=candidate,proposals=items,added=sum(added.values()))
