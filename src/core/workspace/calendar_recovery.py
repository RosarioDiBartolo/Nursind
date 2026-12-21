"""Replay independently dated rows when the parsed header conflicts with the calendar."""
from datetime import date

from core.integration.service import reconcile
from core.integration.validation import prepare
from core.pipeline.fingerprints import fingerprint
from core.semantic.anchors import Anchors
from core.semantic.gap_resolution import anchor_for, usable
from core.semantic.merge import merge_page
from core.semantic.models import event_pairing_status
from core.semantic.ocr_gaps import EXPLICIT_CLOCK
from core.semantic.page_state import functional_state
from core.workspace.period_diagnostics import period_diagnostic


STRATEGY = 'documentary-calendar-v1'


def _proposals(page, view, audit, uncertain, anchors):
    month = audit['suggested_period']
    dates = {item['line']: item['date'] for item in audit['witnesses']}
    pending = {g.get('integration_target'): g for g in page['gaps']
               if g['status']=='OPEN' and g['reviewable']}
    targets_by_gap = {g['gap_id']: g.get('integration_target') for g in page['gaps']}
    proposals = []
    for target, info in view['targets'].items():
        line, kind = info.get('line'), info['kind']
        full = month if kind=='period' else dates.get(line)
        if target not in pending or not full or kind not in ('period','date','event'):
            continue
        evidence = info.get('evidence') or {}
        if evidence.get('alternatives') or evidence.get('status')=='conflict':
            continue
        if evidence.get('day') and str(evidence['day']).zfill(2) != full[-2:]:
            continue
        time = evidence.get('time') if kind=='event' else ''
        direction = evidence.get('direction') if kind=='event' else ''
        if kind=='event' and (not time or direction not in ('E','U')):
            continue
        try:
            proposal = prepare(dict(page_ref=page['page_ref'], revision=view['revision'],
                                    target=target, date=full, time=time, direction=direction,
                                    bbox='', depends_on=''), view, info)
        except ValueError:
            continue
        if kind!='period':
            anchor = anchor_for(page, proposal)
            tokens = set(anchor.word_indices)
            if (not usable(vars(anchor), page['geometry'].get('layout_revision'))
                    or not tokens or not tokens <= anchors.words.keys() or tokens & uncertain):
                continue
        if kind=='event':
            token = ''.join(str(anchors.words[i].get('text','')).strip() for i in anchor.word_indices)
            if (not EXPLICIT_CLOCK.fullmatch(token) or token[0].upper()!=direction
                    or token[1:].replace('.', ':').zfill(5)!=time):
                continue
        deps = [targets_by_gap.get(gap_id) for gap_id in pending[target].get('depends_on', ())]
        if None in deps:
            continue
        proposal.update(source_origin='parser',
                        dependencies=deps,
                        proposal_id=fingerprint([STRATEGY, page['page_ref'], view['revision'], month, target, full]))
        proposals.append(proposal)
    return proposals


def recover_calendar(page):
    """Return a disposable effective page; ambiguous and conflicting evidence stays open."""
    view = page['integration_context']
    if view['page'].get('source_mismatch') or not view['page'].get('source_digest'):
        return page
    audit = period_diagnostic(view)
    month = audit and audit['suggested_period']
    if not month or month==view.get('period'):
        return page
    if any(not e['value']['event_ts'].startswith(month) for e in page['entities']
           if e['type']=='event' and event_pairing_status(e)=='READY'):
        return page

    uncertain = {idx for g in page['gaps'] if g['type']=='ocr_quality' and g['status']=='OPEN'
                 for idx in g['anchor'].get('word_indices', ())}
    if any(uncertain.intersection(witness['word_indices']) for witness in audit['witnesses']):
        return page
    period_entities = [e for e in page['entities'] if e['type']=='period' and not e.get('excluded')]
    if len(period_entities)!=1:
        return page

    # Apply the corrected month to the disposable integration context only.
    # The original header, dates and tokens remain available in the audit.
    anchors = Anchors(view.get('spatial_context') or {})
    witness_anchors = [anchors.locate(dict(line_id=w['line'], word_indices=w['word_indices']))
                       for w in audit['witnesses']]
    if not all(a.word_indices and usable(vars(a), page['geometry'].get('layout_revision'))
               and set(a.word_indices) <= set(anchors.lines.get(w['line'], {}).get('word_indices', ()))
               for a,w in zip(witness_anchors, audit['witnesses'])):
        return page
    audit = dict(audit, strategy=STRATEGY, effective_period=month)
    effective_view = dict(view, period=month, page=dict(view['page'], functional_state=functional_state(page)))
    proposals = _proposals(page, effective_view, audit, uncertain, anchors)
    validation_view = dict(effective_view, period=None) if any(i['kind']=='period' for i in proposals) else effective_view
    items = reconcile({page['page_ref']: validation_view}, proposals)
    active = [item for item in items if item['status']=='active']
    if not any(item['kind']=='event' for item in active):
        return page
    original = period_entities[0]
    corrected = date.fromisoformat(month+'-01')
    period = dict(original, value=dict(original['value'], year=corrected.year, month=corrected.month,
                                       source=STRATEGY, original_period=audit['original']),
                  anchor=vars(witness_anchors[0]))
    effective = dict(page, integration_context=effective_view,
                     quality=dict(page['quality'], calendar_recovery=audit),
                     entities=[period if e['id']==original['id'] else e for e in page['entities']])
    effective = merge_page(effective, effective_view, active, documentary=True)
    resolved = {g.get('integration_target') for g in effective['gaps'] if g['status']=='RESOLVED'}
    if any(item['target'] not in resolved for item in active if item['kind']=='event'):
        return page
    by_id = {e['provenance'].get('integration_id'): e for e in effective['entities'] if e['type']=='event'}
    added = [by_id[item['proposal_id']] for item in active if item['kind']=='event']
    for event in added:
        event['attribute_provenance'] = {
            'date': dict(origin='parser', method='documentary_calendar', integration_id=event['provenance']['integration_id'])
        }
    previously_resolved = {g['gap_id'] for g in page['gaps'] if g['status']=='RESOLVED'}
    effective['quality']['calendar_recovery'] = dict(audit, events=sorted(e['id'] for e in added),
        resolved_gaps=sorted(g['gap_id'] for g in effective['gaps']
                             if g['gap_id'] not in previously_resolved and g['status']=='RESOLVED'))
    return effective
