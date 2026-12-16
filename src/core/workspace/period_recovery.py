"""Complete documentary parser candidates from an explicitly entered page period.

The resulting proposals are disposable inputs to the existing reconciliation
engine. No parser record or source operation is modified.
"""
from collections import defaultdict
from datetime import date

from core.integration.manual_period import is_manual_period
from core.integration.revision_engine import is_entity_revision
from core.integration.service import canonical_views, reconcile
from core.integration.validation import prepare
from core.parsing import calendar_dow
from core.pipeline.fingerprints import fingerprint


def derive_period_recovery(documents, history):
    views = canonical_views(documents)
    grouped = defaultdict(list)
    for item in history:
        grouped[item['page_ref']].append(item)
    derived = []
    for ref, local in grouped.items():
        view = views.get(ref)
        if not view or any(is_entity_revision(i) for i in local):
            continue
        initial = reconcile({ref:view}, local)
        periods = [i for i in initial if i['status']=='active' and is_manual_period(i)]
        if len(periods)!=1:
            continue
        period = periods[0]
        if view.get('period') or view['page'].get('source_mismatch'):
            continue
        explicit = {i['target'] for i in initial if i['status'] in ('active','redundant','conflicting')}
        proposals = []
        dates = {}
        for target, info in view['targets'].items():
            if info['kind'] not in ('date','event') or target in explicit:
                continue
            line = info.get('line')
            row = view.get('row_dates',{}).get(line) or {}
            evidence = info.get('evidence') or {}
            if (not line or not row.get('day') or row.get('date') or row.get('weekday_mismatch')
                    or evidence.get('weekday_mismatch') or evidence.get('status')=='conflict'
                    or evidence.get('alternatives')):
                continue
            try:
                full = date.fromisoformat(f"{period['date']}-{int(row['day']):02d}")
                if evidence.get('day') and int(evidence['day'])!=full.day:
                    continue
                if evidence.get('date') and evidence['date']!=full.isoformat():
                    continue
                if row.get('dow') and row['dow']!=calendar_dow(full):
                    continue
                if evidence.get('dow') and evidence['dow']!=calendar_dow(full):
                    continue
                time = evidence.get('time') if info['kind']=='event' else ''
                direction = evidence.get('direction') if info['kind']=='event' else ''
                if info['kind']=='event' and (not time or direction not in ('E','U')):
                    continue
                raw = dict(page_ref=ref, revision=view['revision'], target=target,
                           date=full.isoformat(),time=time,direction=direction,bbox='',depends_on='')
                item = prepare(raw,view,info)
            except (ValueError,TypeError,KeyError):
                continue
            item.update(source_origin='manual_integration',dependencies=[period['target']],
                        derived_from_period=period['proposal_id'],
                        proposal_id=fingerprint(['workspace-period-v1',period['proposal_id'],target,raw['date']]))
            proposals.append(item)
            if info['kind']=='date':
                dates[line]=target
        for item in proposals:
            if item['kind']=='event' and item['line'] in dates:
                item['dependencies'].append(dates[item['line']])
        if not proposals:
            continue
        checked = reconcile({ref:view},local+proposals)
        old = {i['proposal_id'] for i in initial if i['status']=='active'}
        live = {i['proposal_id'] for i in checked if i['status']=='active'}
        if not old <= live:
            continue
        derived.extend(i for i in proposals if i['proposal_id'] in live)
    return derived
