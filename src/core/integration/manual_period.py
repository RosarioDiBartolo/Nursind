"""Admission of a missing, single-month page period into the existing history."""
from datetime import date
import re

from core.drive.io_json import load_json, write_json
from core.events.extraction.versioning import utc_now
from core.integration.validation import prepare, target_for
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease

TARGET = 'period:' + fingerprint('page')[:24]


def is_manual_period(item):
    return item.get('kind') == 'period' and item.get('manual_page_period') is True and (
        item.get('source_origin') == 'manual_integration')


def history_entries(root):
    from core.integration.service import HISTORY
    path = root / HISTORY
    return load_json(str(path)) if path.exists() else []


def period_status(page, history=(), coverage=None):
    """Only add a period where no established calendar already exists."""
    from core.semantic.event_coverage import page_coverage
    from core.integration.revision_values import event_attributes

    ref, view = page['page_ref'], page['integration_context']
    prior = [i for i in history if i.get('page_ref') == ref and i.get('kind') == 'period'
             and i.get('source_origin') == 'manual_integration']
    if prior:
        return dict(eligible=False, reason='manual_period_already_entered', period=prior[-1]['date'])
    if view['page'].get('source_mismatch') or not view['page'].get('source_digest'):
        return dict(eligible=False, reason='source_unverified')
    if view.get('period'):
        return dict(eligible=False, reason='period_exists', period=view['period'])
    periods = set()
    for e in page['entities']:
        if e.get('excluded'):
            continue
        if e['type'] == 'period':
            v = e['value']
            if v.get('year') and v.get('month'):
                periods.add(f"{int(v['year']):04d}-{int(v['month']):02d}")
        elif e['type'] == 'date' and e['value'].get('date'):
            periods.add(e['value']['date'][:7])
        elif e['type'] == 'event':
            full = event_attributes(e)['date']
            if full:
                periods.add(full[:7])
    for row in view.get('row_dates', {}).values():
        if row.get('date') and not row.get('weekday_mismatch'):
            periods.add(row['date'][:7])
    for evidence in view.get('date_evidence', ()):
        if isinstance(evidence, dict) and evidence.get('raw_date'):
            periods.add(evidence['raw_date'][:7])
    for o in (page.get('ai_review') or {}).get('observations', ()):
        if o.get('type') == 'period' and o.get('value'):
            periods.add(o['value'])
        elif o.get('type') == 'date' and o.get('value'):
            periods.add(o['value'][:7])
        elif o.get('type') == 'event' and o.get('date'):
            periods.add(o['date'][:7])
    if periods:
        return dict(eligible=False, reason='calendar_exists', periods=sorted(periods))
    coverage = coverage if coverage is not None else page_coverage(page)
    blocked = coverage['not_recovered_reasons'].get('missing_period', 0)
    gap = any(g['type'] == 'unresolved_period' and g['status'] in ('OPEN', 'MANUAL_CLOSED')
              for g in page['gaps'])
    return dict(eligible=bool(blocked or gap), reason='missing_period' if blocked or gap else 'no_period_gap',
                blocked_observations=blocked)


def pending_entries(root, parsed, effective, history):
    """Recognize only a suffix of period additions bound to the active publication.

    This is an Explorer-only exception to allow batch entry. Ordinary downstream
    consumers continue to reject stale Effective; arbitrary history edits cannot
    use this exception.
    """
    from core.semantic.merge import effective_inputs_match
    if not parsed or not effective:
        return []
    generation = effective['generation']
    cut = len(history)
    while cut and is_manual_period(history[cut-1]) and (
            history[cut-1].get('base_effective_generation') == generation):
        cut -= 1
    if cut == len(history) or not effective_inputs_match(
            effective, parsed, fingerprint(history[:cut]), root=root):
        return []
    return history[cut:]


def submit_period(root, *, document_id, page_ref, expected_generation, period):
    """Persist exactly one fill-only period; do not modify AI or parser artifacts."""
    from core.integration.service import HISTORY, reconcile
    from core.semantic.source import current_parsed, parser_lock
    from core.semantic.publication import manifest, read_page
    from core.semantic.merge import effective_inputs_match
    from core.integration.ai_review_state import review_lock

    if not isinstance(period, str) or not re.fullmatch(r'\d{4}-\d{2}', period):
        raise ValueError('Periodo richiesto nel formato YYYY-MM')
    date.fromisoformat(period + '-01')
    # Match the merge lock order, preventing concurrent AI replacement or ingest.
    with progress_operation('Inspector | periodo manuale') as progress, run_lease(review_lock(root)):
        progress.phase('Attesa lock artefatti')
        with run_lease(parser_lock(root)):
            progress.phase('Verifica generazione, sorgente e storico')
            parsed = current_parsed(root)
            active = manifest(root, 'effective')
            history = history_entries(root)
            if active['generation'] != expected_generation or not (
                    effective_inputs_match(active, parsed, fingerprint(history), root=root)
                    or pending_entries(root, parsed, active, history)):
                raise ValueError('Effective cambiato: aggiornare Explorer')
            page = read_page(root, 'effective', document_id, page_ref, active)
            original = read_page(root, 'parsed', document_id, page_ref, parsed)
            view = original['integration_context']
            local = [i for i in history if i.get('page_ref') == page_ref]
            status = period_status(page, local)
            if not status['eligible']:
                raise ValueError(status['reason'])
            target = next((k for k,v in view['targets'].items() if v['kind']=='period'), TARGET)
            row = dict(page_ref=page_ref, revision=view['revision'], target=target,
                       date=period, time='', direction='', bbox='', depends_on='')
            item = prepare(row, view, target_for(view, target))
            item.update(source_origin='manual_integration', manual_page_period=True,
                        base_effective_generation=active['generation'], accepted_at=utc_now(),
                        proposal_id=fingerprint(['manual-page-period', page_ref, view['revision'], period]))
            existing = reconcile({page_ref:view}, local)
            evaluated = reconcile({page_ref:view}, local+[item])
            if evaluated[-1]['status'] != 'active' or any(
                    a['status']=='active' and b['status']!='active'
                    for a,b in zip(existing,evaluated[:-1])):
                raise ValueError('Periodo incompatibile con integrazioni o dati esistenti')
            progress.phase('Registrazione integrazione manuale')
            write_json(str(root/HISTORY), history+[item])
        progress.finish(details='periodi salvati=1 | merge differito')
    return dict(period=period, saved=True, merge_required=True)
