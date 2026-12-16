"""Pure composition of source records; the same merge rules as existing publications."""
from collections import Counter, defaultdict
from pathlib import Path
from copy import deepcopy
from dataclasses import dataclass

from core.integration.ai_review_materialization import merge_ai_sources
from core.semantic.merge import merge_documents, _quality_report, MERGE_ALGORITHM
from core.semantic.quality_report import snapshot, final_report
from core.semantic.ai_quality import POLICY as GAP_POLICY
from core.semantic.diagnostics import diagnostics_report
from core.integration.ai_review_state import ALGORITHM
from core.pipeline.fingerprints import fingerprint, code_digest
from core.workspace.period_recovery import derive_period_recovery

POLICY = fingerprint([MERGE_ALGORITHM, ALGORITHM, GAP_POLICY,
                      code_digest([Path(__file__),Path(__file__).with_name('period_recovery.py')])])
from core.semantic.manual_gap_review import apply_page
from core.semantic.event_coverage import summarize_documents
from core.semantic.models import validate_document, event_pairing_status


@dataclass(frozen=True)
class Profile:
    ai: bool = True
    manual: bool = True
    historical_ai: bool = True
    adjacent_recovery: bool = True
    period_recovery: bool = True
    disabled_sources: tuple = ()


def compose(documents, parsed, sources, profile=Profile()):
    """No database or filesystem access; output is disposable."""
    history, ai, reviews = [], {}, {}
    for row in sources:
        if not row['active'] or row['id'] in profile.disabled_sources:
            continue
        kind, origin, value = row['kind'], row['origin'], row['payload']
        if origin == 'manual' and not profile.manual:
            continue
        if kind == 'history' and origin == 'ai' and not profile.historical_ai:
            continue
        if kind == 'history':
            history.append(value)
        elif kind == 'ai' and profile.ai:
            key = fingerprint(value['source'])
            if key not in ai:
                ai[key] = dict(schema=value['schema'],source=value['source'],pages=[])
            ai[key]['pages'].extend(value['pages'])
        elif kind == 'review':
            reviews[row['ref']] = value
    if profile.period_recovery:
        history += derive_period_recovery(documents,history)
    baseline = snapshot(p for doc in documents for p in doc['pages'])
    docs, report, _, _, _ = merge_documents(deepcopy(documents), history, parsed=parsed,
                                          baseline=baseline,defer_diagnostics=True)
    decisions = []
    if ai:
        docs, ai_report = merge_ai_sources(docs, list(ai.values()), adjacent_recovery=profile.adjacent_recovery)
        decisions = ai_report['decisions']
        report['ai_review'] = ai_report
    docs = [dict(doc, pages=[apply_page(p, reviews.get(p['page_ref'])) for p in doc['pages']]) for doc in docs]
    pages = [p for d in docs for p in d['pages']]
    for doc in docs:
        validate_document(doc)
    report.update(_quality_report(pages))
    report.update(final_report(pages, baseline))
    report['diagnostics'] = diagnostics_report(pages,report)
    report['event_coverage'] = summarize_documents(docs, decisions)
    report['gap_states'] = dict(Counter(g['status'] for p in pages for g in p['gaps']))
    report['ready_events'] = sum(e['type']=='event' and event_pairing_status(e)=='READY'
                                 for p in pages for e in p['entities'])
    return dict(documents=docs, report=report, decisions=decisions)
