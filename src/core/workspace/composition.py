"""Pure composition of source records; the same merge rules as existing publications."""
from collections import Counter, defaultdict
from pathlib import Path
from copy import deepcopy
from dataclasses import asdict, dataclass

from core.integration.ai_review_materialization import merge_ai_sources
from core.integration.revision_engine import apply_revisions, revision_sources

DOCUMENTARY_DATE = 'nursind.review_documentary_date.v1'
from core.integration.service import canonical_views
from core.semantic.ai_quality import reassess
from core.workspace.period_recovery import derive_row_recovery
from core.semantic.merge import merge_documents, _quality_report, MERGE_ALGORITHM
from core.semantic.quality_report import snapshot, final_report
from core.semantic.ai_quality import POLICY as GAP_POLICY
from core.semantic.diagnostics import diagnostics_report
from core.integration.ai_review_state import ALGORITHM
from core.pipeline.fingerprints import fingerprint, code_digest
from core.workspace.period_recovery import derive_period_recovery
from core.workspace.calendar_recovery import recover_calendar, STRATEGY as CALENDAR_STRATEGY
from core.workspace.manual_evidence import OBSERVATION, GAP, ROW, apply_observations, apply_confirmations, apply_row_dates, apply_clock_candidate_resolutions
from core.workspace.missing_row_evidence import CANDIDATE, RESOLUTION, replay_missing_rows, finalize_missing_rows
from core.workspace.parser_gap_proofs import FIELD as PARSER_GAP_PROOFS, apply_parser_gap_packets, manifest_packet_id, strip_packets

POLICY = fingerprint([MERGE_ALGORITHM, ALGORITHM, GAP_POLICY,
                      code_digest([Path(__file__),Path(__file__).with_name('period_recovery.py'),
                                   Path(__file__).with_name('calendar_recovery.py'),
                                   Path(__file__).with_name('manual_evidence.py'),
                                   Path(__file__).with_name('documentary_additions.py'),
                                   Path(__file__).with_name('documentary_split.py'),
                                   Path(__file__).with_name('parser_gap_proofs.py'),
                                   Path(__file__).with_name('missing_row_evidence.py'),
                                   Path(__file__).with_name('missing_row_detection.py'),
                                   Path(__file__).with_name('period_diagnostics.py'),
                                   Path(__file__).parent.parent/'events/extraction/attendance_period.py',
                                   Path(__file__).parent.parent/'semantic/page_classification.py'])])
from core.semantic.manual_gap_review import apply_page
from core.semantic.page_classification import is_classification, apply_classification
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


def describe_profile(profile):
    """Ordered replay stages and effective configuration for audit and delivery."""
    values = asdict(profile)
    values['disabled_sources'] = sorted(set(profile.disabled_sources))
    return dict(policy=POLICY, parameters=values, strategies=[
        dict(name='period_and_row_recovery', enabled=profile.period_recovery, version=POLICY),
        dict(name='history_merge', enabled=True, version=MERGE_ALGORITHM),
        dict(name='documentary_calendar', enabled=profile.period_recovery, version=CALENDAR_STRATEGY),
        dict(name='direct_ai', enabled=profile.ai, version=ALGORITHM),
        dict(name='manual_replay', enabled=profile.manual, version=POLICY),
        dict(name='page_review', enabled=True, version=GAP_POLICY),
    ])


def enabled_sources(sources, profile):
    for row in sources:
        if not row['active'] or row['id'] in profile.disabled_sources:
            continue
        kind, origin = row['kind'], row['origin']
        if origin == 'manual' and not profile.manual:
            continue
        if kind == 'history' and origin == 'ai' and not profile.historical_ai:
            continue
        if kind != 'ai' or profile.ai:
            yield row


def _apply_documentary_date(page, item, packets):
    # Only the dated event is patched. The original, anchored evidence stays immutable.
    from core.integration.revision_values import event_attributes, validate_changes
    from core.semantic.page_state import functional_state

    ref = page['page_ref']
    view = page['integration_context']
    target, = [e for e in page['entities'] if e['id'] == item['target_id'] and not e.get('excluded')]
    packet, = [p for p in packets if p['digest'] == item['documentary_packet']]
    changes = validate_changes(item['changes'])
    prior = event_attributes(target)
    if (item['action'] != 'UPDATE' or item['source_origin'] != 'ai_integration'
            or not item.get('review_source_id') or set(changes) != {'date'} or not changes['date']
            or changes['date'][:7] != prior['date'][:7] or changes['date'] == prior['date']
            or target['provenance'] != dict(origin='documentary_verified', integration_id=packet['digest'])
            or packet['events'].count(target['documentary_evidence']) != 1
            or prior['time'] in {'00:00', '24:00'} or item['expected_entity'] != fingerprint(target)):
        raise ValueError('Documentary correction binding changed')
    revisions = revision_sources({ref: view}, [item])
    result, applied = apply_revisions(page, revisions, [], view)
    if len(applied) != 1 or applied[0]['status'] != 'active':
        raise ValueError('Documentary correction could not be replayed')
    result['entity_revisions'] = page.get('entity_revisions', []) + applied
    result['quality']['functional_state'] = functional_state(result)
    return result, applied[0]


def compose(documents, parsed, sources, profile=Profile(), *, build_report=True):
    """No database or filesystem access; output is disposable."""
    history, ai, reviews, corrections = [], {}, {}, []
    from core.workspace.documentary_additions import OPERATION as DOCUMENTARY, apply_additions
    from core.workspace.documentary_split import SPLIT, replay_split
    documentary = defaultdict(list)
    late_dates = {}
    sources = list(sources)
    splits = {s['ref'] for s in sources if s['active'] and s['kind'] == 'history'
              and s['payload'].get('schema') == SPLIT}
    split_rows = {ref: [s for s in sources if s['ref'] == ref] for ref in splits}
    sources = list(enabled_sources(sources, profile))
    for row in sources:
        kind, value = row['kind'], row['payload']
        if kind == 'history' and value.get('operation') == DOCUMENTARY:
            documentary[row['ref']].append(value)
        elif kind == 'history' and value.get('schema') == DOCUMENTARY_DATE:
            ref = row['ref']
            if (ref in late_dates or ref in splits or ref != value['page_ref'] or row['origin'] != 'ai'
                    or row['id'] != fingerprint([row['lot'], ref, 'history', value])):
                raise ValueError('Invalid documentary date source')
            late_dates[ref] = value
        elif kind == 'history' and value.get('workspace_after_ai'):
            corrections.append(value)
        elif kind == 'history':
            history.append(value)
        elif kind == 'ai':
            key = fingerprint(value['source'])
            if key not in ai:
                ai[key] = dict(schema=value['schema'],source=value['source'],pages=[])
            ai[key]['pages'].extend(value['pages'])
        elif kind == 'review':
            reviews[row['ref']] = value
    if profile.period_recovery:
        history += derive_period_recovery(documents,history)
        history += derive_row_recovery(documents,history)
    baseline = snapshot(p for doc in documents for p in doc['pages']) if build_report else None
    docs, report, _, _, _ = merge_documents(deepcopy(documents), history, parsed=parsed,
                                          baseline=baseline,defer_diagnostics=True,defer_report=not build_report)
    if profile.period_recovery:
        integrated = {row['ref'] for row in sources if row['payload'].get('operation') not in (CANDIDATE,RESOLUTION,DOCUMENTARY)}
        docs = [dict(doc, pages=[p if p['page_ref'] in integrated else recover_calendar(p)
                                for p in doc['pages']]) for doc in docs]
    decisions = []
    if ai:
        docs, ai_report = merge_ai_sources(docs, list(ai.values()), adjacent_recovery=profile.adjacent_recovery)
        decisions = ai_report['decisions']
        report['ai_review'] = ai_report
    # Manual revisions refer to the composed entity, including AI-created IDs.
    # Replay them after AI, never mutate an observation or source record.
    if corrections:
        views=canonical_views(documents)
        originals={p['page_ref']:p for d in documents for p in d['pages']}
        by_page=defaultdict(list)
        evidence=defaultdict(list)
        for item in corrections:
            if item.get('operation') in (OBSERVATION,GAP,ROW,CANDIDATE,RESOLUTION):evidence[item['page_ref']].append(item)
        for item in revision_sources(views,corrections):
            by_page[item['page_ref']].append(item)
        decisions_by_page=defaultdict(list)
        for d in decisions:
            decisions_by_page[d['page_ref']].append(d)
        for doc in docs:
            for index,page in enumerate(doc['pages']):
                ref=page['page_ref']
                if ref not in by_page and ref not in evidence:
                    continue
                prior=page.get('entity_revisions',[])
                missing_rows=replay_missing_rows(page,[i for i in evidence[ref] if i['operation'] in (CANDIDATE,RESOLUTION)],originals[ref])
                observed=apply_observations(page,[i for i in evidence[ref] if i['operation']==OBSERVATION],decisions_by_page[ref],views[ref])
                row_dates,row_changed=apply_row_dates(page,[i for i in evidence[ref] if i['operation']==ROW],views[ref])
                page, applied=apply_revisions(page,by_page[ref],[],views[ref])
                page['entity_revisions']=prior+missing_rows+observed+row_dates+applied
                doc['pages'][index]=page
                report.setdefault('workspace_revisions',[]).extend(missing_rows+observed+row_dates+applied)
                changed={r['effective_entity_id']:r for r in applied if r['status']=='active' and
                         r.get('effective_entity_id') and (r['action']=='DELETE' or {'date','time','direction'} & r.get('changes',{}).keys())}
                # Keep original readings; explicitly record human dispositions.
                page['manual_ai_overrides']={str(d['input_index']):changed[d['entity_id']]['revision_id']
                    for d in decisions_by_page[ref] if d.get('entity_id') in changed and d.get('input_index') is not None}
                page['manual_ai_overrides'].update({str(d['input_index']):row_changed[d['entity_id']]
                    for d in decisions_by_page[ref] if d.get('entity_id') in row_changed and d.get('input_index') is not None})
                reassess(page,decisions_by_page[ref])
                attached=[{**i,**i['gap_confirmation'],'operation':GAP,'from_correction':True,
                           'parent_revision':i['revision_id'],'revision_id':fingerprint([i['revision_id'],'gap-confirmation'])}
                          for i in observed+row_dates+applied if i['status']=='active' and i.get('gap_confirmation')]
                confirmed=apply_confirmations(page,[i for i in evidence[ref] if i['operation']==GAP]+attached)
                page['entity_revisions'].extend(confirmed)
                report['workspace_revisions'].extend(confirmed)
                apply_clock_candidate_resolutions(page,applied)
                finalize_missing_rows(page)
                from core.semantic.page_state import refresh_state
                refresh_state(page,decisions=decisions_by_page[ref])
                page['page_record']['events_extracted']=sum(e['type']=='event' and not e.get('excluded') for e in page['entities'])
    def finalize(page):
        review=reviews.get(page['page_ref'])
        page = apply_classification(page,review) if is_classification(review) else apply_page(page,review)
        packets=page['integration_context'].get(PARSER_GAP_PROOFS)
        expected=manifest_packet_id(parsed,page['page_ref'])
        if packets or expected:
            if (not expected or not isinstance(packets,list) or len(packets)!=1
                    or not isinstance(packets[0],dict) or packets[0].get('packet_id')!=expected):
                page=strip_packets(page)
                if packets:page['integration_context'][PARSER_GAP_PROOFS]=deepcopy(packets)
                receipts=[{'status':'HOLD_UNADMITTED_OR_MISSING_PACKET','packet_id':expected}]
            else:
                page, receipts = apply_parser_gap_packets(page, packets)
            page['parser_gap_proof_replay']=receipts
        ref = page['page_ref']
        items = documentary.get(ref, [])
        if ref in splits and any(v.get('schema') == SPLIT for v in items):
            if len(split_rows[ref]) != 2 or len(items) != 2:
                raise ValueError('documentary_split_source_scope')
            return replay_split(page, split_rows[ref])
        page = apply_additions(page, items)
        if ref in late_dates:
            page, entry = _apply_documentary_date(page, late_dates[ref], items)
            report.setdefault('workspace_revisions', []).append(entry)
        return page
    docs = [dict(doc, pages=[finalize(p) for p in doc['pages']]) for doc in docs]
    pages = [p for d in docs for p in d['pages']]
    for doc in docs:
        validate_document(doc)
    if not build_report:
        # Preserve the same structural invariants checked by final_report,
        # without collecting the full diagnostic and provenance report.
        original={p['page_ref']:{g['gap_id'] for g in p['gaps']} for d in documents for p in d['pages']}
        final={p['page_ref']:{g['gap_id'] for g in p['gaps']} for p in pages}
        if original.keys()!=final.keys() or any(not gaps<=final[ref] for ref,gaps in original.items()):
            raise ValueError('Canonical page or parser gap lost during composition')
    if build_report:
        report.update(_quality_report(pages))
        report.update(final_report(pages, baseline))
        report['diagnostics'] = diagnostics_report(pages,report)
        report['event_coverage'] = summarize_documents(docs, decisions)
    report['gap_states'] = dict(Counter(g['status'] for p in pages for g in p['gaps']))
    report['ready_events'] = sum(e['type']=='event' and event_pairing_status(e)=='READY'
                                 for p in pages for e in p['entities'])
    return dict(documents=docs, report=report, decisions=decisions)
