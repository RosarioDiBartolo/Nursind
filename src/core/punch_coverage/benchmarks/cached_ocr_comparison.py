"""Comparison-only correction for immutable pilot v1 RapidOCR model receipts.

The earlier consumer confused the configured engine name with the concrete
model provenance in the layout. Never modify/reseal the original plan, fresh
OCR receipts, or HOLD comparisons; no OCR dependency is invoked here.
"""
from collections import Counter
from contextlib import closing
from copy import deepcopy
from pathlib import Path
import logging
from time import monotonic

from core.pipeline.fingerprints import fingerprint, file_digest
from core.pipeline.progress import progress_operation, compact_progress
from core.punch_coverage.benchmarks.coverage_acceptance import sealed
from core.punch_coverage.benchmarks.full_ocr_pilot_plan import producer
from core.punch_coverage.benchmarks.full_ocr_pilot_cli import read, write, safe_output
from core.punch_coverage.benchmarks.full_ocr_pilot_trial import (
    load_bound, substitute, event_list,
)
from core.workspace.global_parser_replay import (
    ro, revision, need, parse_frozen, delta, unpack, code_watch,
)
from core.workspace.projection import build_document

SCHEMA = 'nursind.full_page_ocr_pilot.cached_comparison.v2'
logger = logging.getLogger(__name__)

# This comparator reads only the original sealed v1 pilot.
ORIGINAL_MODEL = 'PP-OCRv5-mobile-latin'


def validate_layout_receipt(plan, row, receipt, old_hold):
    """Match the exact original profile, request, layout and immutable HOLD."""
    sid = row['sample_id']
    need(row['preflight'] == 'BOUND' and receipt['plan_id'] == plan['id']
         and receipt['sample_id'] == sid and receipt['binding'] == row['binding'],
         'original_layout_binding_mismatch')
    need(old_hold['plan_id'] == plan['id'] and old_hold['sample_id'] == sid
         and old_hold['source_digest'] == row['source_digest']
         and old_hold['page_no'] == row['page_no']
         and old_hold['layout_revision'] == row['layout_revision']
         and old_hold['status'] == 'HOLD' and old_hold['phase'] == 'paired_parse'
         and old_hold['error_type'] == 'ValueError', 'original_hold_receipt_mismatch')
    options = plan['producer']['settings'][row['lot']]['options']
    need(options['engine'] == 'rapidocr' and options['fallback'] is False
         and options['gpu'] is False, 'original_requested_engine_mismatch')
    layout = receipt['layout']
    need(layout['page_no'] == row['page_no'] and layout.get('ocr_engine') == ORIGINAL_MODEL
         and not layout.get('ocr_fallback'), 'concrete_rapidocr_model_mismatch')
    profiles = list(receipt['profile'].values())
    need(len(profiles) == 1, 'profile_scope_mismatch')
    profile = profiles[0]
    need(profile['status'] == 'success' and profile['page_no'] == row['page_no']
         and profile['document_id'] == sid and bool(profile['calls'])
         and all(c['engine'] == 'rapidocr' for c in profile['calls']),
         'original_profile_engine_or_scope_mismatch')


def substitute_bound_model(payload, layout, page_no):
    """Reuse v1's substitution, but restore exact model-bearing layout/metadata.

    The alias is passed only to its incorrect engine-name guard, and neither
    alias-bearing output nor fingerprint reaches a parser or persisted receipt.
    """
    need(layout.get('ocr_engine') == ORIGINAL_MODEL and not layout.get('ocr_fallback'),
         'concrete_rapidocr_model_mismatch')
    adapted = substitute(payload, dict(layout, ocr_engine='rapidocr'), page_no)
    idx, = [i for i, p in enumerate(adapted['layout']['pages']) if p['page_no'] == page_no]
    adapted['layout']['pages'][idx] = deepcopy(layout)
    meta, = [p for p in adapted['extraction']['pages'] if p['page_no'] == page_no]
    meta['ocr_engine'] = layout['ocr_engine']
    need(fingerprint(adapted['layout']['pages'][idx]) == fingerprint(layout),
         'layout_provenance_changed')
    return adapted


def compare_pair(snapshot, row, layout, run):
    """Reproduce the v1 paired-parser protocol with corrected model adapter."""
    original = snapshot['original']
    old_payload = snapshot['payload']
    old_text = '\n'.join(l['text'] for p in old_payload['layout']['pages']
                         if p['page_no'] == row['page_no'] for l in p['lines'])
    reframe = len(old_payload['layout']['pages']) > 1 and (
        not old_text or old_payload['document']['full_text'].count(old_text) != 1)
    if reframe:
        old_payload = deepcopy(old_payload)
        old_payload['document']['full_text'] = '\n'.join(
            l['text'] for p in old_payload['layout']['pages'] for l in p['lines'])
    fresh_payload = substitute_bound_model(old_payload, layout, row['page_no'])

    def arm(payload):
        doc, input_sha = parse_frozen(snapshot['root'], row['doc_key'], original, payload, run)
        parsed, = [p for p in doc['pages'] if p['page_ref'] == row['ref']]
        info = dict(snapshot['manifest'], document_hashes={row['doc_key']: fingerprint(doc)})
        projection = build_document(row['lot'], doc, info, snapshot['sources'])
        details = {r[1]: unpack(r[2]) for r in projection['details']}
        return parsed, details[row['ref']], doc, details, input_sha

    pa, ea, da, deta, ia = arm(old_payload)
    pb, eb, db, detb, ib = arm(fresh_payload)
    spillover = []
    for before, after in zip(da['pages'], db['pages'], strict=True):
        need(before['page_ref'] == after['page_ref'], 'document_page_identity_changed')
        ref = before['page_ref']
        if ref != row['ref']:
            raw = delta(before, after)
            eff = delta(deta[ref]['page'], detb[ref]['page'])
            if any(raw[k] or eff[k] for k in ('added_occurrences', 'removed_occurrences', 'semantic_changed_ids')):
                spillover.append(dict(ref=ref, parsed=raw, effective=eff))
    protected = {e['id']: e for e in event_list(snapshot['old_effective']['page'])
                 if e['origin'] in ('ai', 'manual')}
    old_eff, new_eff = event_list(ea['page']), event_list(eb['page'])

    def protection(events):
        represented = {e['id']: e for e in events}
        return dict(missing=sorted(protected.keys() - represented.keys()),
                    changed=sorted(i for i in protected.keys() & represented.keys()
                                   if protected[i] != represented[i]))

    return dict(frozen_parser=dict(events=event_list(pa), effective=old_eff,
                                   coverage=ea['coverage'], input_sha=ia,
                                   protected=protection(old_eff)),
                fresh_parser=dict(events=event_list(pb), effective=new_eff,
                                  coverage=eb['coverage'], input_sha=ib,
                                  protected=protection(new_eff)),
                raw_delta=delta(pa, pb), effective_delta=delta(ea['page'], eb['page']),
                original_effective_events=event_list(snapshot['old_effective']['page']),
                frozen_layout_sha=row['layout_revision'], fresh_layout_sha=fingerprint(layout),
                source_rows_sha=snapshot['binding']['sources_sha'], other_page_changes=spillover,
                full_text_reframed_both_arms=reframe, published=False,
                model_provenance=layout['ocr_engine'])


def consumer_identity(plan, original_summary):
    return sealed(dict(schema=SCHEMA, original_plan_id=plan['id'],
                       original_summary_id=original_summary['id'],
                       original_producer=plan['producer'],
                       revision=plan['revision'], consumer_sha=file_digest(Path(__file__)),
                       correction='preserve exact RapidOCR MODEL provenance; no OCR',
                       new_ocr_calls=0))


def run_cached(workspace, pilot, out, max_new=None):
    out = safe_output(workspace, out)
    pilot = pilot.resolve()
    need(out != pilot and not out.is_relative_to(pilot) and
         not pilot.is_relative_to(out), 'require_distinct_comparison_output')
    plan, summary = read(pilot / 'plan.json'), read(pilot / 'summary.json')
    need(summary['plan_id'] == plan['id'] and summary['counts']['HOLD'] == len(plan['records'])
         and summary['counts']['new_ocr_pages'] == len(plan['records']), 'original_scope_mismatch')
    need(producer(workspace.parent, plan['records']) == plan['producer'],
         'original_producer_identity_mismatch')
    identity = consumer_identity(plan, summary)
    identity_path = out / 'identity.json'
    if identity_path.exists():
        need(read(identity_path) == identity, 'comparison_identity_changed')
    else:
        write(identity_path, {k: v for k, v in identity.items() if k != 'id'})
    watch = code_watch()
    counts, totals = Counter(), Counter()
    started = monotonic()
    with progress_operation('Cached OCR comparison v2 | parser only', total=len(plan['records'])) as op:
        for row in plan['records']:
            sid = row['sample_id']
            op.set_activity(sid + ' | verify immutable layout receipt and original HOLD')
            original_layout = read(pilot / 'layouts' / (sid + '.json'))
            original_hold = read(pilot / 'receipts' / (sid + '.json'))
            validate_layout_receipt(plan, row, original_layout, original_hold)
            path = out / 'receipts' / (sid + '.json')
            lineage = dict(comparison_id=identity['id'], sample_id=sid,
                           original_plan_id=plan['id'], original_ocr_receipt=original_layout['id'],
                           original_hold_receipt=original_hold['id'],
                           source_digest=row['source_digest'], page_no=row['page_no'],
                           layout_revision=row['layout_revision'])
            if path.exists():
                result = read(path)
                need(all(result[k] == v for k, v in lineage.items()), 'comparison_receipt_changed')
                counts['reused_comparisons'] += 1
            elif max_new is not None and counts['new_comparisons'] >= max_new:
                counts['pending'] += 1
                continue
            else:
                counts['new_comparisons'] += 1
                snapshot = load_bound(workspace, row, plan['revision'])
                need(snapshot['binding'] == row['binding'], 'input_binding_changed')
                need(code_watch(watch) == watch, 'parser_producer_changed')
                try:
                    op.set_activity(sid + ' | cached frozen/fresh parser replay and simulated source overlay')
                    with compact_progress():
                        pair = compare_pair(snapshot, row, original_layout['layout'], plan['parser_run'])
                except Exception as exc:
                    logger.warning('Cached comparison HOLD | %s | %s', sid, type(exc).__name__)
                    result = dict(lineage, status='HOLD', error_type=type(exc).__name__)
                else:
                    need(load_bound(workspace, row, plan['revision'])['binding'] == row['binding'],
                         'input_changed_during_comparison')
                    result = dict(lineage, status='COMPLETE', pair=pair)
                need(code_watch(watch) == watch and read(pilot / 'layouts' / (sid + '.json'))['id']
                     == original_layout['id'], 'producer_or_layout_changed_during_comparison')
                result = write(path, dict(result, publication='PROPOSAL_ONLY', new_ocr_calls=0))
            counts[result['status']] += 1
            if result['status'] == 'COMPLETE':
                pair = result['pair']
                for name in ('raw_delta', 'effective_delta'):
                    for key in ('added_occurrences', 'removed_occurrences'):
                        totals[name + '_' + key] += pair[name][key]
                    totals[name + '_semantic_changed_ids'] += len(pair[name]['semantic_changed_ids'])
                totals['pages_with_other_page_changes'] += bool(pair['other_page_changes'])
                for arm in ('frozen_parser', 'fresh_parser'):
                    for field in ('missing', 'changed'):
                        totals[arm + '_pages_' + field + '_protected'] += bool(pair[arm]['protected'][field])
            op.advance()
        with closing(ro(workspace)) as db:
            need(revision(db) == plan['revision'], 'workspace_revision_changed')
        need(producer(workspace.parent, plan['records']) == plan['producer'],
             'original_producer_changed')
        status = 'COMPLETE' if counts['COMPLETE'] == len(plan['records']) else 'PARTIAL'
        result = dict(schema=SCHEMA, comparison_id=identity['id'], original_plan_id=plan['id'],
                      status=status, counts=dict(counts), deltas=dict(totals), new_ocr_calls=0,
                      expected=len(plan['records']), elapsed_seconds=round(monotonic()-started, 2),
                      gold_evaluation='NOT_RUN', publication='PROPOSAL_ONLY')
        # Versioned summaries preserve every batch result even when resumed.
        result = write(out / 'summaries' / (fingerprint(result) + '.json'), result)
        op.finish(status='success' if status == 'COMPLETE' else 'partial', details=str(dict(counts)))
    return result
