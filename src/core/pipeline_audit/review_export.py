"""Conservative documentary observation export; no source staging or activation."""
from core.integration.ai_review_materialization import validate_review
from core.integration.service import canonical_views
from core.punch_coverage.benchmarks.coverage_acceptance import box_ok
from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.benchmarks.metrics import event_key


def review_proposal(record,inputs,db):
    """Offer full-page schema only where no existing event/review can be duplicated.

    Mixed pages still get documentary evidence in the manifest, not an unsafe
    partial observation payload disguised as a complete review.
    """
    s,g,b=record['selection'],record['gold'],record['baseline']
    base=dict(case_key=record['case_key'],dataset_id=record['dataset_id'],gold_id=record['gold_id'],
              lot=s['lot'],ref=s['ref'],source_digest=s['source_digest'],page_no=s['page_no'],
              layout_revision=s['layout_revision'],label_status=g['label_status'] if g else 'unknown',
              proposal_only=True)
    if not g or g['label_status'] not in ('complete_readable','nonattendance_confirmed'):
        return dict(base,status='HOLD_INCOMPLETE_OR_UNCERTAIN_LABEL')
    base['complete_reference']=True
    if b['status']!='FROZEN' or inputs['source_status']!='VERIFIED':
        return dict(base,status='HOLD_SOURCE_OR_BASELINE_UNBOUND')
    stages=b['stages'];events=g['events']
    base['independently_reviewed_events']=len(events)
    from core.punch_coverage.benchmarks.metrics import score_case
    score=score_case(g,dict(sample_id=s['sample_id'],source_digest=s['source_digest'],
        layout_revision=s['layout_revision'],events=stages['effective']['events'],
        functional_state=stages['effective']['functional_state']))
    base.update(confirmed_missing=score['missing'],confirmed_extra=score['confirmed_extra'])
    existing=db.execute('select count(*) from sources where lot=? and ref=?',(s['lot'],s['ref'])).fetchone()[0]
    if existing:return dict(base,status='HOLD_EXISTING_REVIEW_OR_INTEGRATION',existing_source_rows=existing)
    if not score['missing'] and not score['confirmed_extra']:return dict(base,status='ALREADY_REPRESENTED')
    if score['confirmed_extra']:return dict(base,status='HOLD_CONFLICTING_EXISTING_OCCURRENCE')
    if (stages['effective']['events'] or stages['parsed']['events'] or
        stages['parsed']['unresolved_events'] or stages['effective']['unresolved_events']):
        return dict(base,status='HOLD_MIXED_EXISTING_OCCURRENCES_NEED_DEDUP_SIMULATION')
    if stages['effective']['functional_state']!='REVIEW_REQUIRED':
        return dict(base,status='HOLD_REVIEW_AUTHORIZATION_REQUIRED')
    if not inputs['identity'].get('frame_verified'):
        return dict(base,status='HOLD_UNBOUND_LAYOUT_FRAME')
    if g.get('printed_midnight_markers'):
        return dict(base,status='HOLD_BOUNDARY_MARKERS_REQUIRE_SEPARATE_ADJUDICATION')
    if (not events or not all(box_ok(e.get('bbox')) for e in events) or
        len({tuple(e['bbox']) for e in events})!=len(events)):
        return dict(base,status='HOLD_AMBIGUOUS_OR_UNLOCALIZED_OCCURRENCES')
    view=canonical_views([{'pages':[inputs['parsed']]}])[s['ref']]
    observations=[dict(type='event',date=e['date'],time=e['time'],direction=e['direction'],
                       bbox=e['bbox']) for e in events]
    source=dict(type='ai',agent='astra-independent-visual-audit',run_id=record['gold_id'])
    p=dict(page_ref=s['ref'],revision=view['revision'],source_digest=s['source_digest'],status='ok',
           observations=observations,metadata=dict(audit_gold_id=record['gold_id'],
               audit_dataset_id=record['dataset_id'],audit_annotation_sha256=g.get('annotation_sha256'),
               audit_render_receipt_id=g.get('render_receipt_id'),audit_detail_sha256=inputs['detail_sha']))
    payload=dict(schema='nursind.observations.v2',source=source,pages=[p])
    try:entries=validate_review(payload,{s['ref']:view})
    except (ValueError,TypeError,KeyError):
        return dict(base,status='HOLD_OBSERVATION_CONTRACT_VALIDATION')
    need_entries=len(events)+1
    if len(entries)!=need_entries:return dict(base,status='HOLD_OBSERVATION_COUNT_MISMATCH')
    return dict(base,status='SCHEMA_VALID_PROPOSAL_AUTHORIZATION_REQUIRED',
                page_revision=view['revision'],observation_payload=payload,
                proposal_sha=fingerprint(payload),validated_observations=need_entries,
                publication='none')
