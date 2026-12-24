"""Read-only interpretation of the existing page_selection projection.

This does not change delivery_gaps.POLICY or composition/projection identity.
A diagnostic gap is not necessarily a delivery obligation.
"""
STATES=frozenset({'READY','NEEDS_REVIEW','BLOCKED','EXCLUDED','CLOSED_WITH_LIMITATIONS','NOT_EVALUATED'})


def delivery_state(row, stage='effective'):
    if stage!='effective' or 'delivery_gap' not in row:
        return 'NOT_EVALUATED'
    state=row.get('state')
    if state=='BLOCKED' or row.get('delivery_counts',{}).get('source_mismatch') or row.get('delivery_counts',{}).get('extraction_error'):
        return 'BLOCKED'
    if row['delivery_gap']:
        return 'NEEDS_REVIEW'
    if state in ('EXCLUDED','CLOSED_WITH_LIMITATIONS'):
        return state
    return 'READY' if state in ('READY','REVIEW_REQUIRED') else 'NOT_EVALUATED'


def describe_delivery(row, stage='effective'):
    state=delivery_state(row,stage)
    reason={'NOT_EVALUATED':'not_evaluated','BLOCKED':'technical_block','NEEDS_REVIEW':'operational_gap',
            'EXCLUDED':'not_attendance','CLOSED_WITH_LIMITATIONS':'accepted_limitation',
            'READY':'diagnostic_residual' if row.get('state')=='REVIEW_REQUIRED' else 'no_operational_gap'}[state]
    return dict(delivery_state=state,delivery_reason=reason)


def sql_state(payload='q.payload',stage='q.stage'):
    # Same precedence as delivery_state, expressed over the stored authoritative
    # selection; never evaluate the diagnostic gap list as a delivery policy.
    return f"""CASE WHEN {stage}!='effective' OR json_type({payload},'$.delivery_gap') IS NULL THEN 'NOT_EVALUATED'
        WHEN json_extract({payload},'$.state')='BLOCKED' OR coalesce(json_extract({payload},'$.delivery_counts.source_mismatch'),0)>0 OR coalesce(json_extract({payload},'$.delivery_counts.extraction_error'),0)>0 THEN 'BLOCKED'
        WHEN json_extract({payload},'$.delivery_gap') THEN 'NEEDS_REVIEW'
        WHEN json_extract({payload},'$.state') IN ('EXCLUDED','CLOSED_WITH_LIMITATIONS') THEN json_extract({payload},'$.state')
        WHEN json_extract({payload},'$.state') IN ('READY','REVIEW_REQUIRED') THEN 'READY' ELSE 'NOT_EVALUATED' END"""
