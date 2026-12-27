"""Executable observable signatures; none asserts a true missing punch by itself."""
from collections import Counter,defaultdict

CATALOG={
 'REPLAY_LITERAL_ADDITIONS':('replay','raw added occurrences','FROZEN_PARSE_RECOVERABLE'),
 'REPLAY_LITERAL_REMOVALS':('replay','raw removed occurrences','UNRESOLVED_EXTRA_OR_WRONG_OCCURRENCE'),
 'REPLAY_EFFECTIVE_DELTA':('replay','effective literal additions/removals','EFFECTIVE_REPRESENTATION_LOSS'),
 'VISUAL_NO_TOKEN_INK':('visual','no_token_ink','OCR_NO_TOKEN_AT_PRINTED_OCCURRENCE'),
 'VISUAL_MULTI_GROUP_TOKEN':('visual','token_spans_multiple_visual_groups','UNRESOLVED_OCR_OR_PARSE'),
 'VISUAL_PARTIAL_OVERLAP':('visual','ambiguous_partial_token_overlap','UNRESOLVED_OCR_OR_PARSE'),
 'VISUAL_UNACCOUNTED_CLOCK':('visual','token_occurrence_not_accounted_for','FROZEN_PARSE_RECOVERABLE'),
 'VISUAL_LANE_TOKEN_UNVERIFIED':('visual','attendance_lane_token_semantics_unverified','UNRESOLVED_OCR_OR_PARSE'),
 'GEOMETRY_EXPECTED_PUNCH':('geometry','suspected_unrecognized_punch','UNRESOLVED_OCR_OR_PARSE'),
 'GEOMETRY_QUALIFIED_PUNCH':('geometry','qualified_punch_semantics_unverified','UNRESOLVED_OCR_OR_PARSE'),
 'CANONICAL_MISSING_ROW':('effective','missing_daily_row/suspected/ocr/parser missing row','UNRESOLVED_OCR_OR_PARSE'),
 'CANONICAL_LOW_CONFIDENCE':('effective','low_confidence_date_or_clock','UNRESOLVED_OCR_OR_PARSE'),
 'OBLIGATION_OPEN':('obligations','explicit OPEN only','UNRESOLVED_OCR_OR_PARSE'),
 'STRUCTURE_UNBOUND':('geometry/visual','HOLD_MISSING_LAYOUT/HOLD_NO_VERIFIED_DATED_ROWS/visual unbound','UNKNOWN_FRAME_OR_STRUCTURE'),
}
VISUAL={
 'no_token_ink':'VISUAL_NO_TOKEN_INK','token_spans_multiple_visual_groups':'VISUAL_MULTI_GROUP_TOKEN',
 'ambiguous_partial_token_overlap':'VISUAL_PARTIAL_OVERLAP','token_occurrence_not_accounted_for':'VISUAL_UNACCOUNTED_CLOCK',
 'attendance_lane_token_semantics_unverified':'VISUAL_LANE_TOKEN_UNVERIFIED',
}
GEOMETRY={'suspected_unrecognized_punch':'GEOMETRY_EXPECTED_PUNCH','qualified_punch_semantics_unverified':'GEOMETRY_QUALIFIED_PUNCH'}
ROW_REASONS={'missing_daily_row','suspected_missing_daily_row','ocr_missing_daily_row','parser_missing_daily_row'}


def definitions():
    return [dict(signature_id=k,producer=v[0],predicate=v[1],mechanism_hypothesis=v[2],
                 evidentiary_status='POTENTIAL_ONLY',hold_only=k=='STRUCTURE_UNBOUND')
            for k,v in CATALOG.items()]


def signatures(page,geo_status,geometry,visual,obligations,replay,*,visual_bound=False):
    """Generate page signatures solely from verified input evidence."""
    counts=Counter();evidence=defaultdict(list);holds=set()
    def add(key,ident,n=1,hold=False):
        if not n:return
        counts[key]+=n
        if ident is not None:evidence[key].append(str(ident))
        if hold:holds.add(key)
    if geo_status in ('HOLD_MISSING_LAYOUT','HOLD_NO_VERIFIED_DATED_ROWS'):
        add('STRUCTURE_UNBOUND',geo_status,hold=True)
    for gap in geometry:
        if gap['reason'] in GEOMETRY:
            add(GEOMETRY[gap['reason']],gap['gap_id'])
    if visual:
        if not visual_bound:
            add('STRUCTURE_UNBOUND','visual_unbound',hold=True)
        for c in visual.get('candidates',[]):
            if c['kind'] in VISUAL:
                add(VISUAL[c['kind']],c['id'],hold=not visual_bound)
    for g in page.get('gaps',[]):
        if g.get('status')!='OPEN':continue
        reason=g.get('reason') or g.get('kind')
        if reason in ROW_REASONS or g.get('kind') in ROW_REASONS:
            add('CANONICAL_MISSING_ROW',g.get('gap_id'))
        if reason=='low_confidence_date_or_clock':add('CANONICAL_LOW_CONFIDENCE',g.get('gap_id'))
    for o in (obligations or {}).get('obligations',[]):
        if o['status']=='OPEN':add('OBLIGATION_OPEN',o['id'])
    if replay:
        a,b=replay['parsed'],replay['effective']
        add('REPLAY_LITERAL_ADDITIONS',replay.get('receipt_sha'),a['added_occurrences'])
        add('REPLAY_LITERAL_REMOVALS',replay.get('receipt_sha'),a['removed_occurrences'])
        add('REPLAY_EFFECTIVE_DELTA',replay.get('receipt_sha'),b['added_occurrences']+b['removed_occurrences'])
    return [dict(signature_id=k,count=n,evidence_refs=evidence[k],
                 status='HOLD_UNBOUND' if k in holds else 'POTENTIAL_ONLY')
            for k,n in sorted(counts.items())]
