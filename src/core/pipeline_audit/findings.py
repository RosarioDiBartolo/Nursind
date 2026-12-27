"""Independent literal scoring and conservative primary finding attribution."""
from collections import Counter,defaultdict
from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.benchmarks.metrics import score_case,event_key
from core.punch_coverage.benchmarks.coverage_acceptance import box_ok
from core.workspace.orientation_binding import inverse

SCHEMA='nursind.pipeline_audit.findings.v1'


def literals(events):
    return Counter(event_key(e) for e in events)


def intersections(a,b):
    return max(0,min(a[2],b[2])-max(a[0],b[0]))*max(0,min(a[3],b[3])-max(a[1],b[1]))


def source_word_boxes(page,identity):
    """Use only the already verified right-angle source-frame mapping."""
    if not identity.get('frame_verified'):return None
    layout=(page.get('integration_context') or {}).get('spatial_context') or {}
    w,h=identity['width'],identity['height'];result=[]
    for token in layout.get('words',[]):
        try:b=[token[k]/(w if i%2==0 else h) for i,k in enumerate(('x0','y0','x1','y1'))]
        except (KeyError,TypeError,ZeroDivisionError):return None
        if not box_ok(b):return None
        result.append((inverse(b,identity['rotation_ccw']),token.get('word_index')))
    return result


def make_finding(sel,primary,key,index,flags,evidence,confidence='CONFIRMED_DIFFERENCE'):
    fid=fingerprint([SCHEMA,sel['lot'],sel['ref'],sel['source_digest'],sel['layout_revision'],primary,key,index])
    return dict(finding_id=fid,primary=primary,occurrence=dict(date=key[0],time=key[1],direction=key[2],
                ordinal=index),confidence=confidence,flags=flags,evidence=evidence)


def score(gold,sel,events,state):
    return score_case(gold,dict(sample_id=sel['sample_id'],source_digest=sel['source_digest'],
        layout_revision=sel['layout_revision'],events=events,functional_state=state))


def audit_gold(record,page,identity,replay,source_status):
    """One primary mechanism per occurrence; consequences stay orthogonal."""
    sel,gold,b=record['selection'],record['gold'],record['baseline']
    if not gold or b['status']!='FROZEN':
        return dict(label_status='unknown',status='UNKNOWN',findings=[],metrics={})
    stages=b['stages'];raw,eff=stages['parsed']['events'],stages['effective']['events']
    metrics=dict(parsed=score(gold,sel,raw,stages['parsed']['functional_state']),
                 effective=score(gold,sel,eff,stages['effective']['functional_state']))
    if replay:
        metrics.update(replay_parsed=score(gold,sel,replay['parsed_events'],replay['parsed']['state_after']),
                       replay_effective=score(gold,sel,replay['effective_events'],replay['effective']['state_after']))
    actual_raw,actual_eff=literals(raw),literals(eff)
    new_raw=literals(replay['parsed_events']) if replay else Counter()
    new_eff=literals(replay['effective_events']) if replay else Counter()
    expected=literals(gold['events'])
    markers=literals(gold.get('printed_midnight_markers',[]))
    word_boxes=source_word_boxes(page,identity)
    groups=defaultdict(list)
    for event in gold['events']:groups[event_key(event)].append(event)
    findings=[]
    for key,n in expected.items():
        raw_n=min(n,actual_raw[key]);eff_n=min(n,actual_eff[key])
        # Multiset evidence cannot choose which equal-valued physical event is missing
        # when only some copies are represented. Do not assign arbitrary gold boxes.
        boxes=Counter(tuple(e['bbox']) for e in groups[key] if box_ok(e.get('bbox')))
        for index in range(min(raw_n,eff_n),n):
            missing_raw=index>=raw_n;missing_eff=index>=eff_n
            if not (missing_raw or missing_eff):continue
            ev=groups[key][index];bbox=ev.get('bbox')
            attributable=box_ok(bbox) and boxes[tuple(bbox)]==1 and (
                n==1 or (raw_n in (0,n) and eff_n in (0,n)))
            matched=[] if word_boxes is not None else None
            if attributable and word_boxes is not None:
                matched=[i for box,i in word_boxes if intersections(bbox,box)>0]
            flags=dict(missing_parsed=missing_raw,missing_effective=missing_eff,
                       represented_effective_despite_parse_omission=missing_raw and not missing_eff,
                       replay_parsed_represents=(index<new_raw[key]) if replay else None,
                       replay_effective_represents=(index<new_eff[key]) if replay else None)
            evidence=dict(gold_id=record['gold_id'],label_status=gold['label_status'],
                          source_status=source_status,physical_bbox=bbox if attributable else None,
                          bbox_attribution='UNIQUE' if attributable else 'AMBIGUOUS_OR_UNAVAILABLE',
                          word_indices_intersecting=matched if attributable else None,
                          frame_verified=identity.get('frame_verified',False),
                          replay_receipt_sha=replay.get('receipt_sha') if replay else None)
            if source_status!='VERIFIED':
                primary='SOURCE_PROOF_UNAVAILABLE';confidence='HOLD_HISTORICAL_DIFFERENCE'
            elif missing_eff and not missing_raw:
                primary='EFFECTIVE_REPRESENTATION_LOSS';confidence='CONFIRMED_MECHANISM'
            elif missing_raw and replay and index<new_raw[key]:
                primary='FROZEN_PARSE_RECOVERABLE';confidence='CONFIRMED_MECHANISM'
            elif missing_raw and attributable and word_boxes is not None and not matched:
                primary='OCR_NO_TOKEN_AT_PRINTED_OCCURRENCE';confidence='CONFIRMED_MECHANISM'
            else:
                primary='UNRESOLVED_OCR_OR_PARSE';confidence='CONFIRMED_DIFFERENCE'
            findings.append(make_finding(sel,primary,key,index,flags,evidence,confidence))
    # Extras are only proven against fully readable/verified nonattendance labels.
    if gold['label_status'] in ('complete_readable','nonattendance_confirmed'):
        extra_raw=(actual_raw-expected)-markers;extra_eff=(actual_eff-expected)-markers
        for key in extra_raw.keys()|extra_eff.keys():
            for ix in range(max(extra_raw[key],extra_eff[key])):
                findings.append(make_finding(sel,'UNRESOLVED_EXTRA_OR_WRONG_OCCURRENCE',key,ix,
                    dict(extra_parsed=ix<extra_raw[key],extra_effective=ix<extra_eff[key]),
                    dict(gold_id=record['gold_id'],source_status=source_status,
                         replay_receipt_sha=replay.get('receipt_sha') if replay else None),
                    'CONFIRMED_DIFFERENCE' if source_status=='VERIFIED' else 'HOLD_HISTORICAL_DIFFERENCE'))
    return dict(status='SCORED' if source_status=='VERIFIED' else 'HOLD',
                label_status=gold['label_status'],metrics=metrics,findings=findings)
