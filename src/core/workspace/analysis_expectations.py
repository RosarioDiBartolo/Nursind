"""Read-only, source-bound expectation/search trace over an already extracted page.

Geometry hypotheses are diagnostic. Token absence is never image/physical absence.
This producer does not invoke OCR, parse, compose or publish.
"""
from collections import defaultdict
from copy import deepcopy
from math import isfinite
from statistics import median

from core.documents import ocr_recovery_policy
from core.pipeline.fingerprints import fingerprint
from core.semantic.anchors import item_box, normalize_box
from core.semantic.ocr_gaps import ocr_issues
from core.tools import expected_punch_region as geometry_detector
from core.tools.expected_punch_effective_filter import Coverage
from core.workspace.missing_row_detection import detect_missing_rows, recover_candidate

SCHEMA = 'nursind.analysis_expectations.v1'
SPACE = 'upright_layout_normalized_top_left'


def _box(raw, geom):
    result = normalize_box(raw, geom)
    return list(result) if result else None


def _union(boxes):
    boxes = [b for b in boxes if b]
    return [min(b[0] for b in boxes), min(b[1] for b in boxes),
            max(b[2] for b in boxes), max(b[3] for b in boxes)] if boxes else None


def _normalized_box(raw):
    return (_box(raw, dict(width=1, height=1)) if raw else None)


def _center(b):
    return ((b[0]+b[2])/2, (b[1]+b[3])/2)


def _inside(box, region):
    if not box or not region:
        return False
    x, y = _center(box)
    return region[0] <= x <= region[2] and region[1] <= y <= region[3]


def _ids(record):
    ids = list(record.get('word_indices') or [])
    idx = record.get('page_word_index')
    if idx is not None and idx not in ids:
        ids.append(idx)
    return list(dict.fromkeys(i for i in ids if type(i) is int))


def _linked(anchor, rev):
    return anchor if (isinstance(anchor, dict) and anchor.get('layout_revision') == rev) else {}


def _known_confidence(value):
    return type(value) in (float, int) and isfinite(value) and 0 <= value <= 100


def _ocr_summary(words):
    scores = [w['confidence'] for w in words if _known_confidence(w.get('confidence'))]
    return dict(word_count=len(words), known_count=len(scores), unknown_count=len(words)-len(scores),
                minimum=min(scores) if scores else None, median=median(scores) if scores else None,
                low_count=sum(v < ocr_recovery_policy.LOW_CONFIDENCE for v in scores),
                threshold=ocr_recovery_policy.LOW_CONFIDENCE, scale='0..100')


def _entity_summary(e, rev):
    a = _linked(e.get('anchor'), rev)
    return dict(entity_id=e['id'], type=e['type'], parent_id=e.get('parent_id'),
                word_indices=_ids(a), line_ids=list(a.get('line_ids') or []),
                bbox=_union(_normalized_box(b) for b in a.get('boxes', [])),
                origin=(e.get('provenance') or {}).get('origin'))


def _descriptor(parsed, effective, checkpoint_sha256):
    geom = parsed.get('geometry') or {}
    ctx = parsed.get('integration_context') or {}
    source = ctx.get('page') or {}
    identity = dict(page_ref=parsed.get('page_ref'), source_digest=source.get('source_digest'),
                    layout_revision=geom.get('layout_revision'), parsed_sha256=fingerprint(parsed),
                    effective_sha256=fingerprint(effective), checkpoint_sha256=checkpoint_sha256)
    return dict(schema=SCHEMA, status='HOLD_UNBOUND_LAYOUT', identity=identity,
                coordinate_space=SPACE, geometry={k: geom.get(k) for k in ('width','height','rotation_ccw','coordinate_space')},
                confidence=dict(ocr=None, semantic=dict(status='UNBOUND'), coverage=dict(status='NOT_MEASURED', confidence=None)),
                hypotheses=dict(rows=[], columns=[], period=[]), searches=[], candidates=[], gaps=[], observed_tokens=[],
                stop_reasons=[], mutation=False)


def _search_id(identity, kind, key):
    return fingerprint([identity['source_digest'], identity['layout_revision'], kind, key])


def _trace_search(report, *, kind, key, line_id=None, day=None, row_id=None, lane_id=None,
                  expected_bbox=None, search_bbox=None, observed_bbox=None, recovery_bbox=None,
                  words=(), events=(), gaps=(), candidates=(), token_trace=(), status, reason,
                  axis=None, tolerance=None, strategies=(), excluded_word_indices=(), ocr_confidence=None, recovery_bboxes=(), semantic_status='UNDETERMINED'):
    result = dict(search_id=_search_id(report['identity'], kind, key), kind=kind, line_id=line_id,
                  expected_date=day, row_id=row_id, lane_id=lane_id,
                  coordinate_space=SPACE, expected_bbox=expected_bbox, search_bbox=search_bbox,
                  observed_bbox=observed_bbox, recovery_bbox=recovery_bbox,recovery_bboxes=list(recovery_bboxes),
                  word_indices=list(words), event_ids=list(events), gap_ids=list(gaps), candidate_ids=list(candidates),
                  token_trace=list(token_trace), excluded_word_indices=list(excluded_word_indices), status=status, reason=reason,
                  axis=axis, tolerance=tolerance, proposed_strategies=list(strategies),
                  confidence=dict(ocr=ocr_confidence,semantic=semantic_status, coverage='NOT_MEASURED'))
    report['searches'].append(result)
    return result


def _role(word, date_words, parser_words, effective_words, candidates_by_word, policy, issues, excluded_by_scope=False):
    idx=word['word_index']
    if idx in date_words:
        role, reason='DATE_EVIDENCE','linked_existing_row_date'
    elif idx in effective_words:
        role, reason='EFFECTIVE_EVENT_ANCHOR','linked_current_effective_event'
    elif idx in parser_words:
        role, reason='PARSED_EVENT_ANCHOR','linked_original_parser_event'
    elif any(c!=policy.get(idx,{}).get('candidate_id') for c in candidates_by_word.get(idx,[])):
        role, reason='GEOMETRY_CANDIDATE','existing_expected_punch_detector_emitted'
    elif geometry_detector.ABSENCE.fullmatch(str(word.get('text','')).strip()):
        role, reason='ABSENCE_LABEL','existing_detector_absence_pattern'
    elif geometry_detector.GRID.fullmatch(str(word.get('text','')).strip()):
        role, reason='GRID_MARK','existing_detector_grid_pattern'
    elif idx in policy or idx in issues:
        role, reason='OCR_QUALITY_CANDIDATE','existing_ocr_policy_or_issue'
    else:
        role, reason='UNCLASSIFIED_TOKEN','not_emitted_by_existing_expected_punch_detector'
    return dict(word_index=idx, line_id=word.get('line_id'), text=word.get('text'),
                bbox=word.get('_normalized_bbox'), confidence=word.get('confidence'), role=role,
                reason='outside_search_scope' if excluded_by_scope else reason,
                included_in_search=not excluded_by_scope,
                ocr_policy={k:policy[idx][k] for k in ('reason','candidate_scope','priority')} if idx in policy else None, ocr_issues=issues.get(idx, []),
                candidate_ids=candidates_by_word.get(idx,[]),
                parsed_event_ids=parser_words.get(idx,[]), effective_event_ids=effective_words.get(idx,[]))


def _evaluate_page(parsed_page, effective_page, *, layout=None, checkpoint_sha256=None,
                  frozen_candidates=None, frozen_census_status=None):
    """Emit a pure single-iteration trace; optional checkpoint is caller-attested."""
    parsed=parsed_page; effective=effective_page
    report=_descriptor(parsed,effective,checkpoint_sha256)
    identity=report['identity'];ref=identity['page_ref'];rev=identity['layout_revision'];src=identity['source_digest']
    geom=parsed.get('geometry') or {};ctx=parsed.get('integration_context') or {}
    egeom=effective.get('geometry') or {};ectx=effective.get('integration_context') or {}
    layout=ctx.get('spatial_context') if layout is None else layout
    if (not isinstance(layout,dict) or not isinstance(src,str) or len(src)!=64 or not rev or
            not ref or ref!=effective.get('page_ref') or geom.get('coordinate_space')!=SPACE or
            egeom.get('coordinate_space')!=SPACE or egeom.get('layout_revision')!=rev or
            (ctx.get('page') or {}).get('source_mismatch') or (ectx.get('page') or {}).get('source_mismatch') or
            (ectx.get('page') or {}).get('source_digest')!=src or
            fingerprint(layout)!=rev or fingerprint(ctx.get('spatial_context'))!=rev or
            fingerprint(ectx.get('spatial_context'))!=rev or
            any(layout.get(k)!=geom.get(k) or layout.get(k)!=egeom.get(k) for k in ('width','height','rotation_ccw'))):
        report['stop_reasons'].append('SOURCE_OR_LAYOUT_IDENTITY_MISMATCH')
        return report
    if not all(type(layout.get(k)) in (int,float) and isfinite(layout[k]) and layout[k]>0 for k in ('width','height')):
        report['stop_reasons'].append('INVALID_LAYOUT_DIMENSIONS')
        return report
    if checkpoint_sha256 is not None and (not isinstance(checkpoint_sha256,str) or len(checkpoint_sha256)!=64 or
                                         any(c not in '0123456789abcdef' for c in checkpoint_sha256)):
        report['status']='HOLD_UNBOUND_CHECKPOINT';report['stop_reasons'].append('INVALID_CHECKPOINT_IDENTITY');return report
    evidence=parsed.get('diagnostics') or {}
    if evidence.get('source_digest')!=src or evidence.get('layout_revision')!=rev:
        report['status']='HOLD_UNBOUND_PARSER_EVIDENCE';report['stop_reasons'].append('PARSER_EVIDENCE_IDENTITY_MISMATCH');return report
    report['checkpoint_identity_status']='CALLER_VERIFIED' if checkpoint_sha256 else 'NOT_SUPPLIED'
    report['crop_transform_status']='PERSISTED_ORTHOGONAL_ROTATION' if geom.get('rotation_ccw') in (0,90,180,270) else 'UNKNOWN_NEEDS_VISUAL_PROOF'
    raw_words=layout.get('words') or []
    if (not isinstance(raw_words,list) or any(type(w.get('word_index')) is not int for w in raw_words)
            or len({w['word_index'] for w in raw_words})!=len(raw_words)):
        report['stop_reasons'].append('INVALID_OR_DUPLICATE_WORD_IDENTITIES');return report
    words={w['word_index']:dict(w,_normalized_bbox=_box(item_box(w),geom)) for w in raw_words}
    report['confidence']['ocr']=_ocr_summary(list(words.values()))
    byline=defaultdict(list)
    for w in words.values():
        byline[w.get('line_id')].append(w)
    entities=[e for e in effective.get('entities',[]) if not e.get('excluded')]
    parsed_entities=[e for e in parsed.get('entities',[]) if not e.get('excluded')]
    row_entities=defaultdict(list);dates_by_row=defaultdict(list);events_by_row=defaultdict(list)
    parser_words=defaultdict(list);effective_words=defaultdict(list)
    for e in entities:
        a=_linked(e.get('anchor'),rev)
        if e['type']=='daily_row':
            for line in a.get('line_ids',[]):row_entities[line].append(e)
        if e['type']=='date':dates_by_row[e.get('parent_id')].append(e)
        if e['type']=='event':
            events_by_row[e.get('parent_id')].append(e)
            for i in _ids(a):effective_words[i].append(e['id'])
    for e in parsed_entities:
        if e['type']=='event':
            for i in _ids(_linked(e.get('anchor'),rev)):parser_words[i].append(e['id'])
    report['hypotheses']['period']=[dict(_entity_summary(e,rev),value=deepcopy(e.get('value')),classification='PERSISTED_EFFECTIVE_PERIOD_NOT_INDEPENDENTLY_VERIFIED') for e in entities if e['type']=='period']
    gap_by_word=defaultdict(list);gap_by_line=defaultdict(list)
    for g in effective.get('gaps',[]):
        a=_linked(g.get('anchor'),rev)
        for i in _ids(a):gap_by_word[i].append(g['gap_id'])
        for line in a.get('line_ids',[]):gap_by_line[line].append(g['gap_id'])
        report['gaps'].append(dict(gap_id=g['gap_id'],kind=g.get('type'),reason=g.get('reason'),
                                   status=g.get('status'),origin='EXISTING_EFFECTIVE',word_indices=_ids(a),
                                   line_ids=list(a.get('line_ids') or []),bbox=_union(_normalized_box(b) for b in a.get('boxes',[])),
                                   gap_fingerprint=fingerprint(g)))
    policy={x['word_index']:dict(x,bbox=_box(x['bbox'],geom)) for x in ocr_recovery_policy.candidates(layout)}
    issues=defaultdict(list)
    for x in ocr_issues(layout,evidence):
        for i in _ids(x):issues[i].append(x.get('reason'))
    all_row_evidence=evidence.get('row_date_evidence',[]) or []
    rows={r['line_id']:r for r in all_row_evidence if r.get('line_id') and r.get('date') and not r.get('weekday_mismatch') and _box(r.get('bbox'),geom)}
    date_words={i for r in all_row_evidence for i in _ids(r)}
    # Invoke the same shared lane constructor/expected detector, not another parser.
    peers=[dict(a,direction=a.get('resolved_direction') or a.get('direction'))
           for a in evidence.get('punches',[]) if a.get('bbox') and a.get('line_id') in rows and a.get('status')=='matched'
           and (a.get('resolved_direction') or a.get('direction')) in ('E','U')]
    if evidence.get('parser_trace'):
        peers=[dict(a,status='matched') for a in evidence['parser_trace'] if a.get('bbox')
               and a.get('line_id') in rows and a.get('direction') in ('E','U')]
    try:
        lanes=list(geometry_detector.lane_columns(layout,evidence,rows,peers)) if rows else []
        occupied=[(a['line_id'],a['bbox']) for a in evidence.get('parser_trace',[]) if a.get('line_id') and a.get('bbox')]
        # A caller may supply a complete exact frozen census, never just the
        # materialized (uncovered-only) sidecar. A zero-candidate census is not
        # evidence of physical completeness. Any missing identity falls back.
        census=frozen_census_status if isinstance(frozen_census_status,dict) else {}
        from core.workspace.expected_punch_gaps import producer
        exact_census=(isinstance(frozen_candidates,list) and census.get('status')=='SHADOW'
                      and census.get('complete_candidates') is True and census.get('producer')==producer()
                      and census.get('source_digest')==src and census.get('layout_revision')==rev
                      and census.get('effective_page_sha256')==identity['effective_sha256']
                      and census.get('parsed_sha256')==identity['parsed_sha256']
                      and census.get('candidate_count')==len(frozen_candidates)
                      and census.get('candidate_sha256')==fingerprint(frozen_candidates))
        if exact_census:
            expected=[x.get('candidate',x) for x in frozen_candidates]
            report['geometry_candidates_origin']='EXACT_COMPLETE_FROZEN_CENSUS'
        else:
            expected=geometry_detector.detect(layout,evidence,occupied_regions=occupied)
            report['geometry_candidates_origin']='RECOMPUTED_EXISTING_DETECTOR'
        coverage=Coverage(layout,effective,src,rev)
        if not coverage.bound:
            report['status']='HOLD_UNBOUND_COVERAGE';report['stop_reasons'].append('EFFECTIVE_COVERAGE_BINDING_FAILED');return report
    except (ValueError,TypeError,KeyError,IndexError,ZeroDivisionError) as exc:
        report['status']='HOLD_MALFORMED_EVIDENCE';report['stop_reasons'].append(type(exc).__name__);return report
    lane_index={};lane_ids=[]
    for lane in lanes:
        lane_id=fingerprint([rev,'lane',lane])
        lane_index[fingerprint(lane)]=lane_id;lane_ids.append((lane,lane_id))
        report['hypotheses']['columns'].append(dict(lane_id=lane_id,kind=lane['kind'],support=lane['support'],
            direction=lane.get('direction'),axis_x=lane['x']/geom['width'],
            bounds_x=[max(0,lane['left'])/geom['width'],min(geom['width'],lane['right'])/geom['width']],
            header_line=lane.get('header_line'),header_bbox=_box(lane.get('header_box'),geom),
            peer_lines=lane.get('peer_lines',[]),peer_width=(lane['peer_width']/geom['width'] if lane.get('peer_width') else None),
            peer_height=(lane['peer_height']/geom['height'] if lane.get('peer_height') else None),bbox_hypothesized=True))
    candidates_by_word=defaultdict(list);candidate_by_line=defaultdict(list)
    for c in expected:
        bbox=_box(c['bbox'],geom);lane=c['evidence']['lane'];status=coverage.classify(c)
        cid=fingerprint([rev,c['line_id'],c['word_indices'],c['kind']])
        strategy=('NO_ACTION_ALREADY_REPRESENTED' if status.get('covered') else
                  'REUSE_EXISTING_ROI' if status.get('existing_gap_ids') else
                  'REVIEW_PHYSICAL_CONFLICT' if status.get('priority')=='HOLD' else 'PROPOSE_REGIONAL_OCR_OR_VISUAL_REVIEW')
        rec=dict(candidate_id=cid,kind=c['kind'],origin='EXISTING_EXPECTED_PUNCH_DETECTOR',line_id=c['line_id'],
                 expected_date=c.get('date'),word_indices=c['word_indices'],text=c['text'],
                 bbox=bbox,lane_id=lane_index.get(fingerprint(lane)),ocr_confidence=c.get('confidence'),
                 possible_clock_cores=c.get('possible_clock_cores',[]),possible_direction=c.get('possible_direction'),
                 disposition=status,proposed_strategy=strategy,
                 related_ocr_policy=[dict(word_index=i,reason=policy[i]['reason'],scope=policy[i]['candidate_scope'],priority=policy[i]['priority']) for i in c['word_indices'] if i in policy])
        report['candidates'].append(rec);candidate_by_line[c['line_id']].append(rec)
        for i in c['word_indices']:candidates_by_word[i].append(cid)
    # OCR policy candidates are independent of whether the parser noticed them.
    for i,x in policy.items():
        w=words.get(i)
        if not w or not w.get('_normalized_bbox'):
            continue
        # Geometry candidate owns the same region; preserve OCR policy as
        # correlated evidence above, not a second reread proposal.
        if candidates_by_word[i]:continue
        policy_id=fingerprint([rev,'ocr_policy',i]);x['candidate_id']=policy_id
        candidates_by_word[i].append(policy_id)
        report['candidates'].append(dict(candidate_id=policy_id,kind='OCR_TOKEN_RECOVERY',
              origin='EXISTING_OCR_RECOVERY_POLICY',line_id=w.get('line_id'),word_indices=[i],text=w.get('text'),
              bbox=x['bbox'],ocr_confidence=x['confidence'],reason=x['reason'],semantic_role=x['candidate_scope'],
              proposed_strategy='REUSE_EXISTING_ROI' if gap_by_word[i] else 'PROPOSE_TOKEN_REREAD'))
    token_registry={}
    def compact_trace(selected):
        out=[]
        for w in selected:
            i=w['word_index']
            if i not in token_registry:
                token_registry[i]=_role(w,date_words,parser_words,effective_words,candidates_by_word,policy,issues)
            # Full raw text, bbox, confidence and links once per page; row/
            # lane membership records exact positive and negative search ids.
            out.append(dict(word_index=i))
        return out
    # Recovery policy can include non-row tokens. Preserve their identity too.
    compact_trace([words[i] for i in policy if i in words])
    # Every row in parser evidence gets a recorded attempt, even if its date or
    # columns are not sufficiently supported to search for punches.
    row_evidence_by_line=defaultdict(list)
    for r in all_row_evidence:row_evidence_by_line[r.get('line_id')].append(r)
    for line in row_entities:
        row_evidence_by_line.setdefault(line,[])
    for e in parsed_entities:
        if e['type']=='daily_row':
            for line in _linked(e.get('anchor'),rev).get('line_ids',[]):row_evidence_by_line.setdefault(line,[])
    for line,rs in row_evidence_by_line.items():
        row=rs[0] if len(rs)==1 else {}
        ws=sorted(byline.get(line,[]),key=lambda w:w['word_index'])
        row_box=_union(w['_normalized_bbox'] for w in ws) or _box(row.get('bbox'),geom)
        erows=row_entities.get(line,[]);rid=erows[0]['id'] if len(erows)==1 else None
        dates=dates_by_row[rid] if rid else []
        day=row.get('date')
        date_anchor=_linked(dates[0].get('anchor'),rev) if len(dates)==1 else {}
        row_anchor=_linked(erows[0].get('anchor'),rev) if len(erows)==1 else {}
        date_indices=_ids(row)
        date_bound=(len(rs)==1 and line in rows and len(erows)==1 and len(dates)==1 and
                    bool(date_indices) and set(date_indices)<=set(_ids(row_anchor)) and
                    set(date_indices).intersection(_ids(date_anchor)) and line in date_anchor.get('line_ids',[]) and
                    all(i in words and words[i].get('line_id')==line for i in date_indices) and
                    (dates[0].get('value') or {}).get('date')==day and not (dates[0].get('value') or {}).get('weekday_mismatch'))
        date_bound=bool(date_bound)
        event_ids=[e['id'] for e in events_by_row[rid]] if rid else []
        report['hypotheses']['rows'].append(dict(line_id=line,row_id=rid,date=day,date_bound=date_bound,
            date_evidence_word_indices=_ids(row),date_entity_ids=[e['id'] for e in dates],date_evidence_text=row.get('text'),
            bbox=row_box,date_bbox=_box(row.get('bbox'),geom),witness_kind='PERSISTED_ROW_EVIDENCE',bbox_hypothesized=False))
        axis=dict(y_center=_center(row_box)[1],observed_y_extent=[row_box[1],row_box[3]]) if row_box else None
        trace=compact_trace(ws)
        found=[w['word_index'] for w in ws if w.get('_normalized_bbox')]
        statuses=('TOKENS_FOUND_IN_FROZEN_OCR' if found else 'NO_TOKEN_FOUND_IN_FROZEN_OCR') if row_box else 'NOT_SEARCHED_NO_GEOMETRY'
        _trace_search(report,kind='observed_daily_row',key=[line,rid],line_id=line,day=day,row_id=rid,
            expected_bbox=row_box,search_bbox=row_box,observed_bbox=_union(w['_normalized_bbox'] for w in ws),
            words=found,events=event_ids,gaps=sorted(set(gap_by_line[line])),candidates=sorted({c for i in found for c in candidates_by_word[i]}),token_trace=trace,status=statuses,
            reason='FROZEN_ROW_WORDS_ONLY_NOT_PHYSICAL_COMPLETENESS',axis=axis,
            tolerance=dict(selection='exact_frozen_line_id'),ocr_confidence=_ocr_summary(ws),semantic_status='BOUND_ROW_DATE' if date_bound else 'UNBOUND_ROW_DATE')
        if not date_bound or not lanes or not row_box:
            _trace_search(report,kind='expected_punch_lane',key=[line,'unbound'],line_id=line,day=day,row_id=rid,
                status='NOT_SEARCHED',reason=('ROW_DATE_UNBOUND' if not date_bound else 'NO_SUPPORTED_LANES' if not lanes else 'ROW_GEOMETRY_UNBOUND'),
                axis=axis, strategies=['REVIEW_STRUCTURAL_EVIDENCE'])
            continue
        for lane,lane_id in lane_ids:
            region=_normalized_box([max(0,lane['left'])/geom['width'],row_box[1],min(geom['width'],lane['right'])/geom['width'],row_box[3]])
            if not region:
                _trace_search(report,kind='expected_punch_lane',key=[line,lane_id],line_id=line,day=day,row_id=rid,lane_id=lane_id,
                    status='NOT_SEARCHED',reason='LANE_GEOMETRY_OUT_OF_BOUNDS');continue
            local=[w for w in ws if _inside(w['_normalized_bbox'],region)]
            ids={w['word_index'] for w in local}
            matching=[c for c in candidate_by_line[line] if c['lane_id']==lane_id and ids.intersection(c['word_indices'])]
            active=[c for c in matching if not c['disposition'].get('covered')]
            related_events=sorted({e for i in ids for e in effective_words[i]})
            related_gaps=sorted({g for i in ids for g in gap_by_word[i]})
            related_candidates=sorted({c for i in ids for c in candidates_by_word[i]})
            # Do not call empty or inferred slot covered merely because a
            # row was parsed; token-level observation and candidate result only.
            if not ids:status='NO_TOKEN_FOUND_IN_FROZEN_OCR';reason='NO_LAYOUT_TOKEN_IN_EXPECTED_REGION_NOT_VERIFIED_EMPTY'
            elif active:status='UNRESOLVED_GEOMETRY_CANDIDATE';reason='EXISTING_DETECTOR_EMITTED_UNCOVERED_CANDIDATE'
            elif matching and all(c['disposition'].get('covered') for c in matching):status='CANDIDATE_OCCURRENCE_REPRESENTED';reason='EXISTING_EFFECTIVE_FILTER_COVERED_CANDIDATE'
            elif related_events:status='EFFECTIVE_EVENT_ANCHOR_FOUND';reason='AT_LEAST_ONE_EFFECTIVE_ANCHOR_NOT_COMPLETE_COVERAGE'
            else:status='TOKENS_FOUND_NO_GEOMETRY_CANDIDATE';reason='DETECTOR_DID_NOT_EMIT_CANDIDATE_NOT_VERIFIED_NONPUNCH'
            recs=[c['bbox'] for c in active if c.get('bbox')]
            strategy=sorted({c['proposed_strategy'] for c in active}) or (['REVIEW_REGION_VISUALLY_IF_REQUIRED'] if not ids else [])
            _trace_search(report,kind='expected_punch_lane',key=[line,lane_id],line_id=line,day=day,row_id=rid,lane_id=lane_id,
                expected_bbox=region,search_bbox=region,observed_bbox=_union(w['_normalized_bbox'] for w in local),
                recovery_bbox=recs[0] if len(recs)==1 else None,recovery_bboxes=recs,words=sorted(ids),events=related_events,gaps=related_gaps,candidates=related_candidates,
                token_trace=compact_trace(local),ocr_confidence=_ocr_summary(local),
                excluded_word_indices=[w['word_index'] for w in ws if w['word_index'] not in ids],
                status=status,reason=reason,axis=dict(axis or {},x_center=lane['x']/geom['width']),
                tolerance=dict(selection='frozen_line_and_word_center_in_region',x_bounds=[region[0],region[2]],y_bounds=[region[1],region[3]]),
                strategies=strategy,semantic_status='BOUND_ROW_DATE_SUPPORTED_LANE')
    # Existing monthly detector yields only strongly evidenced interior holes.
    # Record actual OCR tokens and positive frozen-parser recovery proposal.
    for g in detect_missing_rows(effective):
        re=g['row_evidence'];region=_normalized_box(re['bbox']);day=re['expected_date']
        local=[w for w in words.values() if _inside(w.get('_normalized_bbox'),region)]
        proposal=recover_candidate(effective,g)
        ids=[w['word_index'] for w in local]
        report['hypotheses']['rows'].append(dict(date=day,row_id=None,line_id=None,date_bound=False,bbox=region,
             witness_kind='MISSING_ROW_DETECTOR_INTERIOR_HOLE',witnesses=re.get('witnesses',[]),
             witness_identity=re.get('witness_identity'),bbox_hypothesized=True))
        if not any(item['gap_id']==g['gap_id'] for item in report['gaps']):
            report['gaps'].append(dict(gap_id=g['gap_id'],kind=g['type'],reason=g['reason'],status='DIAGNOSTIC_PROPOSED',
                origin='EXISTING_MISSING_ROW_DETECTOR',bbox=region,gap_fingerprint=fingerprint(g)))
        _trace_search(report,kind='hypothesized_missing_row',key=g['gap_id'],day=day,expected_bbox=region,search_bbox=region,
            observed_bbox=_union(w['_normalized_bbox'] for w in local),recovery_bbox=region if not proposal else None,
            words=ids,gaps=[g['gap_id']],token_trace=compact_trace(local),ocr_confidence=_ocr_summary(local),
            status='FROZEN_OCR_ROW_RECOVERY_PROPOSED' if proposal else 'TOKENS_FOUND_IN_FROZEN_OCR' if ids else 'NO_TOKEN_FOUND_IN_FROZEN_OCR',
            reason='EXISTING_MISSING_ROW_DETECTOR_NEVER_ASSUMES_EMPTY',axis=dict(y_center=_center(region)[1]) if region else None,
            tolerance=dict(selection='word_center_in_hypothesized_row_bbox'),strategies=['VERIFY_FROZEN_ROW_PROPOSAL'] if proposal else ['PROPOSE_REGIONAL_OCR_OR_VISUAL_REVIEW'])
        if proposal:report['searches'][-1]['frozen_row_recovery_proposal']=proposal
    report['observed_tokens']=[token_registry[i] for i in sorted(token_registry)]
    report['status']='ANALYZED_FROZEN_EVIDENCE'
    if not row_evidence_by_line:report['stop_reasons'].append('NO_OBSERVED_DAILY_ROWS')
    if not lanes:report['stop_reasons'].append('NO_SUPPORTED_PUNCH_LANES')
    report['confidence']['semantic']=dict(status='DIAGNOSTIC_ONLY',bound_rows=sum(bool(r.get('date_bound')) for r in report['hypotheses']['rows']),
        observed_rows=sum(not r.get('bbox_hypothesized') for r in report['hypotheses']['rows']),supported_lanes=len(lanes),
        quality_state=(effective.get('quality') or {}).get('effective_state'))
    report['confidence']['coverage']=dict(status='NOT_MEASURED',confidence=None,
        searched_regions=sum(s['search_bbox'] is not None for s in report['searches']),
        no_token_regions=sum(s['status']=='NO_TOKEN_FOUND_IN_FROZEN_OCR' for s in report['searches']),
        verified_empty_regions=0,reason='FROZEN_OCR_CANNOT_PROVE_PHYSICAL_COMPLETENESS')
    return report


def evaluate_page(parsed_page, effective_page, *, layout=None, checkpoint_sha256=None,
                  frozen_candidates=None, frozen_census_status=None):
    """Fail closed for malformed historical input; never claim coverage on failure."""
    try:
        return _evaluate_page(parsed_page,effective_page,layout=layout,checkpoint_sha256=checkpoint_sha256,
                              frozen_candidates=frozen_candidates,frozen_census_status=frozen_census_status)
    except (ValueError,TypeError,KeyError,IndexError,ZeroDivisionError,AttributeError) as exc:
        report=_descriptor(parsed_page,effective_page,checkpoint_sha256)
        report['status']='HOLD_MALFORMED_EVIDENCE';report['stop_reasons'].append(type(exc).__name__)
        return report
