"""Proof-bound, proposal-only semantic reanalysis of an immutable page iteration.

The caller supplies separately verified prior-iteration, recovery-receipt and
human/independent visual-attestation digests. Nothing here opens a PDF, calls OCR,
writes Workspace, modifies a source, or closes an operational gap.
"""
from collections import Counter, defaultdict
from datetime import date
from math import isfinite
import re

from core.documents.ocr_recovery_policy import explicit_clock
from core.integration.revision_values import event_attributes
from core.pipeline.fingerprints import fingerprint
from core.semantic.models import event_pairing_status
from core.tools.expected_punch_effective_filter import Coverage

SCHEMA='nursind.analysis_reanalysis.v1'
ATTESTATION='nursind.analysis_visual_attestation.v1'
SPACE='upright_layout_normalized_top_left'
WEEKDAYS=('LU','MA','ME','GI','VE','SA','DO')
MONTHS='gennaio febbraio marzo aprile maggio giugno luglio agosto settembre ottobre novembre dicembre'.split()
TRACE_FIELDS=('identity','geometry','confidence','hypotheses','searches','observed_tokens','stop_reasons')


def _need(condition, reason):
    if not condition:raise ValueError(reason)


def _sha(value):
    return isinstance(value,str) and re.fullmatch(r'[0-9a-f]{64}',value) is not None


def _box(value):
    if not isinstance(value,(list,tuple)) or len(value)!=4:return None
    if not all(type(v) in (float,int) and isfinite(v) for v in value):return None
    a,b,c,d=value
    return list(value) if 0<=a<c<=1 and 0<=b<d<=1 else None


def _same(a,b):
    return bool(a and b and all(abs(x-y)<=1e-8 for x,y in zip(a,b)))


def _inside(a,b):
    return bool(a and b and a[0]>=b[0]-1e-8 and a[1]>=b[1]-1e-8 and a[2]<=b[2]+1e-8 and a[3]<=b[3]+1e-8)


def _overlap(a,b):
    return bool(a and b and min(a[2],b[2])>max(a[0],b[0]) and min(a[3],b[3])>max(a[1],b[1]))


def _ids(value):
    return sorted(set(value or []))


def _norm(raw,geom):
    if not isinstance(raw,(list,tuple)) or len(raw)!=4:return None
    if not all(type(v) in (float,int) and isfinite(v) for v in raw):return None
    w,h=geom.get('width'),geom.get('height')
    if not isinstance(w,(int,float)) or not isinstance(h,(int,float)) or w<=0 or h<=0:return None
    return _box([raw[0]/w,raw[1]/h,raw[2]/w,raw[3]/h])


def _trace_items(trace,requests):
    items=[]
    for field in TRACE_FIELDS:
        if trace.get(field) is not None:items.append((field,trace[field]))
    for field in ('candidates','gaps'):
        items.extend((field,item) for item in trace.get(field,[]))
    items.extend(('recovery_request',item) for item in requests)
    return {fingerprint([kind,payload]) for kind,payload in items}


def _verify_prior(trace,current,current_identity,prior):
    ident=trace['identity'];ctx=current['integration_context'];geom=current['geometry']
    _need(trace.get('schema') in (None,'nursind.analysis_expectations.v1'),'prior_trace_schema')
    _need(geom.get('coordinate_space')==SPACE and trace.get('coordinate_space',SPACE)==SPACE,'coordinate_space')
    _need(not ctx['page'].get('source_mismatch') and current.get('page_ref')==ident['page_ref']==prior['ref'],'source_page_changed')
    expected=dict(source_digest=ctx['page']['source_digest'],layout_revision=geom['layout_revision'],page_sha=fingerprint(current))
    _need(_sha(expected['source_digest']) and _sha(expected['layout_revision']) and
          fingerprint(ctx['spatial_context'])==expected['layout_revision'],'layout_identity')
    _need((ident['source_digest'],ident['layout_revision'],ident['effective_sha256'])==tuple(expected.values()),'prior_page_changed')
    _need(all(current_identity.get(k)==v for k,v in expected.items()),'current_identity_changed')
    predecessor=current_identity.get('predecessor')
    _need(isinstance(predecessor,dict) and predecessor==prior.get('predecessor') and
          predecessor.get('parsed_sha256')==ident['parsed_sha256'] and
          all(_sha(predecessor.get(k)) for k in ('parsed_sha256','sources_sha256','ready_sha256','lot_manifest_sha256')) and
          bool(predecessor.get('document')),'predecessor_changed')
    _need(isinstance(prior.get('job_id'),str) and prior['job_id'] and type(prior.get('iteration')) is int and prior['iteration']>=1,'iteration_identity')
    _need(_sha(prior.get('output_digest')) and isinstance(prior.get('summary'),dict),'prior_iteration_seal')
    evidence_ids=prior.get('evidence_ids')
    _need(isinstance(evidence_ids,list) and all(_sha(i) for i in evidence_ids) and len(evidence_ids)==len(set(evidence_ids)),'prior_evidence_ids')
    _need(fingerprint(dict(summary=prior['summary'],evidence_ids=sorted(evidence_ids)))==prior['output_digest'],'prior_output_digest_changed')
    # A caller cannot surgically omit a candidate/search from a sealed stored
    # trace: grouped evidence hashes must match and counts are checked.
    requests=prior.get('recovery_requests',[])
    _need(_trace_items(trace,requests)<=set(evidence_ids),'prior_trace_evidence_changed')
    summary=prior['summary']
    _need(summary.get('candidate_count')==len(trace['candidates']) and
          summary.get('gap_count')==len(trace['gaps']) and summary.get('recovery_request_count')==len(requests) and
          summary.get('search_counts')==dict(Counter(s.get('status','unknown') for s in trace['searches'])),'prior_evidence_count_changed')
    return dict(**expected,predecessor=predecessor,lot=prior['lot'],ref=prior['ref'])


def _index(rows,key):
    result={r[key]:r for r in rows}
    _need(len(result)==len(rows),'duplicate_'+key)
    return result


def _request_sha(request):return fingerprint(request)


def _search_authorizes_region(search,bbox):
    # The detector may accept a token whose box slightly protrudes from its
    # inferred lane while the explicitly declared recovery ROI is exact.
    # This is not permission to enlarge the crop arbitrarily.
    known=[search.get('recovery_bbox'),*(search.get('recovery_bboxes') or [])]
    return _inside(bbox,_box(search.get('search_bbox'))) or any(_same(_box(r),bbox) for r in known)


def _bind_general_child(raw,receipt,base,prior,trace,requests,candidates,searches,geom,current,bbox,words):
    """Re-derive exactly one atom from the sealed original trace, never expand a ROI.

    The raw receipt is passed only by the caller that verified the immutable file
    SHA and current adapter policy; here its seal and semantic identity are checked again.
    Derived atoms remain diagnostic, not independently attested occurrences.
    """
    from core.workspace.analysis_request_recovery import SCHEMA as RAW_SCHEMA, atomic_requests, make_identity, intersection, box
    _need(isinstance(raw,dict) and raw.get('schema')==RAW_SCHEMA and raw.get('publication')=='none','child_raw_schema')
    _need(fingerprint({k:v for k,v in raw.items() if k!='checksum'})==raw.get('checksum')==receipt.get('receipt_sha256'),'child_raw_seal')
    ri=raw['identity'];lineage=raw['trace']
    _need(lineage==receipt.get('trace') and lineage.get('job_id')==prior['job_id'] and lineage.get('iteration')==prior['iteration'] and lineage.get('output_digest')==prior['output_digest'],'child_prior_iteration')
    _need(not lineage.get('related_request_sha256'),'child_merged_request_unproven')
    _need(ri.get('lot')==base['lot'] and ri.get('ref')==base['ref'] and all(ri.get(k)==base[k] for k in ('source_digest','layout_revision','page_sha','predecessor')),'child_predecessor')
    _need(raw.get('evidence')==receipt.get('evidence') and raw.get('status')==receipt.get('status') and raw.get('expected_gaps')==receipt.get('expected_gaps'),'child_raw_normalized_mismatch')
    _need(ri.get('bbox')==receipt['region'].get('bbox') and ri.get('bbox_normalized')==bbox and ri.get('word_indices')==words and ri.get('page_no')==receipt['region'].get('page_no') and ri.get('roi_id')==receipt['region'].get('task_id'),'child_raw_region')
    groups={'searches':[trace['searches']],'candidates':trace['candidates'],'gaps':trace['gaps'],'recovery_request':prior.get('recovery_requests',[])}
    identities={k:base[k] for k in ('source_digest','layout_revision','page_sha','predecessor')}
    matches=[]
    layout=current['integration_context']['spatial_context']
    for request,candidate,search in atomic_requests(groups,identities,layout=layout):
        if fingerprint(request)!=lineage.get('request_sha256'):continue
        predicted=make_identity(base['lot'],base['ref'],current,identities,request,candidate,search)
        claims=[dict(gap_id=g['gap_id'],gap_sha256=g.get('gap_fingerprint')) for g in trace['gaps'] if g['gap_id'] in request['gap_ids'] and box(g.get('bbox')) and intersection(predicted['bbox_normalized'],g['bbox'])>0]
        predicted['gap_ids']=[g['gap_id'] for g in claims]
        if predicted==ri and claims==raw.get('expected_gaps'):matches.append((request,candidate,search))
    _need(len(matches)==1,'child_atom_not_unique_or_changed')
    parent,candidate,empty_search=matches[0];parent_box=_box(parent['bbox'])
    _need(_inside(bbox,parent_box) and set(words)<=set(parent.get('word_indices',[])),'child_expands_parent_request')
    linked=ri.get('search_ids') or []
    _need(bool(linked) and all(s in searches for s in linked),'child_candidate_without_bound_row_search')
    selected=[searches[s] for s in linked]
    _need(all(_search_authorizes_region(s,bbox) for s in selected),'child_outside_previous_search')
    rows=[_bound_row(current,trace,s) for s in selected]
    _need(all(rows) and len({(r['row_id'],r['date']) for r in rows})==1,'child_row_or_date_unbound')
    row=rows[0];lane_ids=[s['lane_id'] for s in selected if s.get('lane_id')]
    known_lanes={lane['lane_id'] for lane in trace['hypotheses'].get('columns',[]) if lane.get('lane_id')}
    _need(all(l in known_lanes for l in lane_ids) and len(set(lane_ids))<=1,'child_lane_unbound_or_ambiguous')
    layout=current['integration_context']['spatial_context'];layout_words={w['word_index']:w for w in layout.get('words',[])}
    if candidate is not None:
        _need(raw.get('strategy')=='LOCAL_OCR' and ri['candidate_ids']==[candidate['candidate_id']] and _same(bbox,_box(candidate.get('bbox'))) and _ids(words)==_ids(candidate.get('word_indices')),'child_candidate_region')
        if parent.get('state')=='DERIVED_UNCONSUMED_LANE_TOKEN':
            from core.workspace.analysis_request_recovery import decide
            _need(candidate['kind']=='PARSER_RESIDUAL' and len(selected)==len(lane_ids)==1
                  and empty_search==selected[0] and decide(current,layout,parent,candidate,empty_search)=='LOCAL_OCR',
                  'child_parser_residual_not_reproducible')
        else:
            _need(all(candidate['candidate_id'] in s.get('candidate_ids',[]) and s.get('line_id')==candidate.get('line_id') and set(words)<=set(s.get('word_indices',[])) for s in selected),'child_candidate_search_link')
        _need(candidate.get('expected_date') in (None,row['date']) and candidate.get('lane_id') in (None,*lane_ids),'child_candidate_date_or_lane')
        _need(bool(words) and all(i in layout_words and layout_words[i].get('line_id')==candidate.get('line_id') for i in words),'child_frozen_word_identity')
        w=[layout_words[i] for i in words];union=_norm([min(t['x0'] for t in w),min(t['y0'] for t in w),max(t['x1'] for t in w),max(t['y1'] for t in w)],geom)
        _need(_same(union,bbox),'child_frozen_word_bbox')
        state='DERIVED_TOKEN_WITH_LANE' if lane_ids else 'DERIVED_TOKEN_ROW_ONLY'
    else:
        _need(raw.get('strategy')=='CHECK_LOCAL_INK' and not words and not ri.get('candidate_ids') and len(selected)==1 and empty_search==selected[0] and len(lane_ids)==1,'child_empty_search_identity')
        _need(empty_search.get('kind')=='expected_punch_lane' and empty_search.get('status')=='NO_TOKEN_FOUND_IN_FROZEN_OCR' and not empty_search.get('word_indices') and _same(bbox,_box(empty_search.get('search_bbox'))),'child_empty_search_bbox')
        _need(not any(_overlap(bbox,_norm([w[k] for k in ('x0','y0','x1','y1')],geom)) for w in layout_words.values()),'child_empty_search_existing_token')
        state='DERIVED_NO_TOKEN_SEARCH'
    proof=dict(kind=state,parent_request_sha256=fingerprint(parent),parent_request_id=parent['request_id'],parent_persisted=parent['request_id'] in requests and fingerprint(requests[parent['request_id']])==fingerprint(parent),parent_bbox=parent_box,raw_roi_id=ri['roi_id'],raw_receipt_sha256=raw['checksum'],raw_policy_sha256=raw.get('policy'),row_id=row['row_id'],date=row['date'],date_entity_id=row['date_entity_id'],row_digest=row['row_digest'],date_digest=row['date_digest'],lane_ids=sorted(set(lane_ids)))
    req=dict(request_id=parent['request_id'],bbox=bbox,word_indices=words,search_ids=linked,candidate_ids=ri['candidate_ids'],gap_ids=ri['gap_ids'],child_lineage=proof)
    return req,bbox,'EXACT_DERIVED_CHILD_LINEAGE'


def _derived_suggestion(current,raw,req):
    """Preserve correlated literal evidence and suppress already-represented hints."""
    suggestion=(raw.get('evidence') or {}).get('suggested_event')
    if not suggestion:return None,None,[]
    readings=raw.get('readings') or []
    _need(len(readings)==2 and {r.get('variant') for r in readings}=={'raw','contrast'},'child_literal_variants_unproven')
    tokens=[explicit_clock(r.get('text',''),exact=True) for r in readings]
    _need(all(t and t[3] for t in tokens) and tokens[0]==tokens[1],'child_literal_direction_or_time_conflict')
    direction,h,m,_=tokens[0];clock=f'{h:02}:{m:02}';day=req['child_lineage']['date']
    _need(suggestion==dict(date=day,time=clock,direction=direction),'child_suggestion_not_bound_to_row_and_explicit_literal')
    active=[e for e in current.get('entities',[]) if e['type']=='event' and not e.get('excluded')]
    def val(e):
        v=event_attributes(e);return v['date'],v['time'],v['direction']
    same=[e for e in active if val(e)==(day,clock,direction) and event_pairing_status(e)=='READY']
    anchored=[e for e in active if _ids((e.get('anchor') or {}).get('word_indices'))==_ids(req['word_indices']) and bool(req['word_indices']) and (e.get('anchor') or {}).get('layout_revision')==current['geometry']['layout_revision']]
    overlapping=[e for e in active if set((e.get('anchor') or {}).get('word_indices') or [])&set(req['word_indices']) and (e.get('anchor') or {}).get('layout_revision')==current['geometry']['layout_revision']]
    if any(val(e)!=(day,clock,direction) for e in overlapping):return suggestion,'HOLD_CONFLICTING_EXISTING_OCCURRENCE',[e['id'] for e in overlapping]
    if len(same)==1 and same[0] in anchored and same[0].get('parent_id')==req['child_lineage']['row_id']:
        return suggestion,'REPRESENTED_PHYSICAL_HINT',[same[0]['id']]
    if same:return suggestion,'REPRESENTED_TUPLE_HINT',[e['id'] for e in same]
    return suggestion,'PROPOSAL_NEEDS_INDEPENDENT_PROOF',[]


def _bind_receipt(receipt,base,prior,trace,requests,candidates,searches,geom,current=None,child_raw=None):
    _need(receipt.get('publication')=='none','non_diagnostic_receipt')
    _need(receipt.get('lot')==base['lot'] and receipt.get('page_ref')==base['ref'] and
          all(receipt.get(k)==base[k] for k in ('source_digest','layout_revision','page_sha','predecessor')),'receipt_predecessor_changed')
    _need(_sha(receipt.get('file_sha256')),'receipt_file_digest_missing')
    region=receipt['region']
    if '#p' in base['ref']:_need(str(region.get('page_no'))==base['ref'].rsplit('#p',1)[1],'receipt_pdf_page_changed')
    bbox=_box(region.get('bbox_normalized'))
    raw=_norm(region.get('bbox'),geom)
    if bbox is None:bbox=raw
    _need(_same(bbox,raw),'receipt_region_transform_mismatch')
    words=region.get('word_indices',[])
    _need(isinstance(words,list) and len(words)==len(set(words)) and all(type(i) is int for i in words),'receipt_word_set')
    if child_raw is not None:
        return _bind_general_child(child_raw,receipt,base,prior,trace,requests,candidates,searches,geom,current,bbox,words)
    # New request receipts have exact previous output digest and request seal.
    lineage=receipt.get('trace')
    if lineage:
        _need(lineage.get('job_id')==prior['job_id'] and lineage.get('iteration')==prior['iteration'] and
              lineage.get('output_digest')==prior['output_digest'],'receipt_iteration_changed')
        matches=[r for r in requests.values() if _request_sha(r)==lineage.get('request_sha256')]
        _need(len(matches)==1,'receipt_request_not_unique')
        req=matches[0]
        request_id=receipt.get('request_id') or region.get('request_id') or (receipt.get('identity') or {}).get('request_id')
        _need(request_id is None or request_id==req['request_id'],'receipt_request_id_changed')
        _need(_same(_box(req['bbox']),bbox) and _ids(req['word_indices'])==_ids(words),'receipt_request_region_changed')
        for field in ('search_ids','candidate_ids','gap_ids'):
            supplied=receipt.get(field,region.get(field))
            if supplied is not None:_need(_ids(supplied)==_ids(req.get(field)),'receipt_request_'+field+'_changed')
        binding='EXACT_REQUEST_LINEAGE'
    else:
        # Legacy exact physical receipt can inform proposals, but never claim
        # an iterative request/attested acceptance it did not originate from.
        matches=[r for r in requests.values() if _same(_box(r['bbox']),bbox) and _ids(r['word_indices'])==_ids(words)]
        if len(matches)==1:req=matches[0]
        else:
            c=[c for c in candidates.values() if _same(_box(c.get('bbox')),bbox) and _ids(c.get('word_indices'))==_ids(words)]
            _need(len(c)==1,'legacy_receipt_region_not_unique')
            candidate_id=c[0]['candidate_id']
            ss=[s for s in searches.values() if candidate_id in s.get('candidate_ids',[]) and
                s['kind'] in ('expected_punch_lane','hypothesized_missing_row') and _search_authorizes_region(s,bbox)]
            _need(len(ss)==1,'legacy_receipt_search_not_unique')
            req=dict(request_id=None,bbox=bbox,word_indices=words,search_ids=[ss[0]['search_id']],
                     candidate_ids=[candidate_id],gap_ids=[g['gap_id'] for g in receipt.get('expected_gaps',[]) if g.get('gap_id')])
        binding='HISTORICAL_PHYSICAL_MATCH_ONLY'
    sids=req.get('search_ids',[]);cids=req.get('candidate_ids',[])
    _need(bool(sids) and all(i in searches for i in sids) and all(i in candidates for i in cids),'request_trace_links_missing')
    _need(all(_search_authorizes_region(searches[i],bbox) for i in sids),'receipt_outside_previous_search')
    _need(all(_inside(_box(candidates[i].get('bbox')),bbox) for i in cids),'request_extra_unverified_candidate_region')
    return req,bbox,binding


def _proof_date(proof,expected):
    """Only explicit printed full date or printed month header plus exact day."""
    if not isinstance(proof,dict):return None
    if not _box(proof.get('date_bbox')):return None
    literal=proof.get('printed_full_date')
    candidate=None
    if isinstance(literal,str):
        try:
            if re.fullmatch(r'\d{4}-\d{2}-\d{2}',literal):candidate=date.fromisoformat(literal)
            else:
                m=re.fullmatch(r'(\d{1,2})[/.-](\d{1,2})[/.-](\d{4})',literal)
                if m:candidate=date(int(m[3]),int(m[2]),int(m[1]))
        except ValueError:return None
    elif (isinstance(proof.get('printed_period'),str) and re.fullmatch(r'\d{4}-\d{2}',proof['printed_period'])
          and type(proof.get('printed_day')) is int and _box(proof.get('period_bbox'))):
        try:candidate=date.fromisoformat(proof['printed_period']+f"-{proof['printed_day']:02}")
        except ValueError:return None
        period_literal=proof.get('printed_period_literal')
        if not isinstance(period_literal,str) or not _sha(proof.get('period_image_sha256')):return None
        raw=period_literal.strip().lower()
        if not (re.fullmatch(r'\b'+MONTHS[candidate.month-1]+r'\s+'+str(candidate.year)+r'\b',raw) or
                raw in (f'{candidate.month:02}/{candidate.year}',f'{candidate.year}-{candidate.month:02}')):return None
    if not candidate:return None
    if proof.get('printed_weekday') and proof['printed_weekday'].upper()!=WEEKDAYS[candidate.weekday()]:return None
    result=candidate.isoformat()
    return result if expected in (None,result) else None


def _bound_row(current,trace,search):
    rowid=search.get('row_id');day=search.get('expected_date')
    rows=[r for r in trace['hypotheses'].get('rows',[]) if r.get('row_id')==rowid and
          r.get('line_id')==search.get('line_id') and r.get('date_bound') and r.get('date')==day]
    entities=[e for e in current.get('entities',[]) if not e.get('excluded')]
    row=[e for e in entities if e['id']==rowid and e['type']=='daily_row']
    dates=[e for e in entities if e['type']=='date' and e.get('parent_id')==rowid]
    rev=current['geometry']['layout_revision']
    if (len(rows)!=1 or len(row)!=1 or len(dates)!=1 or not day or
        dates[0].get('value',{}).get('date')!=day or dates[0].get('value',{}).get('weekday_mismatch') or
        (row[0].get('anchor') or {}).get('layout_revision')!=rev or
        (dates[0].get('anchor') or {}).get('layout_revision')!=rev or
        not (dates[0].get('anchor') or {}).get('word_indices')):
        return None
    return dict(row_id=rowid,date=day,date_entity_id=dates[0]['id'],row_digest=fingerprint(row[0]),date_digest=fingerprint(dates[0]))


def _attestation(att,base,receipt,req,bbox,prior):
    _need(att.get('schema')==ATTESTATION and att.get('receipt_sha256')==receipt['receipt_sha256'],'attestation_receipt')
    _need(att.get('identity')==base and att.get('source_pdf_sha256')==base['source_digest'],'attestation_source_identity')
    _need(att.get('prior_output_digest')==prior['output_digest'] and att.get('request_id')==req.get('request_id'),'attestation_request_identity')
    _need(_same(_box(att.get('region_bbox')),bbox) and _ids(att.get('word_indices'))==_ids(req.get('word_indices')),'attestation_region')
    _need(_sha(att.get('crop_image_sha256')),'attestation_crop_missing')
    if att.get('outcome')!='UNREADABLE':
        _need(att.get('complete_region_visual_inspection') is True and att.get('unreadable') is False and
              att.get('clipped') is False,'attestation_region_not_fully_readable')
    orient=att.get('orientation_proof') or {}
    _need(orient.get('source_digest')==base['source_digest'] and orient.get('layout_revision')==base['layout_revision'] and
          orient.get('crop_image_sha256')==att['crop_image_sha256'] and
          orient.get('rotation_ccw') in (0,90,180,270) and orient.get('mapping_verified') is True,'attestation_source_transform')
    _need(att.get('review_kind')=='INDEPENDENT_VISUAL','correlated_ocr_not_independent')
    _need(att.get('outcome') in ('EVENTS','ROW','PHYSICAL_EMPTY','UNREADABLE'),'attestation_outcome')
    return att


def _event_match(current,obs,req,search,day):
    """Current READY occurrence, distinct tuple, or conflict; no operational edit."""
    geom=current['geometry'];layout=current['integration_context']['spatial_context'];src=current['integration_context']['page']['source_digest']
    box=obs['bbox'];wordids=obs.get('word_indices') or []
    prev_words=req.get('word_indices') or []
    _need(set(wordids)<=set(prev_words),'observation_unbound_word_ids')
    events=[e for e in current.get('entities',[]) if e['type']=='event'and not e.get('excluded')]
    if wordids and search.get('line_id'):
        raw=[box[0]*geom['width'],box[1]*geom['height'],box[2]*geom['width'],box[3]*geom['height']]
        bound=Coverage(layout,current,src,geom['layout_revision']).classify(
            dict(word_indices=wordids,line_id=search['line_id'],date=day,bbox=raw,
                 possible_direction=obs['direction'],possible_clock_cores=[obs['time']],evidence={}))
        if bound.get('covered'):return 'EXISTING_PHYSICAL_OCCURRENCE',bound.get('event_ids',[])
    conflicts=[];same=[]
    for e in events:
        a=e.get('anchor') or {};boxes=a.get('boxes',[]) if a.get('layout_revision')==geom['layout_revision'] else []
        observed=(e.get('observed_position') or {}).get('bbox')
        if any(_overlap(box,_box(b)) for b in boxes) or _overlap(box,_box(observed)) or set(wordids)&set(a.get('word_indices',[]) if a.get('layout_revision')==geom['layout_revision'] else []):conflicts.append(e['id'])
        if event_pairing_status(e)=='READY' and tuple(event_attributes(e).get(k) for k in ('date','time','direction'))==(day,obs['time'],obs['direction']):same.append(e['id'])
    if conflicts:return 'HOLD_PHYSICAL_CONFLICT',sorted(conflicts)
    if same:return 'HOLD_POSSIBLE_DUPLICATE_DISTINCT_POSITION',sorted(same)
    return 'NEW_OCCURRENCE_VERIFIED_PENDING_APPLY',[]


def _gap_transitions(trace,current,receipt,req,bbox,state,attestation_sha):
    prior={g['gap_id']:g for g in trace.get('gaps',[]) if g.get('gap_id')}
    current_gaps={g['gap_id']:g for g in current.get('gaps',[]) if g.get('gap_id')}
    claims={g['gap_id']:g for g in receipt.get('expected_gaps',[]) if g.get('gap_id')}
    output=[]
    for gid in req.get('gap_ids',[]):
        g=prior.get(gid);actual=current_gaps.get(gid);claim=claims.get(gid)
        prev=g.get('status') if g else 'UNMATERIALIZED_DIAGNOSTIC'
        proposed='HOLD_GAP_IDENTITY_OR_SCOPE'
        if g and g.get('status')=='DIAGNOSTIC_PROPOSED' and _same(_box(g.get('bbox')),bbox):
            proposed=state
        elif g and actual and claim and g.get('gap_fingerprint')==fingerprint(actual) and claim.get('gap_sha256',claim.get('gap_fingerprint'))==fingerprint(actual):
            # One request may intersect numerous gaps; only exact word/region
            # identity can support this gap, and status stays operationally OPEN.
            anchor=actual.get('anchor') or {};ab=anchor.get('boxes') or []
            if (actual.get('status')=='OPEN' and anchor.get('layout_revision')==current['geometry']['layout_revision']
                and _ids(anchor.get('word_indices'))==_ids(req.get('word_indices')) and len(ab)==1 and _same(_box(ab[0]),bbox)):
                proposed=state
            elif actual.get('status')!='OPEN':proposed='UNCHANGED_ALREADY_NONOPEN'
        if state=='ROW_DATE_VERIFIED_PENDING_APPLY' and g and g.get('kind')!='missing_daily_row':proposed='HOLD_ROW_DATE_ONLY_NOT_CLOCK_PROOF'
        output.append(dict(gap_id=gid,previous_status=prev,proposed_transition=proposed,
                           canonical_status=actual.get('status') if actual else None,
                           evidence_attestation_sha256=attestation_sha,receipt_sha256=receipt['receipt_sha256'],publication='none'))
    return output


def reanalyze_iteration(previous_trace,recovery_receipts,*,current_page,current_identity,prior_iteration,
                        verified_receipt_digests,trusted_attestations=None,previous_reanalysis=None,previous_reanalysis_sha256=None,verified_child_receipts=None):
    """Re-evaluate recovery evidence. Explicit caller trust maps are mandatory.

    verified_receipt_digests maps a raw verified receipt checksum to the exact
    normalized payload fingerprint. trusted_attestations maps a trusted
    independent visual ledger record fingerprint to that verified payload.
    verified_child_receipts maps the raw checksum to a separately verified
    general adapter receipt (including its original identity and policy).
    Do not populate those trust roots from arbitrary self-reported JSON.
    """
    trace=previous_trace;trust=trusted_attestations or {};child_receipts=verified_child_receipts or {}
    result=dict(schema=SCHEMA,status='HOLD',publication='none',canonical_changes=0,coverage_complete=False,
                receipt_decisions=[],searches=[],derived_hypotheses=[],gap_transitions=[],candidate_changes=[],stop_reasons=[])
    try:
        _need(isinstance(verified_receipt_digests,dict) and isinstance(trust,dict) and isinstance(recovery_receipts,(list,tuple)) and all(isinstance(r,dict) for r in recovery_receipts),'invalid_reanalysis_inputs')
        base=_verify_prior(trace,current_page,current_identity,prior_iteration)
        candidates=_index(trace.get('candidates',[]),'candidate_id');searches=_index(trace.get('searches',[]),'search_id')
        requests=_index(prior_iteration.get('recovery_requests',[]),'request_id')
        result.update(identity=base,prior_output_digest=prior_iteration['output_digest'],prior_iteration=prior_iteration['iteration'],
                      prior_job_id=prior_iteration['job_id'])
        if previous_reanalysis:
            _need(_sha(previous_reanalysis_sha256) and previous_reanalysis_sha256==previous_reanalysis.get('output_digest'),'previous_reanalysis_trust_pin')
            _need(previous_reanalysis.get('identity')==base and previous_reanalysis.get('prior_output_digest')==prior_iteration['output_digest'],'previous_reanalysis_changed')
            _need(fingerprint({k:v for k,v in previous_reanalysis.items() if k!='output_digest'})==previous_reanalysis.get('output_digest'),'previous_reanalysis_digest')
            result['previous_reanalysis_digest']=previous_reanalysis['output_digest']
    except (ValueError,TypeError,KeyError,AttributeError) as exc:
        result['stop_reasons'].append(str(exc));result['output_digest']=fingerprint(result);return result
    by_receipt=defaultdict(list)
    for digest,att in trust.items():
        if isinstance(att,dict) and _sha(digest) and fingerprint(att)==digest:
            by_receipt[att.get('receipt_sha256')].append((digest,att))
    def append_search(decision):
        if decision.get('search_ids'):
            result['searches'].append(dict(kind='regional_recovery_reanalysis',receipt_sha256=decision['receipt_sha256'],
              search_id=fingerprint([prior_iteration['output_digest'],decision['receipt_sha256'],decision.get('searched_bbox')]),coordinate_space=SPACE,
              predecessor_search_ids=decision['search_ids'],expected_bbox=decision.get('expected_bbox'),search_bbox=decision.get('searched_bbox'),
              observed_bbox=decision.get('observed_region_bbox'),status=decision['status'],
              candidate_ids=decision.get('candidate_ids',[]),word_indices=decision.get('word_indices',[]),reason=decision.get('reason'),
              confidence=dict(ocr=decision.get('ocr_proof_status'),semantic=decision['status'],coverage=None),
              coverage_confidence=None,proposed_strategy='REVIEW_AND_ADMIT_INDEPENDENT_EVIDENCE' if 'VERIFIED_PENDING_APPLY' in decision['status'] else 'KEEP_OPEN_OR_REVIEW'))
    # Duplicate raw checksum with contradictory normalized shapes is isolated.
    grouped=defaultdict(list)
    for r in recovery_receipts:grouped[r.get('receipt_sha256')].append(r)
    states=defaultdict(list)
    for receipt_sha,rr in sorted(grouped.items(),key=lambda x:str(x[0])):
        decision=dict(receipt_sha256=receipt_sha,status='HOLD',publication='none')
        result['receipt_decisions'].append(decision)
        hypothesis_start=len(result['derived_hypotheses'])
        try:
            _need(_sha(receipt_sha) and len({fingerprint(r) for r in rr})==1 and verified_receipt_digests.get(receipt_sha)==fingerprint(rr[0]),'receipt_unverified_or_conflicting')
            receipt=rr[0];child_raw=child_receipts.get(receipt_sha);req,bbox,binding=_bind_receipt(receipt,base,prior_iteration,trace,requests,candidates,searches,current_page['geometry'],current=current_page,child_raw=child_raw)
            search_list=[searches[i] for i in req['search_ids']]
            decision.update(binding=binding,request_id=req.get('request_id'),candidate_ids=req.get('candidate_ids',[]),search_ids=req['search_ids'],
                            expected_bbox=bbox,searched_bbox=bbox,observed_region_bbox=None,word_indices=req.get('word_indices',[]),receipt_normalized_digest=fingerprint(receipt))
            evidence=receipt.get('evidence') or {};suggestion=evidence.get('suggested_event')
            decision['ocr_evidence_digest']=fingerprint(evidence)
            decision['ocr_proof_status']=evidence.get('proof_status','CORRELATED_OCR_OR_UNRESOLVED')
            if binding=='EXACT_DERIVED_CHILD_LINEAGE':
                decision['child_lineage']=req['child_lineage']
                _need(not by_receipt.get(receipt_sha),'child_attestation_requires_separate_admission_contract')
                reading,reading_state,current_ids=_derived_suggestion(current_page,child_raw,req)
                raw_status=child_raw.get('status','')
                if str(raw_status).startswith('HOLD'):
                    decision.update(status='HOLD_RECOVERY_PRECONDITION',reason=raw_status)
                elif reading_state:
                    decision.update(status=reading_state,reason='CORRELATED_OCR_NOT_INDEPENDENT_PHYSICAL_PROOF',ocr_suggestion=reading,current_event_ids=current_ids)
                    result['derived_hypotheses'].append(dict(kind='CLOCK_READING_REPRESENTED_HINT' if reading_state.startswith('REPRESENTED') else 'CLOCK_PROPOSAL',source='CORRELATED_OCR_ONLY',receipt_sha256=receipt_sha,status=reading_state,reading=reading,bbox=bbox,current_event_ids=current_ids))
                else:
                    decision.update(status='UNRESOLVED_RECOVERY',reason=raw_status or 'NO_SEMANTIC_READING_PROVEN')
                    result['derived_hypotheses'].append(dict(kind='REGION_READ_UNRESOLVED',receipt_sha256=receipt_sha,bbox=bbox,status='NO_SEMANTIC_READING_PROVEN',source='CORRELATED_OCR_ONLY'))
                for cid in req.get('candidate_ids',[]):states[cid].append(decision['status'])
                result['gap_transitions'].extend(_gap_transitions(trace,current_page,receipt,req,bbox,'UNCHANGED_PENDING_INDEPENDENT_PROOF',None))
                append_search(decision)
                continue
            if suggestion:
                # A reading suggested by correlated OCR is not yet a proven
                # date/clock/direction; preserve literal hint and original receipt.
                decision['ocr_suggestion']=suggestion
                result['derived_hypotheses'].append(dict(kind='CLOCK_PROPOSAL',source='CORRELATED_OCR_ONLY',receipt_sha256=receipt_sha,
                    status='PROPOSAL_NEEDS_INDEPENDENT_PROOF',reading=suggestion,bbox=bbox))
                if any(s['kind']=='hypothesized_missing_row' for s in search_list):
                    result['derived_hypotheses'].append(dict(kind='DAILY_ROW_DATE_PROPOSAL',source='UNVERIFIED_EXPECTATION_AND_CORRELATED_OCR',
                      receipt_sha256=receipt_sha,status='PROPOSAL_NEEDS_INDEPENDENT_PROOF',expected_date=suggestion.get('date') if isinstance(suggestion,dict) else None,bbox=bbox))
            hypothesis_start=len(result['derived_hypotheses'])
            att_entries=by_receipt.get(receipt_sha,[])
            if not att_entries:
                decision['status']='PROPOSAL_NEEDS_INDEPENDENT_PROOF' if suggestion else 'UNRESOLVED_RECOVERY'
                decision['reason']='OCR_AGREEMENT_OR_NO_READING_IS_NOT_PHYSICAL_PROOF'
                if not suggestion:result['derived_hypotheses'].append(dict(kind='REGION_READ_UNRESOLVED',receipt_sha256=receipt_sha,bbox=bbox,status='NO_SEMANTIC_READING_PROVEN',source='CORRELATED_OCR_ONLY'))
                for cid in req.get('candidate_ids',[]):states[cid].append(decision['status'])
                result['gap_transitions'].extend(_gap_transitions(trace,current_page,receipt,req,bbox,'UNCHANGED_PENDING_INDEPENDENT_PROOF',None))
                append_search(decision)
                continue
            _need(len(att_entries)==1 and binding=='EXACT_REQUEST_LINEAGE','attestation_not_unique_or_legacy_lineage')
            att_sha,att=att_entries[0];_attestation(att,base,receipt,req,bbox,prior_iteration)
            page_state=(current_page.get('quality')or{}).get('functional_state')
            _need(page_state not in ('EXCLUDED','NON_ATTENDANCE','BLOCKED','CLOSED_WITH_LIMITATIONS'),'page_excluded_or_physically_limited')
            outcome=att['outcome'];decision['attestation_sha256']=att_sha
            if outcome=='UNREADABLE':
                decision.update(status='HOLD_PHYSICAL_LIMITATION',reason='INDEPENDENT_REVIEW_UNREADABLE')
            elif outcome=='PHYSICAL_EMPTY':
                _need(att.get('blank_region') is True and not att.get('observations'),'absence_not_explicitly_verified')
                # Do not discard an existing represented event simply because
                # another receipt called its region empty.
                conflicting=[e['id'] for e in current_page.get('entities',[]) if e['type']=='event' and not e.get('excluded') and
                    (any(_overlap(bbox,_box(b)) for b in (e.get('anchor') or {}).get('boxes',[]) if (e.get('anchor') or {}).get('layout_revision')==base['layout_revision'])
                     or _overlap(bbox,_box((e.get('observed_position') or {}).get('bbox'))))]
                _need(not conflicting,'empty_conflicts_existing_event')
                decision.update(status='PHYSICAL_EMPTY_VERIFIED_PENDING_APPLY',reason='EXPLICIT_VISUAL_BLANK_REGION_ONLY_NOT_WHOLE_PAGE')
                result['derived_hypotheses'].append(dict(kind='PHYSICAL_EMPTY_REGION',status=decision['status'],bbox=bbox,attestation_sha256=att_sha))
            else:
                # One physical row per accepted request; multiple row/date
                # matches are not silently resolved from an ordering heuristic.
                expected={s.get('expected_date') for s in search_list if s.get('expected_date')}
                _need(len(expected)<=1,'multiple_expected_dates')
                expected_day=next(iter(expected),None)
                bound=[r for s in search_list if (r:=_bound_row(current_page,trace,s))]
                row_ids={r['row_id'] for r in bound}
                _need(len(row_ids)<=1,'multiple_bound_rows')
                row=bound[0] if bound else None
                printed=_proof_date(att.get('date_proof'),expected_day)
                if att.get('date_proof') is not None:_need(printed is not None,'printed_date_conflict')
                day=(row or {}).get('date') or printed
                _need(day and (not printed or printed==day),'date_not_independently_bound')
                if not row:
                    _need(any(s['kind']=='hypothesized_missing_row' for s in search_list) and printed==day and
                          _inside(_box(att.get('row_bbox')),bbox) and _inside(_box(att.get('date_proof',{}).get('date_bbox')),bbox),'missing_row_not_independently_verified')
                    result['derived_hypotheses'].append(dict(kind='DAILY_ROW_AND_DATE',date=day,bbox=att['row_bbox'],
                         status='VERIFIED_PENDING_APPLY',source='INDEPENDENT_VISUAL',attestation_sha256=att_sha))
                else:result['derived_hypotheses'].append(dict(kind='EXISTING_ROW_DATE_BINDING',**row,status='KNOWN_PREDECESSOR_ROW'))
                observations=att.get('observations') or []
                _need(isinstance(observations,list) and (bool(observations) or (outcome=='ROW' and not row)),'clock_evidence_missing')
                _need(outcome=='ROW' or att.get('all_visible_punches_transcribed') is True,'incomplete_visual_clock_inventory')
                intervals=[];outcomes=[]
                for obs in observations:
                    _need(obs.get('kind')=='CLOCK' and _inside(_box(obs.get('bbox')),bbox),'clock_observation_scope')
                    literal=explicit_clock(obs.get('printed_literal',''),exact=True)
                    _need(literal and literal[3],'clock_direction_or_time_not_explicit')
                    direction,h,m,_=literal;clock=f'{h:02}:{m:02}'
                    _need(obs.get('direction',direction)==direction and obs.get('time',clock)==clock,'clock_derived_value_conflict')
                    _need(not any(_overlap(obs['bbox'],b) for b in intervals),'overlapping_clock_observations')
                    intervals.append(obs['bbox'])
                    observed=dict(obs,direction=direction,time=clock)
                    event_state,eids=_event_match(current_page,observed,req,search_list[0],day)
                    outcomes.append(event_state)
                    result['derived_hypotheses'].append(dict(kind='CLOCK_OCCURRENCE',date=day,time=clock,direction=direction,
                      bbox=obs['bbox'],word_indices=obs.get('word_indices',[]),row_id=row['row_id'] if row else None,
                      literal=obs['printed_literal'],status=event_state,current_event_ids=eids,attestation_sha256=att_sha,receipt_sha256=receipt_sha))
                if intervals:decision['observed_region_bbox']=[min(b[0]for b in intervals),min(b[1]for b in intervals),max(b[2]for b in intervals),max(b[3]for b in intervals)]
                if any(s.startswith('HOLD') for s in outcomes):
                    decision.update(status='HOLD_CONFLICTING_EXISTING_OCCURRENCE',reason='AT_LEAST_ONE_CLOCK_REQUIRES_CONFLICT_REVIEW')
                else:
                    decision.update(status='SEMANTIC_EVIDENCE_VERIFIED_PENDING_APPLY' if observations else 'ROW_DATE_VERIFIED_PENDING_APPLY',reason='INDEPENDENT_VISUAL_CLOCK_OR_ROW_EVIDENCE')
                decision['clock_states']=outcomes
            for cid in req.get('candidate_ids',[]):states[cid].append(decision['status'])
            result['gap_transitions'].extend(_gap_transitions(trace,current_page,receipt,req,bbox,decision['status'],att_sha))
        except (ValueError,KeyError,TypeError,AttributeError,IndexError) as exc:
            del result['derived_hypotheses'][hypothesis_start:]
            decision.update(status='HOLD',reason=str(exc))
            for cid in decision.get('candidate_ids',[]):states[cid].append('HOLD')
        append_search(decision)
    # Preserve individual proof obligations but provide a conservative rollup
    # when several receipts intersect the same gap. Pending verified evidence
    # cannot be mistaken for an operational closure.
    gap_groups=defaultdict(list)
    for transition in result['gap_transitions']:gap_groups[transition['gap_id']].append(transition)
    result['gap_transition_rollup']=[]
    for gid,items in sorted(gap_groups.items()):
        kinds={x['proposed_transition'] for x in items}
        result['gap_transition_rollup'].append(dict(gap_id=gid,proposed_transition=next(iter(kinds)) if len(kinds)==1 else 'HOLD_MULTIPLE_RECEIPT_EVIDENCE',
             canonical_unchanged=True,receipt_sha256s=sorted({x['receipt_sha256'] for x in items})))
    previous_cand={x['candidate_id']:x for x in (previous_reanalysis or {}).get('candidate_changes',[])}
    for cid,c in sorted(candidates.items()):
        before='REPRESENTED' if (c.get('disposition') or {}).get('covered') else 'UNRESOLVED'
        if cid in previous_cand:before=previous_cand[cid]['next_state']
        outcomes=states.get(cid,[])
        verified={s for s in outcomes if 'VERIFIED_PENDING_APPLY' in s}
        if len(verified)==1 and len(set(outcomes))==1:after=next(iter(verified))
        elif outcomes and all(s in ('REPRESENTED_PHYSICAL_HINT','REPRESENTED_TUPLE_HINT') for s in outcomes):
            after=before if before=='REPRESENTED' else 'REPRESENTED_HINT_PENDING_INDEPENDENT_PROOF'
        elif outcomes:after='HOLD_OR_PROPOSAL_PENDING'
        else:after=before
        result['candidate_changes'].append(dict(candidate_id=cid,previous_state=before,next_state=after,
                                                receipt_states=outcomes,canonical_unchanged=True))
    result['coverage_comparison']=dict(previous_candidate_states=dict(Counter(x['previous_state']for x in result['candidate_changes'])),
        next_candidate_states=dict(Counter(x['next_state']for x in result['candidate_changes'])),canonical_coverage_changed=False,
        confidence=None,reason='PROPOSAL_AND_INDEPENDENT_EVIDENCE_DO_NOT_MEASURE_PAGE_COMPLETENESS')
    result['status']='REANALYZED_EVIDENCE_ONLY'
    result['output_digest']=fingerprint(result)
    return result
