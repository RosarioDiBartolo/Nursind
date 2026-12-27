"""Bounded virtual Analyze Documents controller; no I/O, OCR or publication.

A caller takes a sealed state and a bounded batch of independently verified
normalized receipts. A new stage is issued only after new admissible evidence.
The virtual view never replaces canonical Parsed/Effective or their sources.
"""
from collections import Counter, defaultdict
from copy import deepcopy
from datetime import date,timedelta

from core.documents.ocr_recovery_policy import explicit_clock
from core.integration.revision_values import event_attributes
from core.pipeline.fingerprints import fingerprint
from core.semantic.models import event_pairing_status
from core.workspace.analysis_expectations import evaluate_page
from core.workspace.analysis_reanalysis import (
    SPACE, TRACE_FIELDS, _attestation, _bind_receipt, _box, _ids, _index, _inside,
    _need, _norm, _overlap, _proof_date, _same, _sha, _verify_prior, reanalyze_iteration,
)

SCHEMA='nursind.analysis_iteration_controller.v1'
OPEN='WAITING_FOR_NEW_EVIDENCE'
VERIFIED={'SEMANTIC_EVIDENCE_VERIFIED_PENDING_APPLY','ROW_DATE_VERIFIED_PENDING_APPLY','PHYSICAL_EMPTY_VERIFIED_PENDING_APPLY'}


def _seal(state):
    result={k:v for k,v in state.items() if k!='state_sha256'}
    result['state_sha256']=fingerprint(result)
    return result


def _state_ok(state, pin):
    _need(isinstance(state,dict) and state.get('schema')==SCHEMA and _sha(pin)
          and pin==state.get('state_sha256') and fingerprint({k:v for k,v in state.items() if k!='state_sha256'})==pin,'controller_state_seal')


def _region_key(identity,bbox,words):
    return fingerprint([identity['source_digest'],identity['layout_revision'],list(bbox),_ids(words)])


def _physical_key(identity,bbox):
    # Physical region independent of candidate/word aliases: no reread for
    # alternate logical labels on the exact same crop.
    return fingerprint([identity['source_digest'],identity['layout_revision'],[round(v,8) for v in bbox]])


def _source_scope(identity,parsed,effective,current_identity):
    _need(identity['canonical_parsed_sha256']==fingerprint(parsed) and identity['page_sha']==fingerprint(effective),'canonical_page_changed')
    _need(identity['predecessor']==current_identity.get('predecessor') and all(current_identity.get(k)==identity[k] for k in ('source_digest','layout_revision','page_sha')),'canonical_predecessor_changed')


def start_controller(parsed_page,effective_page,initial_trace,initial_lineage,current_identity,*,max_passes=3,max_receipts=30,max_regions=20):
    """Start from exact original sidecar iteration; no work executed."""
    _need(type(max_passes) is int and 1<=max_passes<=10 and type(max_receipts) is int and 1<=max_receipts<=200 and
          type(max_regions) is int and 1<=max_regions<=200,'controller_budget')
    base=_verify_prior(initial_trace,effective_page,current_identity,initial_lineage)
    base['canonical_parsed_sha256']=fingerprint(parsed_page)
    _need(base['canonical_parsed_sha256']==base['predecessor']['parsed_sha256'],'canonical_parsed_changed')
    requests=initial_lineage.get('recovery_requests',[])
    return _seal(dict(schema=SCHEMA,identity=base,initial_output_digest=initial_lineage['output_digest'],
          status=OPEN,stop_reason=None,budget=dict(max_passes=max_passes,max_receipts=max_receipts,max_regions=max_regions),
          passes=0,receipts_consumed=0,new_regions_issued=0,attempted_regions=[],accepted_proof_ids=[],accepted_proof_keys=[],
          seen_evidence_keys=[],issued_regions=sorted({_physical_key(base,r['bbox']) for r in requests if _box(r.get('bbox'))}),
          virtual_rows=[],virtual_clocks=[],virtual_empty_regions=[],history=[],
          lineage_archive=[dict(trace=deepcopy(initial_trace),lineage=deepcopy(initial_lineage))],
          active_output_digest=initial_lineage['output_digest'],next_requests=deepcopy(requests),
          canonical_changes=0,publication='none',coverage_complete=False))


def _event_key(h):
    return (h.get('date'),h.get('time'),h.get('direction'))


def _row_parent(base,current,h):
    rid=h.get('row_id')
    if not rid:return None
    rows=[e for e in current.get('entities',[]) if e['id']==rid and e['type']=='daily_row' and not e.get('excluded')]
    if len(rows)!=1:return None
    anchor=rows[0].get('anchor') or {}
    dates=[d for d in current.get('entities',[]) if d.get('parent_id')==rid and d['type']=='date' and not d.get('excluded')]
    if (anchor.get('layout_revision')!=base['layout_revision'] or len(anchor.get('line_ids',[]))!=1 or len(dates)!=1 or
        dates[0].get('value',{}).get('date')!=h.get('date') or dates[0].get('value',{}).get('weekday_mismatch')):return None
    return rows[0],anchor['line_ids'][0]


def _virtual_event(base,current,h):
    """Materialize only exact known canonical-row visual clock as virtual READY.

    A new virtual row and its clocks are kept in a separate overlay registry:
    no invented frozen token/anchor/date entity is injected into parser evidence.
    """
    parent=_row_parent(base,current,h)
    if not parent:return None
    row,line=parent;b=_box(h['bbox']);ids=h.get('word_indices') or []
    if not b:return None
    geom=current['geometry'];layout=current['integration_context']['spatial_context']
    words={w['word_index']:w for w in layout.get('words',[])}
    if ids and all(i in words and words[i].get('line_id')==line for i in ids):
        boxes=[_norm([words[i][k]for k in ('x0','y0','x1','y1')],geom)for i in ids]
        if all(boxes):
            union=[min(v[0]for v in boxes),min(v[1]for v in boxes),max(v[2]for v in boxes),max(v[3]for v in boxes)]
        else:union=None
    else:boxes=[];union=None
    if _same(union,b):
        anchor=dict(layout_revision=base['layout_revision'],line_ids=[line],word_indices=ids,boxes=boxes,method='tokens')
    else:
        # Exact visual box only, no fake frozen tokens. Coverage's direct_bbox
        # branch requires the box itself to match a candidate exactly.
        anchor=dict(layout_revision=base['layout_revision'],line_ids=[line],word_indices=[],boxes=[b],method='direct_bbox')
    day=date.fromisoformat(h['date']);clock=h['time']
    timestamp=((day+timedelta(days=1)).isoformat()+' 00:00:00') if clock=='24:00' else day.isoformat()+' '+clock+':00'
    return dict(id='virtual-event:'+fingerprint([base['source_digest'],h['bbox'],h['date'],clock,h['direction']]),
        type='event',page_ref=base['ref'],parent_id=row['id'],anchor=anchor,observed_position=dict(bbox=b),
        provenance=dict(origin='analysis_virtual_independent_evidence',attestation_sha256=h['attestation_sha256']),
        value=dict(date=h['date'],event_time_hhmm=clock,event_kind=h['direction'],event_ts=timestamp,extraction_status='RESOLVED',pairing_status='READY'),
        analysis_virtual=True)


def virtual_projection(state,parsed_page,effective_page,current_identity):
    """Return copy-only projected view and explicit overlay registry."""
    base=state['identity'];_source_scope(base,parsed_page,effective_page,current_identity)
    clone=deepcopy(effective_page);entity_ids={e['id'] for e in clone.get('entities',[])}
    added=[]
    for h in state['virtual_clocks']:
        event=_virtual_event(base,effective_page,h)
        if event and event['id'] not in entity_ids:
            added.append(event);entity_ids.add(event['id'])
    clone['entities']+=added
    # Only new events are appended, not replaced. It is not a canonical
    # composition or a claim that the source has been edited.
    _need(clone['entities'][:len(effective_page['entities'])]==effective_page['entities'] and
          clone['gaps']==effective_page['gaps'] and clone.get('entity_revisions')==effective_page.get('entity_revisions'),'virtual_projection_mutated_original')
    registry=dict(rows=deepcopy(state['virtual_rows']),clocks=deepcopy(state['virtual_clocks']),
                  empty_regions=deepcopy(state['virtual_empty_regions']))
    return dict(projected_effective=clone,virtual_overlay=registry,projected_effective_sha256=fingerprint(clone),
                virtual_projection_sha256=fingerprint([fingerprint(clone),registry]),original_effective_sha256=base['page_sha'],
                canonical_changes=0)


def _add_hypothesis(state,h,attestation_sha,receipt_sha,current_page):
    """Add only new physically distinct verified evidence, no value dedup."""
    kind=h['kind'];b=_box(h.get('bbox'))
    if not b:return False
    record=deepcopy(h);record['attestation_sha256']=attestation_sha;record['receipt_sha256']=receipt_sha
    if kind=='DAILY_ROW_AND_DATE':
        # A purported missing row must not create another occurrence on top
        # of an already represented canonical daily row/date.
        for e in current_page.get('entities',[]):
            if e.get('excluded'):continue
            if e['type']=='date':
                _need(e.get('value',{}).get('date')!=h['date'],'virtual_row_date_already_represented')
            if e['type']=='daily_row':
                a=e.get('anchor') or {}
                if a.get('layout_revision')==state['identity']['layout_revision']:
                    _need(not any(_overlap(b,_box(x)) for x in a.get('boxes',[])),'virtual_row_overlaps_canonical_row')
        for existing in state['virtual_rows']:
            if _overlap(b,_box(existing['bbox'])):
                _need(existing['date']==h['date'] and _same(b,_box(existing['bbox'])),'conflicting_virtual_row_evidence')
                return False
        record['virtual_row_id']='virtual-row:'+fingerprint([state['identity']['source_digest'],state['identity']['layout_revision'],b,h['date']])
        state['virtual_rows'].append(record);return True
    if kind=='CLOCK_OCCURRENCE' and h['status']=='NEW_OCCURRENCE_VERIFIED_PENDING_APPLY':
        for empty in state['virtual_empty_regions']:_need(not _overlap(b,_box(empty['bbox'])),'clock_conflicts_virtual_empty')
        for existing in state['virtual_clocks']:
            if _overlap(b,_box(existing['bbox'])):
                _need(_same(b,_box(existing['bbox'])) and _event_key(existing)==_event_key(h),'conflicting_virtual_clock_evidence')
                return False
        if not record.get('row_id'):
            rows=[r for r in state['virtual_rows'] if r['date']==record.get('date') and _inside(b,_box(r['bbox']))]
            _need(len(rows)==1,'unbound_virtual_clock_row')
            record['row_id']=rows[0]['virtual_row_id']
        state['virtual_clocks'].append(record);return True
    if kind=='PHYSICAL_EMPTY_REGION':
        for c in state['virtual_clocks']:_need(not _overlap(b,_box(c['bbox'])),'empty_conflicts_virtual_clock')
        if any(_same(b,_box(r['bbox'])) for r in state['virtual_empty_regions']):return False
        state['virtual_empty_regions'].append(record);return True
    return False


def _find_lineage(state,receipt):
    t=receipt.get('trace')
    if not t:return state['lineage_archive'][0] # legacy only original
    matches=[x for x in state['lineage_archive'] if x['lineage']['output_digest']==t.get('output_digest')]
    return matches[0] if len(matches)==1 else None


def _trusted_attestation(receipt,attestations):
    matches=[(sha,a) for sha,a in attestations.items() if _sha(sha) and isinstance(a,dict) and
             fingerprint(a)==sha and a.get('receipt_sha256')==receipt.get('receipt_sha256')]
    return matches


def _virtual_child(state,receipt,initial,current_page,receipt_trust,attestations):
    """A later lane ROI can rely on an exact previously verified virtual row.

    It still requires a new independent visual clock (or blank) proof. This
    narrower region does not need to encompass the entire original new row.
    """
    trace=initial['trace'];prior=initial['lineage'];base={k:state['identity'][k] for k in ('lot','ref','source_digest','layout_revision','page_sha','predecessor')}
    decision=dict(receipt_sha256=receipt.get('receipt_sha256'),status='HOLD',publication='none')
    hypotheses=[]
    try:
        _need(receipt_trust.get(receipt['receipt_sha256'])==fingerprint(receipt),'receipt_unverified_or_conflicting')
        req,bbox,binding=_bind_receipt(receipt,base,prior,trace,_index(prior['recovery_requests'],'request_id'),
                                       _index(trace['candidates'],'candidate_id'),_index(trace['searches'],'search_id'),current_page['geometry'])
        _need(binding=='EXACT_REQUEST_LINEAGE' and req.get('kind')=='VIRTUAL_ROW_LANE','virtual_child_request_binding')
        rows=[r for r in state['virtual_rows'] if r['virtual_row_id']==req.get('virtual_row_id') and
              fingerprint(r)==req.get('virtual_row_sha256') and _inside(bbox,_box(r['bbox']))]
        _need(len(rows)==1,'inherited_row_evidence_changed')
        row=rows[0]
        decision.update(binding=binding,request_id=req['request_id'],search_ids=req['search_ids'],candidate_ids=req['candidate_ids'],
                        expected_bbox=bbox,searched_bbox=bbox,observed_region_bbox=None,word_indices=req['word_indices'],virtual_row_id=row['virtual_row_id'])
        ats=_trusted_attestation(receipt,attestations)
        if not ats:
            suggestion=(receipt.get('evidence') or {}).get('suggested_event')
            decision.update(status='PROPOSAL_NEEDS_INDEPENDENT_PROOF' if suggestion else 'UNRESOLVED_RECOVERY',
                            reason='CORRELATED_OCR_NOT_INDEPENDENT_PROOF',ocr_suggestion=suggestion)
            return decision,hypotheses
        _need(len(ats)==1,'attestation_not_unique')
        sha,att=ats[0];_attestation(att,base,receipt,req,bbox,prior)
        _need((current_page.get('quality')or{}).get('functional_state') not in ('EXCLUDED','NON_ATTENDANCE','BLOCKED','CLOSED_WITH_LIMITATIONS'),'page_excluded_or_physically_limited')
        if att.get('date_proof') is not None:_need(_proof_date(att['date_proof'],row['date'])==row['date'],'inherited_row_date_conflict')
        _need(att.get('inherited_row_attestation_sha256')==row['attestation_sha256'] and
              att.get('inherited_virtual_row_sha256')==fingerprint(row),'inherited_row_attestation_changed')
        decision['attestation_sha256']=sha
        if att['outcome']=='UNREADABLE':
            decision.update(status='HOLD_PHYSICAL_LIMITATION',reason='CHILD_REGION_UNREADABLE');return decision,hypotheses
        if att['outcome']=='PHYSICAL_EMPTY':
            _need(att.get('blank_region') is True and not att.get('observations'),'absence_not_explicitly_verified')
            _need(not any(_overlap(bbox,_box(c['bbox'])) for c in state['virtual_clocks']),'empty_conflicts_virtual_clock')
            for e in current_page.get('entities',[]):
                if e['type']!='event' or e.get('excluded'):continue
                a=e.get('anchor') or {};boxes=a.get('boxes',[]) if a.get('layout_revision')==base['layout_revision'] else []
                _need(not any(_overlap(bbox,_box(b)) for b in boxes) and
                      not _overlap(bbox,_box((e.get('observed_position') or {}).get('bbox'))),'empty_conflicts_canonical_clock')
            hypotheses.append(dict(kind='PHYSICAL_EMPTY_REGION',status='PHYSICAL_EMPTY_VERIFIED_PENDING_APPLY',bbox=bbox,attestation_sha256=sha))
            decision.update(status='PHYSICAL_EMPTY_VERIFIED_PENDING_APPLY',reason='EXPLICIT_VISUAL_BLANK_CHILD_ROI')
        else:
            _need(att['outcome']=='EVENTS' and att.get('all_visible_punches_transcribed') is True and bool(att.get('observations')),'clock_observation_incomplete')
            boxes=[]
            for o in att['observations']:
                _need(o.get('kind')=='CLOCK' and _inside(_box(o.get('bbox')),bbox) and
                      set(o.get('word_indices')or[])<=set(req.get('word_indices')or[]),'clock_observation_scope')
                literal=explicit_clock(o.get('printed_literal',''),exact=True)
                _need(literal and literal[3],'clock_direction_or_time_not_explicit')
                direction,h,m,_=literal;clock=f'{h:02}:{m:02}'
                _need(o.get('direction',direction)==direction and o.get('time',clock)==clock and o.get('date',row['date'])==row['date'],'clock_derived_value_conflict')
                _need(not any(_overlap(o['bbox'],b)for b in boxes),'overlapping_child_clock_observation')
                boxes.append(o['bbox'])
                # Canonical existing event or possible timestamp duplicate is
                # conservatively held even in a newly proven row.
                for e in current_page.get('entities',[]):
                    if e['type']!='event' or e.get('excluded'):continue
                    a=e.get('anchor') or {};actual_boxes=a.get('boxes',[]) if a.get('layout_revision')==base['layout_revision'] else []
                    _need(not any(_overlap(o['bbox'],_box(b))for b in actual_boxes) and
                          not _overlap(o['bbox'],_box((e.get('observed_position') or {}).get('bbox'))),'child_clock_conflicts_canonical')
                    _need(event_pairing_status(e)!='READY' or tuple(event_attributes(e)[k]for k in ('date','time','direction'))!=(row['date'],clock,direction),'child_clock_possible_duplicate')
                hypotheses.append(dict(kind='CLOCK_OCCURRENCE',date=row['date'],time=clock,direction=direction,
                    row_id=row['virtual_row_id'],bbox=o['bbox'],word_indices=o.get('word_indices',[]),literal=o['printed_literal'],
                    status='NEW_OCCURRENCE_VERIFIED_PENDING_APPLY',attestation_sha256=sha,receipt_sha256=receipt['receipt_sha256']))
            decision.update(status='SEMANTIC_EVIDENCE_VERIFIED_PENDING_APPLY',reason='EXPLICIT_VISUAL_CLOCK_AND_EXACT_INHERITED_ROW_DATE')
        return decision,hypotheses
    except (ValueError,TypeError,KeyError,AttributeError,IndexError) as exc:
        decision.update(status='HOLD',reason=str(exc));return decision,[]


def _stage_items(trace,requests):
    items=[]
    for field in TRACE_FIELDS:
        if trace.get(field) is not None:items.append((field,trace[field]))
    for field in ('candidates','gaps'):items.extend((field,item)for item in trace.get(field,[]))
    items.extend(('recovery_request',r)for r in requests)
    return sorted({fingerprint([kind,payload])for kind,payload in items})


def _next_trace(state,projected,evaluation):
    """Build new request trace on canonical identity plus explicit virtual hash.

    The raw projected evaluator output has a different Effective digest. The
    request trace names the original canonical page (what recovery reads) AND
    the exact virtual projection (why the new expectation exists).
    """
    base=state['identity'];trace=deepcopy(evaluation)
    trace['identity']=dict(trace['identity'],effective_sha256=base['page_sha'],parsed_sha256=base['canonical_parsed_sha256'],
                           virtual_projection_sha256=projected['virtual_projection_sha256'],
                           projected_effective_sha256=projected['projected_effective_sha256'])
    trace['virtual_request_trace']=True
    # Existing monthly detector may rediscover prior missing row in canonical
    # OCR; virtual overlay proves a row hypothesis, not a canonical replacement.
    lanes=trace['hypotheses'].get('columns',[])
    pending=[]
    for r in state['virtual_rows']:
        trace['hypotheses']['rows'].append(dict(row_id=r['virtual_row_id'],date=r['date'],bbox=r['bbox'],date_bound=True,
             witness_kind='VIRTUAL_INDEPENDENT_VISUAL_ROW_DATE',attestation_sha256=r['attestation_sha256'],bbox_hypothesized=False,virtual_only=True))
        row_box=_box(r['bbox'])
        if not row_box:continue
        rowid=r['virtual_row_id']
        for lane in lanes:
            if lane.get('support') not in ('header_plus_peer','repeated_explicit_lane') or not lane.get('bounds_x'):continue
            if len(set(lane.get('peer_lines',[])))<3:continue
            b=_box([max(row_box[0],lane['bounds_x'][0]),row_box[1],min(row_box[2],lane['bounds_x'][1]),row_box[3]])
            if not b:continue
            if any(_overlap(b,_box(c['bbox'])) for c in state['virtual_clocks'] if c.get('row_id')==rowid):continue
            if any(_inside(b,_box(e['bbox'])) for e in state['virtual_empty_regions']):continue
            cid=fingerprint([rowid,lane['lane_id'],b,'virtual_lane'])
            sid=fingerprint([cid,'virtual_search']);wordids=[]
            c=dict(candidate_id=cid,kind='VIRTUAL_ROW_LANE_SEARCH',origin='VERIFIED_VIRTUAL_ROW_PLUS_EXISTING_LANE',
                   line_id=None,expected_date=r['date'],word_indices=wordids,bbox=b,lane_id=lane['lane_id'],
                   possible_direction=lane.get('direction'),possible_clock_cores=[],disposition=dict(priority='TARGETED',covered=False))
            s=dict(search_id=sid,kind='virtual_row_lane',line_id=None,row_id=rowid,expected_date=r['date'],lane_id=lane['lane_id'],
                   expected_bbox=b,search_bbox=b,observed_bbox=None,recovery_bbox=b,recovery_bboxes=[b],word_indices=wordids,
                   candidate_ids=[cid],gap_ids=[],event_ids=[],status='NEW_EXPECTED_VIRTUAL_ROW_LANE_NOT_SEARCHED',
                   reason='INDEPENDENT_ROW_DATE_AND_EXISTING_LANE_PEERS',coordinate_space=SPACE,
                   proposed_strategies=['TARGETED_INK_OR_VISUAL_CHECK_BEFORE_OCR'],confidence=dict(ocr=None,semantic='VIRTUAL_ROW_BOUND',coverage=None))
            trace['candidates'].append(c);trace['searches'].append(s)
            pending.append(dict(request_id=_region_key(base,b,wordids),kind='VIRTUAL_ROW_LANE',source_digest=base['source_digest'],
                layout_revision=base['layout_revision'],bbox=b,word_indices=wordids,candidate_ids=[cid],search_ids=[sid],gap_ids=[],
                reason_codes=[s['reason']],proposed_strategies=s['proposed_strategies'],virtual_row_id=rowid,
                virtual_row_sha256=fingerprint(r),state='PROPOSAL_ONLY'))
    # Existing detector candidates: retain only exact candidate ROI and its
    # own typed word set. Never infer all row words are the target.
    bycand={c['candidate_id']:c for c in trace['candidates']}
    prior_trace=next(x['trace']for x in state['lineage_archive'] if x['lineage']['output_digest']==state['active_output_digest'])
    prior_cand={c['candidate_id']:c for c in prior_trace['candidates']}
    for s in trace['searches']:
        if s['kind']!='expected_punch_lane':continue
        for cid in s.get('candidate_ids',[]):
            c=bycand.get(cid)
            if not c or c.get('kind')!='suspected_unrecognized_punch':continue
            d=c.get('disposition') or {}
            if d.get('covered') or d.get('priority') not in ('HIGH','REUSE_ROI'):continue
            # A pre-existing unrelated eligible candidate is not newly
            # revealed by this virtual iteration. It belongs to the initial
            # request inventory, not an automatic fresh recovery pass.
            old=prior_cand.get(cid)
            if old:
                before=old.get('disposition') or {}
                if not before.get('covered') and before.get('priority') in ('HIGH','REUSE_ROI'):continue
            b=_box(c.get('bbox'));words=c.get('word_indices',[])
            if not b or not words:continue
            if not (_inside(b,_box(s.get('search_bbox'))) or any(_same(b,_box(x)) for x in s.get('recovery_bboxes',[]))):continue
            if any(_inside(b,_box(e['bbox'])) for e in state['virtual_empty_regions']):continue
            pending.append(dict(request_id=_region_key(base,b,words),source_digest=base['source_digest'],layout_revision=base['layout_revision'],
                bbox=b,word_indices=words,candidate_ids=[cid],search_ids=[s['search_id']],gap_ids=d.get('existing_gap_ids',[]),
                reason_codes=[s.get('reason')],proposed_strategies=[c.get('proposed_strategy','TARGETED_REVIEW')],state='PROPOSAL_ONLY'))
    issued=set(state['issued_regions']);attempted=set(state['attempted_regions']);seen=set();fresh=[]
    for req in pending:
        key=_physical_key(base,req['bbox'])
        if key in issued or key in attempted or key in seen:continue
        seen.add(key);fresh.append(req)
    return trace,fresh


def _seal_lineage(state,trace,requests,projection):
    original=state['lineage_archive'][0]['lineage']
    summary=dict(analysis_status='VIRTUAL_EXPECTATION_REEVALUATION',candidate_count=len(trace['candidates']),gap_count=len(trace['gaps']),
        recovery_request_count=len(requests),search_counts=dict(Counter(s['status']for s in trace['searches'])),
        virtual_projection_sha256=projection['virtual_projection_sha256'],previous_analysis_output_digest=state['active_output_digest'],
        coverage_complete=False,canonical_changes=0)
    ids=_stage_items(trace,requests)
    return dict(job_id='virtual-'+original['job_id'],lot=original['lot'],ref=original['ref'],iteration=state['passes']+1,
                summary=summary,evidence_ids=ids,output_digest=fingerprint(dict(summary=summary,evidence_ids=ids)),
                predecessor=state['identity']['predecessor'],recovery_requests=requests)


def advance_controller(state,*,expected_state_sha256,parsed_page,effective_page,current_identity,recovery_receipts,
                       verified_receipt_digests,trusted_attestations=None):
    """One bounded pure pass over receipts; returns a new independently sealed state."""
    _state_ok(state,expected_state_sha256)
    _need(state['status']==OPEN,'controller_already_stopped')
    _source_scope(state['identity'],parsed_page,effective_page,current_identity)
    base=state['identity'];new=deepcopy(state);trust=trusted_attestations or {};budget=state['budget']
    _need(isinstance(recovery_receipts,(list,tuple)) and isinstance(verified_receipt_digests,dict) and isinstance(trust,dict),'controller_receipt_scope')
    if state['passes']>=budget['max_passes'] or state['receipts_consumed']+len(recovery_receipts)>budget['max_receipts']:
        new.update(status='STOPPED',stop_reason='BUDGET_EXHAUSTED',next_requests=[]);return _seal(new)
    if not recovery_receipts:
        new.update(status='STOPPED',stop_reason='NO_NEW_EVIDENCE',next_requests=[]);return _seal(new)
    decisions=[];results=[];new_proofs=0;new_hypotheses=0;hard_hold=False;seen=set(state['seen_evidence_keys'])
    history=dict(pass_no=state['passes']+1,input_state_sha256=expected_state_sha256,receipt_decisions=decisions,reanalysis_results=results)
    # One physical batch is processed once. A delayed new independent
    # attestation is distinct evidence, not a second OCR request.
    groups=defaultdict(list)
    for r in recovery_receipts:
        if not isinstance(r,dict):hard_hold=True;continue
        groups[r.get('receipt_sha256')].append(r)
    for sha,rr in sorted(groups.items(),key=lambda z:str(z[0])):
        if not _sha(sha) or len({fingerprint(r) for r in rr})!=1 or verified_receipt_digests.get(sha)!=fingerprint(rr[0]):
            decisions.append(dict(receipt_sha256=sha,status='HOLD',reason='receipt_unverified_or_conflicting'));hard_hold=True;continue
        receipt=rr[0];ats=_trusted_attestation(receipt,trust)
        evkey=fingerprint([sha,sorted(a[0]for a in ats)])
        if evkey in seen:
            decisions.append(dict(receipt_sha256=sha,status='REPEATED_EVIDENCE_SKIPPED'));continue
        seen.add(evkey)
        region=receipt.get('region') or {};rb=_box(region.get('bbox_normalized')) or _norm(region.get('bbox'),effective_page['geometry'])
        if rb and _physical_key(base,rb) in new['attempted_regions'] and not any(a[0] not in new['accepted_proof_ids'] for a in ats):
            decisions.append(dict(receipt_sha256=sha,status='REPEATED_REGION_SKIPPED',reason='NO_NEW_INDEPENDENT_EVIDENCE'));continue
        lineage=_find_lineage(state,receipt)
        if lineage is None:
            decisions.append(dict(receipt_sha256=sha,status='HOLD',reason='receipt_prior_iteration_unknown'));hard_hold=True;continue
        trace=lineage['trace'];prior=lineage['lineage']
        reqs=prior.get('recovery_requests',[])
        trace_info=receipt.get('trace') or {}
        match=[r for r in reqs if fingerprint(r)==trace_info.get('request_sha256')]
        virtual_child=bool(len(match)==1 and match[0].get('kind')=='VIRTUAL_ROW_LANE')
        if virtual_child:
            decision,hypotheses=_virtual_child(new,receipt,lineage,effective_page,verified_receipt_digests,trust)
            decisions.append(decision)
        else:
            reanalysis=reanalyze_iteration(trace,[receipt],current_page=effective_page,current_identity=current_identity,
                  prior_iteration=prior,verified_receipt_digests=verified_receipt_digests,trusted_attestations=trust)
            results.append(reanalysis)
            if reanalysis['status']!='REANALYZED_EVIDENCE_ONLY' or len(reanalysis['receipt_decisions'])!=1:
                decisions.append(dict(receipt_sha256=sha,status='HOLD',reason='reanalyze_predecessor_or_trace_failed'));hard_hold=True;continue
            decision=reanalysis['receipt_decisions'][0];hypotheses=reanalysis['derived_hypotheses'];decisions.append(decision)
        if decision.get('searched_bbox') and decision.get('binding'):
            key=_physical_key(base,decision['searched_bbox'])
            if key not in new['attempted_regions']:new['attempted_regions'].append(key)
        status=decision['status'];att=decision.get('attestation_sha256')
        if status.startswith('HOLD'):
            hard_hold=True;continue
        if status not in VERIFIED or not _sha(att) or att in new['accepted_proof_ids']:continue
        # Atomic per-receipt projection: no partial virtual evidence after
        # conflicting new hypotheses. Existing virtual/canonical preserved.
        candidate=deepcopy(new)
        try:
            qty=0
            for hypothesis in hypotheses:
                if hypothesis.get('attestation_sha256')!=att:continue
                qty+=int(_add_hypothesis(candidate,hypothesis,att,sha,effective_page))
            # Repeated visual attestation digests on the same physical
            # occurrence are not new semantic evidence. A previously unknown
            # existing physical occurrence can still corroborate a gap once.
            proof_keys={fingerprint([h['kind'],h.get('date'),h.get('time'),h.get('direction'),
                      [round(v,8)for v in h.get('bbox',[])],h.get('status')])
                      for h in hypotheses if h.get('attestation_sha256')==att}
            unseen=proof_keys-set(candidate['accepted_proof_keys'])
            candidate['accepted_proof_ids'].append(att)
            candidate['accepted_proof_keys']=sorted(set(candidate['accepted_proof_keys'])|proof_keys)
            new=candidate;new_hypotheses+=qty
            if qty or unseen:new_proofs+=1
        except ValueError as exc:
            decision.update(status='HOLD',reason=str(exc));hard_hold=True
    new['seen_evidence_keys']=sorted(seen)
    new['receipts_consumed']+=len(recovery_receipts);new['passes']+=1
    # candidate deep copy above clones history; append this pass after all
    # per-receipt atomic updates.
    history.update(new_admissible_proofs=new_proofs,new_virtual_hypotheses=new_hypotheses);new['history'].append(history)
    if hard_hold:
        new.update(status='STOPPED',stop_reason='HOLD',next_requests=[]);return _seal(new)
    if not new_proofs:
        repeated=bool(decisions) and all(d['status'] in ('REPEATED_EVIDENCE_SKIPPED','REPEATED_REGION_SKIPPED') for d in decisions)
        new.update(status='STOPPED',stop_reason='REPEATED_REGION_OR_EVIDENCE' if repeated else 'NO_NEW_ADMISSIBLE_EVIDENCE',next_requests=[]);return _seal(new)
    projection=virtual_projection(new,parsed_page,effective_page,current_identity)
    evaluation=evaluate_page(parsed_page,projection['projected_effective'])
    if evaluation.get('status')!='ANALYZED_FROZEN_EVIDENCE':
        new.update(status='STOPPED',stop_reason='HOLD_PROJECTED_REEVALUATION',next_requests=[]);return _seal(new)
    trace,fresh=_next_trace(new,projection,evaluation)
    history['virtual_projection_sha256']=projection['virtual_projection_sha256'];history['projected_effective_sha256']=projection['projected_effective_sha256']
    prior_active=next(x['trace']for x in state['lineage_archive'] if x['lineage']['output_digest']==state['active_output_digest'])
    def dispositions(t):
        return {c['candidate_id']:('COVERED_IN_VIEW' if (c.get('disposition') or {}).get('covered') else
                (c.get('disposition')or{}).get('disposition','UNRESOLVED')) for c in t['candidates']}
    before,after=dispositions(prior_active),dispositions(trace)
    history['candidate_comparison']=dict(before=dict(Counter(before.values())),after=dict(Counter(after.values())),
         changes=[dict(candidate_id=i,before=before.get(i,'NOT_PRESENT'),after=after.get(i,'NOT_DETECTED'))for i in sorted(before.keys()|after.keys()) if before.get(i)!=after.get(i)],
         canonical_coverage_changed=False,coverage_confidence=None)
    new['virtual_projection_sha256']=projection['virtual_projection_sha256']
    if not fresh:
        new.update(status='STOPPED',stop_reason='NO_NEW_ELIGIBLE_REGION',next_requests=[]);return _seal(new)
    remaining=budget['max_regions']-new['new_regions_issued']
    if remaining<=0 or new['passes']>=budget['max_passes']:
        new.update(status='STOPPED',stop_reason='BUDGET_EXHAUSTED',next_requests=[]);return _seal(new)
    fresh=fresh[:remaining]
    prior=_seal_lineage(new,trace,fresh,projection)
    new['lineage_archive'].append(dict(trace=trace,lineage=prior))
    new['active_output_digest']=prior['output_digest'];new['next_requests']=fresh;new['new_regions_issued']+=len(fresh)
    new['issued_regions']=sorted(set(new['issued_regions'])|{_physical_key(base,r['bbox'])for r in fresh})
    new.update(status=OPEN,stop_reason=None)
    return _seal(new)
