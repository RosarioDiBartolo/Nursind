"""Pure replay of admitted independent parser-gap proof packets.

The admission boundary validates original external receipt SHA and retains the
original witness. This resolver never reads files, creates events or sources,
changes Parsed gaps, or certifies a whole page. Recomposition starts from
immutable raw OPEN and invalidates stale packet/occurrence evidence.
"""
from collections import Counter
from copy import deepcopy
from datetime import date
from core.integration.revision_values import event_attributes
from core.pipeline.fingerprints import fingerprint
from core.semantic.models import event_pairing_status
from core.semantic.page_state import functional_state

SCHEMA='nursind.parser_source_bound_gap_proofs.v1'
FIELD='parser_gap_proof_packets'
STAMP='parser_gap_proof_packet_id'
METHODS={'ocr_quality':'parser_source_bound_clock_obligation',
         'unresolved_date':'parser_source_bound_printed_row_date',
         'unresolved_event':'parser_source_bound_exact_event'}
CLOSURE=('resolved_by','resolution_method','resolution_origin',STAMP)


def sealed(obj,key):
    return isinstance(obj,dict) and obj.get(key)==fingerprint({k:v for k,v in obj.items() if k!=key})


def same_box(a,b):
    return isinstance(a,(tuple,list)) and isinstance(b,(tuple,list)) and len(a)==len(b)==4 and all(abs(float(x)-float(y))<=1e-8 for x,y in zip(a,b))


def strip_packets(page):
    clone=deepcopy(page)
    clone['integration_context'].pop(FIELD,None)
    clone.pop('parser_gap_proof_replay',None)
    # A previously covered Effective is never a new proof source. Restore
    # only dispositions authored by this resolver; independent native marks stay.
    for gap in clone['gaps']:
        if gap.get(STAMP) and gap.get('resolution_method') in METHODS.values() and gap.get('resolution_origin')=='parser':
            gap['status']='OPEN'
            for k in CLOSURE:gap.pop(k,None)
    return clone


def page_preimage(page):
    return fingerprint(strip_packets(page))


def _norm(word,layout):
    return [word['x0']/layout['width'],word['y0']/layout['height'],word['x1']/layout['width'],word['y1']/layout['height']]


def _witness(page,layout,words,events,w):
    if not sealed(w,'witness_id') or not w.get('activation_receipt_sha256') or not w.get('original_proof_sha256'):
        return False
    e=events.get(w['event_id'])
    if (not e or fingerprint(e)!=w['event_sha'] or e['provenance']['origin']!='parser' or event_pairing_status(e)!='READY'
        or fingerprint(e['anchor'])!=w['anchor_sha']):return False
    if tuple(event_attributes(e)[k] for k in ('date','time','direction'))!=(w['date'],w['time'],w['direction']):return False
    anchor=e['anchor'];clock=words.get(w['clock']);day=words.get(w['day'])
    if clock is None or day is None or fingerprint(clock)!=w['clock_word_sha'] or fingerprint(day)!=w['day_word_sha']:return False
    if (anchor.get('layout_revision')!=page['geometry']['layout_revision'] or anchor.get('word_indices')!=[w['clock']]
        or anchor.get('line_ids')!=[w['line_id']] or clock.get('line_id')!=w['line_id'] or len(anchor.get('boxes') or [])!=1
        or not same_box(anchor['boxes'][0],w['bbox']) or not same_box(_norm(clock,layout),w['bbox'])):return False
    if str(w['printed_day']).zfill(2)!=date.fromisoformat(w['date']).strftime('%d'):return False
    if w['day_line_verified'] is not (day.get('line_id')==w['line_id']) or str(day['text'])!=w['raw_day_ocr']:return False
    # Exact per-event accepted evidence is persisted (including the original
    # external record for older parser activations without embedded lineage).
    approved=w['activation_event']
    if approved['new_ts']!=e['value']['event_ts'] or approved['time']!=w['time'] or approved['direction']!=w['direction'] or approved['anchor_digest']!=w['anchor_sha']:return False
    original=w['original_proof']
    if fingerprint(original)!=w['original_proof_digest']:return False
    if w['proof_kind']=='visual_literal':
        if e['value'].get('visual_literal_evidence')!=original or original.get('proof_sha256')!=w['original_proof_sha256']:return False
    elif w['proof_kind']=='regional_receipt':
        if e['value'].get('regional_ocr_evidence')!=original or original.get('receipt_file_sha256')!=w['original_proof_sha256']:return False
    elif w['proof_kind']=='legacy_visual_literal':
        v=original.get('visual') or {}
        if v.get('verdict')!='VISUAL_EXACT_MISSING' or v.get('operation')!='PROPOSE_CREATE_POSITION_ONLY' or v.get('word_index')!=w['clock'] or v.get('ref')!=page['page_ref'] or (v.get('candidate_date'),v.get('candidate_time'),v.get('candidate_direction'))!=(w['date'],w['time'],w['direction']):return False
    else:return False
    return True


def _target(page,gap,typ):
    t=(page['integration_context']['targets'].get(gap.get('integration_target')) or {})
    e=t.get('evidence') or {};line=t.get('line')
    if t.get('kind')!=typ or not line or e.get('line_id')!=line or e.get('status')=='conflict' or e.get('weekday_mismatch'):return None,None,None
    return t,e,line


def _valid_gap(page,layout,words,events,gap,p,ws,by_gap):
    typ=gap['type'];anchor=gap.get('anchor') or {};indices=anchor.get('word_indices') or []
    if (fingerprint(gap)!=p['old_gap_sha'] or gap['status']!='OPEN' or typ!=p['gap_type'] or gap['reason']!=p['gap_reason']
        or gap.get('integration_target')!=p['integration_target'] or gap.get('depends_on',[])!=p['depends_on']
        or anchor!=p['exact_gap_anchor'] or anchor.get('layout_revision')!=page['geometry']['layout_revision']
        or METHODS.get(typ)!=p['resolution_method'] or not ws or sorted(w['event_id'] for w in ws)!=p['resolved_by']):return False
    if typ=='ocr_quality':
        if len(ws)!=1 or gap['reason'] not in ('low_confidence_date_or_clock','uncertain_clock_signals') or p['depends_on']:return False
        w=ws[0];oe=gap.get('ocr_evidence') or {}
        return (indices==[w['clock']] and anchor.get('line_ids')==[w['line_id']] and len(anchor.get('boxes') or [])==1 and same_box(anchor['boxes'][0],w['bbox'])
                and oe.get('line_id')==w['line_id'] and oe.get('time') in (None,w['time']) and oe.get('direction') in (None,w['direction']))
    if gap['reason']!='unrecognized_daily_row':return False
    t,e,line=_target(page,gap,'date' if typ=='unresolved_date' else 'event')
    if not t or anchor.get('line_ids')!=[line]:return False
    if typ=='unresolved_date':
        if p['depends_on'] or not indices or not all(i in words and words[i].get('line_id')==line for i in indices):return False
        dates={w['date'] for w in ws};day_words={w['day'] for w in ws}
        if len(dates)!=1 or len(day_words)!=1 or not all(w['day_line_verified'] and w['line_id']==line for w in ws):return False
        day=next(iter(dates));rowdate=page['integration_context'].get('row_dates',{}).get(line,{})
        if rowdate.get('date') not in (None,day) or rowdate.get('weekday_mismatch') or e.get('date') not in (None,day):return False
        # A conflicting existing occurrence on the line vetoes a date proof.
        return all(event_attributes(ev)['date']==day for ev in events.values()
                   if ev['value'].get('source_line_id')==line and event_pairing_status(ev)=='READY')
    if typ!='unresolved_event' or len(ws)!=1 or not p['depends_on']:return False
    w=ws[0]
    return (line==w['line_id'] and indices==[w['clock']] and len(anchor.get('boxes') or [])==1 and same_box(anchor['boxes'][0],w['bbox'])
            and e.get('time')==w['time'] and e.get('direction')==w['direction'] and e.get('date') in (None,w['date'])
            and all(k in by_gap and by_gap[k]['type']=='unresolved_date' and _target(page,by_gap[k], 'date')[2]==line for k in p['depends_on']))


def apply_parser_gap_packets(page,packets):
    """Pure final-Composition replay. Invalid packet/changed preimage: HOLD/open.

    Return page and per-packet diagnostics; only gap disposition fields change.
    A full page preimage gate deliberately invalidates after any unrelated
    canonical change until re-attested, even if a subset might still be valid.
    """
    base=strip_packets(page)
    # Keep packet metadata stored in Parsed/Effective for lineage, not in raw
    # gap fingerprints; any previously authored closure is re-evaluated.
    base['integration_context'][FIELD]=deepcopy(packets)
    result=deepcopy(base);logs=[]
    if not packets:return strip_packets(page),logs
    if not isinstance(packets,list):return result,[{'status':'HOLD_INVALID_PACKET'}]
    # One admitted packet per exact page preimage, no silent overlapping proof.
    if len(packets)!=1:return result,[{'status':'HOLD_MULTIPLE_PACKETS'}]
    packet=packets[0]
    if not isinstance(packet,dict):return result,[{'status':'HOLD_INVALID_PACKET'}]
    log={'packet_id':packet.get('packet_id'),'status':'HOLD_INVALID_PACKET','covered':[]}
    try:
        if not sealed(packet,'packet_id') or packet.get('schema')!=SCHEMA or type(packet.get('admitted_revision')) is not int or packet['admitted_revision']<=0 or packet.get('publication')!='PARSER_PROOF_ONLY':return result,[log]
        source=page['page_record'].get('source_digest');ctx=page['integration_context'];layout=ctx['spatial_context'];revision=page['geometry']['layout_revision']
        if (packet['page_ref']!=page['page_ref'] or packet['source_digest']!=source or page['page_record'].get('source_mismatch') or ctx['page'].get('source_digest')!=source or packet['layout_revision']!=revision
            or fingerprint(layout)!=revision or packet['page_preimage_sha']!=page_preimage(page)):
            log['status']='HOLD_STALE_PAGE';return result,[log]
        events={e['id']:e for e in result['entities'] if e['type']=='event' and not e.get('excluded')}
        words={w['word_index']:w for w in layout['words']};witnesses={w['event_id']:w for w in packet['witnesses']}
        if not witnesses or len(words)!=len(layout['words']) or len(witnesses)!=len(packet['witnesses']) or not all(w['activation_receipt_sha256']==packet['activation_receipt_sha256'] and _witness(result,layout,words,events,w) for w in witnesses.values()):
            log['status']='HOLD_STALE_WITNESS';return result,[log]
        gaps={g['gap_id']:g for g in result['gaps']};by={p['gap_id']:p for p in packet['proofs']}
        if not by or len(gaps)!=len(result['gaps']) or len(by)!=len(packet['proofs']):return result,[log]
        valid={}
        for ident,p in by.items():
            ws=[witnesses[i] for i in p['resolved_by'] if i in witnesses]
            g=gaps.get(ident)
            if g is not None and _valid_gap(result,layout,words,events,g,p,ws,gaps):valid[ident]=p
        # Multiple event obligations cannot claim one occurrence. Missing
        # dependencies, self-cycles and DAG cycles never resolve.
        claims=Counter(p['resolved_by'][0] for p in valid.values() if p['gap_type']=='unresolved_event')
        valid={k:p for k,p in valid.items() if p['gap_type']!='unresolved_event' or claims[p['resolved_by'][0]]==1}
        done=set()
        while True:
            ready=[k for k,p in valid.items() if k not in done and set(p['depends_on'])<=done]
            if not ready:break
            done.update(ready)
        # Exact sealed scope is atomic; don't partially certify a packet after
        # one of its witness/dependency checks fails.
        if set(by)!=done:
            log.update(status='HOLD_INVALID_GAP_OR_DEPENDENCY',covered=[]);return result,[log]
        for k in done:
            p=valid[k];gaps[k].update(status='COVERED',resolved_by=p['resolved_by'],resolution_method=p['resolution_method'],resolution_origin='parser',**{STAMP:packet['packet_id']})
        if functional_state(result)!=functional_state(base):
            log.update(status='HOLD_PAGE_STATE_CHANGE',covered=[]);return base,[log]
        log.update(status='COVERED',covered=sorted(done));return result,[log]
    except (ValueError,TypeError,KeyError,IndexError,ZeroDivisionError):
        return base,[log]




def manifest_packet_id(manifest,ref):
    """Newest admitted metadata-only manifest receipt; no parser origin relabel."""
    key=ref.rsplit('#p',1)[0]
    node=manifest.get('scoped_parser',{}).get('documents',{}).get(key)
    while node:
        if node.get('contract')=='nursind.parser_gap_proof_metadata.v1' and ref in node.get('metadata_proofs',{}):
            return node['metadata_proofs'][ref]
        node=node.get('previous_scope')
    return None
