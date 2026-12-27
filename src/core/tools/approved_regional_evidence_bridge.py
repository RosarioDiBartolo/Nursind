"""Exact bridge from independently verified fresh regional OCR to parser rows.

No OCR execution, overlay mutation, inferred direction, or canonical writes.
A bare original clock is an anchor of its physical time occurrence only. Its
verified direction comes from the independently read source crop and preserved
regional receipt, not from a fabricated marker in the original layout.
"""
from collections import defaultdict
from copy import deepcopy
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import math
import re

from core.events.extraction.models import ParsedEvent,ParsedRow
from core.events.extraction.parsers.common import iter_layout_lines,_union_bbox
from core.events.extraction.parser_comparison import choose_page_parser
from core.events.extraction.parsers.explicit_punches import ExplicitPunchesEngine
from core.parsing import calendar_dow
from core.pipeline.fingerprints import fingerprint
from core.tools.clipped_day_lane_salvage import propose

SCHEMA='nursind.approved_regional_evidence_bridge.v1'
ORIGIN='layout_regional_verified'
CLOCK=re.compile(r'(?P<direction>[EU])?(?P<hour>[01]\d|2[0-3])[:.]?(?P<minute>[0-5]\d)[.,]?',re.I)


def require(ok,reason):
    if not ok:raise ValueError(reason)


def sealed(obj,key):
    return isinstance(obj,dict) and obj.get(key)==fingerprint({k:v for k,v in obj.items() if k!=key})


def exact_bbox(a,b):
    return len(a)==len(b)==4 and all(math.isclose(float(x),float(y),rel_tol=0,abs_tol=1e-8) for x,y in zip(a,b))


def _word_box(w):return [float(w[k]) for k in ('x0','y0','x1','y1')]


def evidence_rows(validation,execution,receipts,*,expected_validation_id,expected_execution_id):
    """Verify historical receipts, independently observed values and join identity.

    `receipts` maps checksum -> (raw file SHA256, decoded receipt). No majority rule
    can override the exact independent printed value. At least one fresh reading
    must corroborate it; other raw readings remain immutable evidence.
    """
    require(sealed(validation,'id') and validation['id']==expected_validation_id,'validation_seal_changed')
    require(sealed(execution,'id') and execution['id']==expected_execution_id and validation['execution_id']==execution['id'],'execution_seal_changed')
    require(validation['publication']=='none' and execution['publication']=='none' and validation['canonical_changes']==execution['canonical_changes']==0,'historical_proposal_not_immutable')
    require(validation['plan_id']==execution['plan_id'],'plan_identity_changed')
    manifest={r['checksum']:r['path'] for r in execution['receipts']};require(len(manifest)==len(execution['receipts']) and set(manifest)==set(receipts),'receipt_manifest_changed')
    out=[];seen=set()
    for v in validation['rows']:
        checksum=v['receipt_checksum'];require(checksum in receipts and checksum not in seen,'duplicate_or_missing_receipt');seen.add(checksum)
        raw_sha,r=receipts[checksum];require(raw_sha==v['receipt_file_sha'] and sealed(r,'checksum') and r['checksum']==checksum,'regional_receipt_changed')
        require(r['strategy']=='LOCAL_OCR' and r['status']=='PROPOSAL_REQUIRES_VISUAL_REVIEW' and r['evidence']['approval_required'] is True,'unexpected_receipt_kind')
        i=r['identity'];o=r['orientation'];c=r['consumer'];cc=c['clock_context'];
        require(c['plan_id']==execution['plan_id'] and c['control_attestation_id']==validation['source_frame_attestation_id'],'source_frame_plan_changed')
        require(sealed(o,'checksum') and o['status']=='RASTER_EXACT_GEOMETRY_ZERO' and o['rotation_ccw_resolved']==0,'orientation_unattested')
        for k in ('lot','ref','source_digest','page_no','layout_revision'):require(o['identity'][k]==i[k],'orientation_source_changed')
        require(i['source_digest']==v['source_digest']==validation['source_digest'] and i['page_no']==v['page_no'] and i['layout_revision']==v['layout_revision'] and i['page_sha']==validation['before_after_page_sha'],'visual_source_binding_mismatch')
        require(i['word_indices']==v['word_indices'] and len(i['word_indices'])==1 and exact_bbox(i['bbox'],v['layout_bbox']),'visual_word_binding_mismatch')
        require(v['classification']=='PHYSICALLY_VERIFIED_UNIQUE_LITERAL_MISSING_EFFECTIVE' and v['current_same_page_ready_count']==0 and not v['matching_same_employee_lot_ready_ids'] and v['admission']=='NONE','not_independently_verified_missing')
        dt=date.fromisoformat(v['printed_date']);direction=v['printed_direction'];time=v['printed_time'];require(direction in ('E','U') and re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d',time) and time!='00:00','invalid_verified_clock')
        require(cc['printed_period']==dt.isoformat()[:7] and int(cc['printed_day_cell'])==dt.day and cc.get('line_id') and isinstance(cc.get('day_word_index'),int),'literal_day_context_mismatch')
        # The independent verdict, not expected_direction, supplies direction.
        readings=r['readings'];require(readings==r['evidence']['raw_readings'] and {x['variant'] for x in readings}=={'raw','contrast'} and len(readings)==2,'fresh_readings_changed')
        require(any(str(x['text']).strip().upper()==direction+time for x in readings),'no_fresh_reading_corroborates_visual')
        require(v.get('visual_resolution') and v['source_crop'].get('raster_sha256') and validation.get('physical_crop_contact_sha'),'missing_physical_proof')
        original=cc['raw_candidate_text'];m=CLOCK.fullmatch(original);require(m and m['hour']+':'+m['minute']==time and (not m['direction'] or m['direction'].upper()==direction),'original_time_or_marker_conflict')
        evidence=dict(schema=SCHEMA,validation_id=validation['id'],execution_id=execution['id'],finding_id=v['finding_id'],receipt_checksum=checksum,receipt_file_sha256=raw_sha,receipt_path=manifest[checksum],source_frame_attestation_id=validation['source_frame_attestation_id'],orientation_checksum=o['checksum'],source_digest=i['source_digest'],lot=i['lot'],ref=i['ref'],original_page=i['page_no'],layout_revision=i['layout_revision'],original_effective_page_sha=i['page_sha'],predecessor=i['predecessor'],roi_id=i['roi_id'],roi_bbox=i['bbox'],roi_bbox_normalized=i['bbox_normalized'],source_clip=c['source_clip'],visual_crop=v['source_crop'],visual_contact_sha=validation['physical_crop_contact_sha'],physical_pdf_rotation=o['pdf_rotation'],layout_rotation_resolved=o['rotation_ccw_resolved'],original_clock_word=i['word_indices'][0],original_clock_raw=original,original_clock_had_direction=bool(m['direction']),original_day_word=cc['day_word_index'],original_day_raw=cc['printed_day_cell'],line_id=cc['line_id'],printed_date=v['printed_date'],printed_time=time,printed_direction=direction,visual_resolution=v['visual_resolution'],visual_classification=v['classification'],ocr_consensus=v['ocr_consensus'],fresh_readings=deepcopy(readings),anchor_role='ORIGINAL_CLOCK_TOKEN_ONLY; VERIFIED_DIRECTION_FROM_INDEPENDENT_SOURCE_CROP_AND_FRESH_RECEIPT')
        evidence['evidence_id']=fingerprint(evidence);out.append(evidence)
    require(seen==set(manifest) and len({(e['ref'],e['original_clock_word']) for e in out})==len(out),'duplicate_physical_occurrence')
    return out


def load_evidence(validation_path,execution_path,*,expected_validation_id,expected_execution_id):
    v=json.loads(Path(validation_path).read_bytes());e=json.loads(Path(execution_path).read_bytes());raws={}
    for item in e['receipts']:
        raw=Path(item['path']).read_bytes();raws[item['checksum']]=(sha256(raw).hexdigest(),json.loads(raw))
    return evidence_rows(v,e,raws,expected_validation_id=expected_validation_id,expected_execution_id=expected_execution_id)


def verified_rows(layout,page,evidence,*,baseline_rows):
    require(not baseline_rows,'baseline_rows_present');require(evidence,'no_verified_regions')
    require(len({x['ref'] for x in evidence})==1 and page['page_ref']==evidence[0]['ref'] and fingerprint(page)==evidence[0]['original_effective_page_sha'],'current_page_preimage_changed')
    require(page['page_record']['source_digest']==evidence[0]['source_digest'] and fingerprint(layout)==evidence[0]['layout_revision'],'current_layout_or_source_changed')
    require(not any(e['type']=='event' for e in page['entities']),'prior_event_present')
    # Positive page profile and literal independently observed day support;
    # do not require a machine majority or an original direction marker.
    shadow=propose(layout);require(shadow is not None,'attendance_profile_not_proven')
    lines=iter_layout_lines({'layout':{'pages':[layout]}});by={l.line_id:l for l in lines}; require(len(by)==len(lines),'duplicate_line_identity')
    groups=defaultdict(list);map_evidence={};seen=set()
    for ev in evidence:
        require(sealed(ev,'evidence_id') and ev['ref']==page['page_ref'] and ev['original_effective_page_sha']==fingerprint(page) and ev['source_digest']==page['page_record']['source_digest'] and ev['layout_revision']==fingerprint(layout),'evidence_binding_changed')
        line=by.get(ev['line_id']);require(line is not None and line.page_no==ev['original_page'],'line_not_attested')
        def local(idx):
            hits=[(j,w) for j,w in enumerate(line.words) if int(w['word_index'])==idx];require(len(hits)==1,'word_anchor_not_unique');j,w=hits[0];require(w==layout['words'][idx],'word_index_mapping_changed');return j,w
        i,w=local(ev['original_clock_word']);_,day=local(ev['original_day_word']);require(str(w['text']).strip()==ev['original_clock_raw'] and str(day['text']).strip()==ev['original_day_raw'] and exact_bbox(_word_box(w),ev['roi_bbox']),'clock_or_day_anchor_changed')
        dt=date.fromisoformat(ev['printed_date']);require(int(day['text'])==dt.day and [dt.year,dt.month]==shadow['period'],'printed_date_changed')
        key=(line.line_id,i);require(key not in seen,'duplicate_physical_occurrence');seen.add(key)
        event=ParsedEvent(line,dt.day,calendar_dow(dt),ev['printed_direction'],ev['printed_time'],ev['original_clock_raw'],'explicit_punches:independently_verified_regional_receipt',source_origin=ORIGIN,source_word_start=i,source_word_end=i,**_union_bbox([w]));groups[(line.line_no,dt)].append(event);map_evidence[key]=ev
    result=tuple(ParsedRow(dt.day,calendar_dow(dt),next(l for l in lines if l.line_no==n),tuple(sorted(events,key=lambda e:e.source_word_start)),dt) for (n,dt),events in sorted(groups.items()))
    return result,map_evidence


def choose_verified_page(document,layout,text,page_no,primary,primary_rows,alternatives,*,page,evidence):
    _,rows,comparison=choose_page_parser(document,layout,text,page_no,primary,primary_rows,alternatives)
    require(not comparison['disagreement'] and not any(c.get('error') for c in comparison['candidates']),'baseline_engine_conflict')
    approved,_=verified_rows(layout,page,evidence,baseline_rows=rows);return ExplicitPunchesEngine(),approved,dict(comparison,selected='explicit_punches',approved_regional_receipts=[x['evidence_id'] for x in evidence])


def attach_evidence(candidate,layout,evidence):
    """Preserve full regional evidence on each canonical event value after conversion.

    The native CSV event row keeps original event_raw and source_event_ref; the
    additional value is intentionally not an input token or fabricated E/U anchor.
    """
    by={(e['line_id'],e['original_clock_word']):e for e in evidence};used=set()
    for entity in candidate['entities']:
        if entity['type']!='event':continue
        value=entity['value'];require(value['source_origin']==ORIGIN,'unexpected_event_in_regional_scope');line=next((x for x in layout['lines'] if x['line_id']==value['source_line_id']),None);require(line is not None,'event_line_missing')
        local=value['source_event_ref'].rsplit(':w',1)[-1];require(local.isdigit(),'source_word_anchor_missing');key=(line['line_id'],line['word_indices'][int(local)]);ev=by.get(key);require(ev is not None and key not in used,'unapproved_or_duplicate_event')
        require(value['event_raw']==ev['original_clock_raw'] and value['event_ts']==ev['printed_date']+' '+ev['printed_time']+':00' and value['event_kind']==ev['printed_direction'],'event_value_changed')
        require('regional_ocr_evidence' not in value,'regional_evidence_already_set');value['regional_ocr_evidence']=deepcopy(ev);used.add(key)
    require(used==set(by),'missing_approved_occurrence');return candidate



def load_plan(path,expected_sha256):
    raw=Path(path).read_bytes();require(sha256(raw).hexdigest()==expected_sha256,'approved_plan_sha_changed');p=json.loads(raw);require(p.get('schema')=='nursind.approved_regional_replay_plan.v1' and p.get('publication')=='NONE' and p.get('expected_added')==4 and len(p.get('records',[]))==1,'regional_plan_scope_changed');r=p['records'][0];require(len(r['candidate_operations'])==4 and len({x['evidence_id'] for x in r['candidate_operations']})==4,'regional_occurrence_count_changed');return p


class RegionalApprovedReplay:
    """One exact current-page scope implementing the existing scoped parser hook."""
    def __init__(self,approval,*,lot,source_doc_json,verified_preimages,effective_page):
        require(approval.get('schema')=='nursind.approved_regional_replay_plan.v1','plan_schema_changed');self.lot=lot;self.doc=source_doc_json;self.effective_page=deepcopy(effective_page);p,=approval['records'];require(p['lot']==lot and p['ref'].rsplit('#p',1)[0]==source_doc_json and verified_preimages=={p['ref']:p['detail_sha256']},'regional_scope_changed');require(fingerprint(self.effective_page)==p['effective_page_sha'],'current_effective_page_changed');self.pages={p['page_no']:p};self.used=set()

    def bind(self,document,source_context,page_numbers,retained_pages):
        require(source_context['source_doc_json']==self.doc,'scope_document_changed');require(set(page_numbers)==set(self.pages)|set(retained_pages) and not set(self.pages)&set(retained_pages),'unselected_page_not_exactly_retained');layouts={int(p['page_no']):p for p in document['layout']['pages']};p,=self.pages.values();require(document['extraction']['source_sha256']==p['source_digest'] and fingerprint(layouts[p['page_no']])==p['layout_revision'],'scope_source_or_layout_changed');self.used.clear()

    def choose(self,document,layout,text,page_no,primary,primary_rows,alternatives):
        require(page_no in self.pages and page_no not in self.used,'out_of_scope_or_duplicate_parse');p=self.pages[page_no];out=choose_verified_page(document,layout,text,page_no,primary,primary_rows,alternatives,page=self.effective_page,evidence=p['candidate_operations']);self.used.add(page_no);return out

    def finish(self):require(self.used==set(self.pages),'approved_pages_not_all_parsed')

    def attach_evidence(self,candidate):
        p,=self.pages.values();require(candidate['page_ref']==p['ref'],'candidate_page_changed');layout=candidate['integration_context']['spatial_context'];require(fingerprint(layout)==p['layout_revision'],'candidate_layout_changed');return attach_evidence(candidate,layout,p['candidate_operations'])
