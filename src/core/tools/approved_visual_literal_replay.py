"""Explicit scoped visual-literal replay; never an automatic parser fallback."""
from collections import defaultdict
from copy import deepcopy
from datetime import date
import re
from hashlib import sha256
import json
from pathlib import Path
from core.events.extraction.models import ParsedEvent,ParsedRow
from core.events.extraction.parsers.common import iter_layout_lines,_union_bbox
from core.events.extraction.parsers.explicit_punches import ExplicitPunchesEngine
from core.events.extraction.parser_comparison import choose_page_parser
from core.parsing import calendar_dow
from core.pipeline.fingerprints import fingerprint
from core.tools.approved_clipped_day_lane_replay import ScopedApprovedReplay,SCHEMA as CLIPPED_SCHEMA,_same_box,_box_normalized

SCHEMA='nursind.approved_visual_literal_replay.v1'
CLOCK=re.compile(r'([EU])([01]\d|2[0-3])[:.]?([0-5]\d)[.,]?',re.I)
ORIGIN='layout_explicit'


def require(ok,reason):
    if not ok: raise ValueError(reason)


def load_plan(path,expected_sha):
    raw=Path(path).read_bytes();require(sha256(raw).hexdigest()==expected_sha,'plan_sha_changed')
    p=json.loads(raw);require(p['schema']==SCHEMA and p['publication']=='NONE','plan_schema_changed')
    ids=[c['evidence_id'] for r in p['records'] for c in r['candidate_operations']]
    require(len(ids)==len(set(ids))==p['approved_occurrences'],'duplicate_or_missing_approval')
    return p


def verified_rows(layout,page,*,baseline_rows):
    require(not baseline_rows,'baseline_rows_present')
    require(int(layout['page_no'])==page['page_no'] and fingerprint(layout)==page['layout_revision'],'layout_identity_changed')
    lines=iter_layout_lines({'layout':{'pages':[layout]}});by={l.line_id:l for l in lines};require(len(lines)==len(by),'duplicate_line_identity')
    records={l['line_id']:l for l in layout['lines']};groups=defaultdict(list);used=set()
    for c in page['candidate_operations']:
        require(c['evidence_id']==fingerprint({k:v for k,v in c.items() if k!='evidence_id'}),'evidence_seal_changed')
        v=c['visual'];context=c['context'];dt=date.fromisoformat(v['candidate_date'])
        require(v['verdict']=='VISUAL_EXACT_MISSING' and v['operation']=='PROPOSE_CREATE_POSITION_ONLY' and v['visual_text']==v['candidate_direction']+v['candidate_time'] and v['ref']==page['ref'] and v['source_digest']==page['source_digest'] and v['layout_revision']==page['layout_revision'] and v['effective_page_sha']==page['visual_page_sha'],'visual_binding_changed')
        require(v['layout_rotation_ccw']==layout.get('rotation_ccw') and v['printed_day']==dt.strftime('%d') and context['printed_period']==dt.isoformat()[:7] and int(context['printed_day_cell'])==dt.day and context['explicit_target_marker'] and context['expected_direction']==v['candidate_direction'],'printed_day_period_marker_changed')
        require(c['proof_sha256']==page['approval_proof_sha256'] and v['attestation'] and v['raster_sha256'] and v['visual_overlay_sha256'],'physical_attestation_missing')
        line=by.get(context['line_id']);require(line is not None and line.page_no==page['page_no'],'document_line_not_attested')
        def local(idx):
            require(isinstance(idx,int) and 0<=idx<len(layout['words']),'word_index_invalid')
            matches=[(j,w) for j,w in enumerate(line.words) if w['word_index']==idx]
            require(len(matches)==1,'word_not_unique_in_line');j,w=matches[0]
            require(records[line.line_id]['word_indices'][j]==idx and w==layout['words'][idx],'word_mapping_changed')
            return j,w
        i,w=local(v['word_index']);_,day=local(context['day_word_index'])
        raw=str(w['text']).strip();match=CLOCK.fullmatch(raw)
        require(raw==v['layout_word']==context['raw_candidate_text'] and match and (match[1].upper(),match[2]+':'+match[3])==(v['candidate_direction'],v['candidate_time']),'nonliteral_clock')
        require(str(day['text']).strip()==context['printed_day_cell'] and _same_box(_box_normalized(w,layout),v['bbox']),'clock_or_day_position_changed')
        key=(line.line_id,i);require(key not in used,'duplicate_physical_occurrence');used.add(key)
        event=ParsedEvent(line,dt.day,calendar_dow(dt),v['candidate_direction'],v['candidate_time'],raw,'explicit_punches:independently_verified_visual_literal',source_origin=ORIGIN,source_word_start=i,source_word_end=i,**_union_bbox([w]))
        groups[(line.line_no,dt)].append(event)
    require(groups,'empty_verified_rows')
    return tuple(ParsedRow(dt.day,calendar_dow(dt),next(l for l in lines if l.line_no==n),tuple(sorted(events,key=lambda e:e.source_word_start)),dt) for (n,dt),events in sorted(groups.items()))


def choose_verified_page(document,layout,text,page_no,primary,primary_rows,alternatives,*,page):
    _,rows,comparison=choose_page_parser(document,layout,text,page_no,primary,primary_rows,alternatives)
    require(not comparison['disagreement'] and not any(c.get('error') for c in comparison['candidates']),'baseline_engine_conflict')
    approved=verified_rows(layout,page,baseline_rows=rows)
    return ExplicitPunchesEngine(),approved,dict(comparison,selected='explicit_punches',approved_visual_literals=[c['evidence_id'] for c in page['candidate_operations']])


class VisualLiteralReplay(ScopedApprovedReplay):
    def __init__(self,approval,**kwargs):
        require(approval['schema']==SCHEMA,'approval_schema_changed')
        super().__init__(dict(approval,schema=CLIPPED_SCHEMA),**kwargs)

    def choose(self,document,layout,text,page_no,primary,primary_rows,alternatives):
        require(page_no in self.pages and page_no not in self.used,'out_of_scope_or_duplicate_parse')
        p=self.pages[page_no]
        out=choose_verified_page(document,layout,text,page_no,primary,primary_rows,alternatives,page=p)
        self.used.add(page_no)
        return out

    def attach_evidence(self,candidate):
        p=next(x for x in self.pages.values() if x['ref']==candidate['page_ref'])
        layout=candidate['integration_context']['spatial_context'];require(fingerprint(layout)==p['layout_revision'],'candidate_layout_changed')
        by={(x['context']['line_id'],x['visual']['word_index']):x for x in p['candidate_operations']};used=set()
        for ent in candidate['entities']:
            if ent['type']!='event':continue
            val=ent['value'];line=next((x for x in layout['lines'] if x['line_id']==val['source_line_id']),None)
            require(line is not None and val['source_origin']==ORIGIN,'event_anchor_changed')
            local=val['source_event_ref'].rsplit(':w',1)[-1];require(local.isdigit(),'source_word_anchor_missing')
            key=(line['line_id'],line['word_indices'][int(local)]);x=by.get(key);require(x is not None and key not in used,'unapproved_or_duplicate_event')
            v=x['visual'];require(val['event_raw']==v['layout_word'] and val['event_ts']==v['candidate_date']+' '+v['candidate_time']+':00' and val['event_kind']==v['candidate_direction'],'event_value_changed')
            require('visual_literal_evidence' not in val,'evidence_already_set');val['visual_literal_evidence']=deepcopy(x);used.add(key)
        require(used==set(by),'missing_approved_occurrence')
        return candidate
