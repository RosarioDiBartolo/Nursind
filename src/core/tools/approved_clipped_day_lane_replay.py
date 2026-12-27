"""Proof-bound occurrence-only fallback for frozen monthly layout replay.

No parser monkeypatch, OCR, workspace writes, or automatic fallback on import.
Only an explicitly loaded sealed approval can construct new ParsedRows. The
caller must bind the current page preimage before invoking it.
"""
from collections import defaultdict
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import math

from core.events.extraction.models import ParsedEvent, ParsedRow
from core.events.extraction.parsers.common import iter_layout_lines, _union_bbox
from core.events.extraction.parsers.explicit_punches import ExplicitPunchesEngine
from core.events.extraction.parser_comparison import choose_page_parser
from core.parsing import calendar_dow
from core.pipeline.fingerprints import fingerprint
from core.tools.clipped_day_lane_salvage import CLOCK, propose

SCHEMA='nursind.approved_clipped_day_lane_replay.v1'


def load_approved(path,expected_sha256):
    raw=Path(path).read_bytes()
    if sha256(raw).hexdigest()!=expected_sha256:raise ValueError('approval_sha_mismatch')
    approval=json.loads(raw)
    if approval.get('schema')!=SCHEMA or approval.get('publication')!='NONE' or not approval.get('approval_proof_sha256'):
        raise ValueError('approval_schema_mismatch')
    pages=approval.get('records') or []
    if not pages or sum(len(p['candidate_operations']) for p in pages)!=approval['approved_occurrences']:
        raise ValueError('approval_count_mismatch')
    ids=[c['candidate_occurrence_id'] for p in pages for c in p['candidate_operations']]
    if len(set(ids))!=len(ids) or len({(p['lot'],p['ref']) for p in pages})!=len(pages):raise ValueError('duplicate_approval_identity')
    return approval


def _box_normalized(w,layout):
    return [float(w[k])/float(layout['width'] if k.startswith('x') else layout['height']) for k in ('x0','y0','x1','y1')]


def _same_box(a,b):
    return len(a)==len(b)==4 and all(math.isclose(float(x),float(y),rel_tol=0,abs_tol=1e-8) for x,y in zip(a,b))


def approved_rows(layout, page, *, lot, ref, source_digest, detail_sha256, baseline_rows):
    """Recreate exactly independently approved occurrences, no inferred day/marker."""
    if baseline_rows:raise ValueError('baseline_rows_present')
    if (lot,ref,source_digest,detail_sha256)!=(page['lot'],page['ref'],page['source_digest'],page['detail_sha256']):raise ValueError('page_preimage_mismatch')
    if int(layout['page_no'])!=page['page_no'] or fingerprint(layout)!=page['layout_revision']:raise ValueError('layout_identity_mismatch')
    shadow=propose(layout)
    if not shadow:raise ValueError('narrow_lane_no_longer_proven')
    shadow_by_id={(r['clock_word'],r['day_word'],r['date'],r['time'],r['direction']):r for r in shadow['explicit_candidates']}
    doc={'layout':{'pages':[layout]}}
    lines=iter_layout_lines(doc)
    if len(lines)!=len(layout['lines']):raise ValueError('layout_line_mapping_mismatch')
    rows=defaultdict(list); seen=set(); ids=set()
    for c in page['candidate_operations']:
        if c.get('admission')!='INDEPENDENT_VISUAL_EXACT_APPROVED' or not c.get('proof_id') or not c.get('proof_sha256'):
            raise ValueError('missing_independent_proof')
        key=(c['clock_word'],c['day_word'],c['date'],c['time'],c['direction'])
        s=shadow_by_id.get(key)
        if not s or any(c[k]!=s[k] for k in ('clock_raw','day_raw','line_index','bbox','physical_day_bbox')):raise ValueError('candidate_shadow_mismatch')
        expected=fingerprint(['clipped-day-lane-parser-v1',lot,ref,source_digest,page['layout_revision'],*key])
        # Original plan ordering uses clock/day/date/time/direction after identity.
        if c['candidate_occurrence_id']!=expected or expected in ids:raise ValueError('candidate_id_mismatch')
        ids.add(expected)
        gclock,gday=c['clock_word'],c['day_word']; line=lines[c['line_index']];rawline=layout['lines'][c['line_index']]
        if line.line_id!=rawline['line_id'] or line.page_no!=page['page_no']:raise ValueError('line_identity_mismatch')
        if gclock in seen:raise ValueError('duplicate_physical_occurrence')
        seen.add(gclock)
        def local(global_id):
            matches=[(j,w) for j,w in enumerate(line.words) if int(w['word_index'])==global_id]
            if len(matches)!=1:raise ValueError('local_anchor_not_unique')
            j,w=matches[0]
            if rawline['word_indices'][j]!=global_id or w!=layout['words'][global_id] or int(w['word_index'])!=global_id:raise ValueError('local_anchor_layout_mismatch')
            return j,w
        i,w=local(gclock);_,day=local(gday)
        if str(w['text']).strip()!=c['clock_raw'] or str(day['text']).strip()!=c['day_raw']:raise ValueError('raw_token_changed')
        if not _same_box(_box_normalized(w,layout),c['bbox']) or not _same_box(_box_normalized(day,layout),c['physical_day_bbox']):raise ValueError('bbox_changed')
        dt=date.fromisoformat(c['date']);m=CLOCK.fullmatch(c['clock_raw'])
        if not m or int(c['day_raw'])!=dt.day or [dt.year,dt.month]!=shadow['period'] or (m[1].upper(),m[2]+':'+m[3])!=(c['direction'],c['time']):raise ValueError('nonliteral_occurrence')
        dow=calendar_dow(dt)
        event=ParsedEvent(line,dt.day,dow,c['direction'],c['time'],c['clock_raw'],'explicit_punches:clipped_day_lane_visual_verified',source_origin='layout_explicit',source_word_start=i,source_word_end=i,**_union_bbox([w]))
        rows[(c['line_index'],dt)].append(event)
    if not rows:raise ValueError('no_approved_occurrences')
    return tuple(ParsedRow(dt.day,calendar_dow(dt),lines[i],tuple(sorted(events,key=lambda e:e.source_word_start)),dt) for (i,dt),events in sorted(rows.items()))


def choose_approved_page(document,layout,text,page_no,primary,primary_rows,alternatives,*,page,lot,source_digest,detail_sha256):
    """Drop-in targeted page comparison adapter; unchanged path is caller-owned.

    This is deliberately not auto-discovered by general parser selection. A
    future scoped direct_parse invocation must pass the sealed page binding.
    """
    parser,rows,comparison=choose_page_parser(document,layout,text,page_no,primary,primary_rows,alternatives)
    if any(c.get('error') for c in comparison['candidates']) or comparison['disagreement']:
        raise ValueError('baseline_engine_conflict')
    approved=approved_rows(layout,page,lot=lot,ref=page['ref'],source_digest=source_digest,detail_sha256=detail_sha256,baseline_rows=rows)
    info=dict(comparison, selected='explicit_punches',approved_occurrence_fallback=dict(approval_proof_sha256=page['approval_proof_sha256'],occurrences=sum(len(r.events) for r in approved)))
    return ExplicitPunchesEngine(),approved,info

class ScopedApprovedReplay:
    """Explicit direct_parse binding. Never used by a regular parser run.

    Callers must supply an already revalidated, current Workspace preimage map
    obtained read-only; the installed compatibility/admission guards recheck it.
    """
    def __init__(self,approval,*,lot,source_doc_json,verified_preimages):
        if approval.get('schema')!=SCHEMA:raise ValueError('approval_schema_mismatch')
        self.lot=lot;self.doc=source_doc_json
        self.pages={int(p['page_no']):p for p in approval['records'] if p['lot']==lot and p['ref'].rsplit('#p',1)[0]==source_doc_json}
        if not self.pages or len(self.pages)!=len(approval['records']):raise ValueError('approval_document_scope_mismatch')
        if set(verified_preimages)!={p['ref'] for p in self.pages.values()}:raise ValueError('missing_current_preimages')
        for p in self.pages.values():
            if verified_preimages[p['ref']]!=p['detail_sha256']:raise ValueError('page_preimage_mismatch')
        self.preimages=dict(verified_preimages);self.used=set()

    def bind(self,document,source_context,page_numbers,retained_pages):
        if source_context['source_doc_json']!=self.doc:raise ValueError('approval_document_scope_mismatch')
        if set(page_numbers)!=set(self.pages)|set(retained_pages) or set(self.pages)&set(retained_pages):raise ValueError('unselected_page_not_exactly_retained')
        layouts={int(p['page_no']):p for p in document['layout']['pages']}
        source_digest=document['extraction']['source_sha256']
        for number,p in self.pages.items():
            if source_digest!=p['source_digest'] or fingerprint(layouts[number])!=p['layout_revision']:raise ValueError('source_or_overlay_identity_mismatch')
        self.source_digest=source_digest;self.used.clear()

    def choose(self,document,layout,text,page_no,primary,primary_rows,alternatives):
        if page_no not in self.pages or page_no in self.used:raise ValueError('out_of_scope_or_duplicate_parse')
        p=self.pages[page_no];out=choose_approved_page(document,layout,text,page_no,primary,primary_rows,alternatives,page=p,lot=self.lot,source_digest=self.source_digest,detail_sha256=self.preimages[p['ref']]);self.used.add(page_no);return out

    def finish(self):
        if self.used!=set(self.pages):raise ValueError('approved_pages_not_all_parsed')


def retain_approved_preimages(original,candidate,approved_page):
    """Conservative pure merge after direct_parse conversion, before admission.

    Keep old entities/gaps exactly, including their provenance. Refuse conflicting
    preexisting meaning, lost targets, orphan relations or previously parsed
    events. Final composed projection must independently preserve these maps.
    """
    from copy import deepcopy
    from core.semantic.models import validate_document
    old=original;new=deepcopy(candidate)
    if old['page_ref']!=new['page_ref'] or old['page_ref']!=approved_page['ref']:raise ValueError('page_preimage_mismatch')
    if fingerprint(old['integration_context']['spatial_context'])!=approved_page['layout_revision'] or fingerprint(new['integration_context']['spatial_context'])!=approved_page['layout_revision']:raise ValueError('layout_identity_mismatch')
    old_entities={e['id']:e for e in old['entities']};new_entities={e['id']:e for e in new['entities']}
    if len(new_entities)!=len(new['entities']) or len(old_entities)!=len(old['entities']):raise ValueError('duplicate_entity_identity')
    old_sha={i:sha256(json.dumps(e,ensure_ascii=False,separators=(',',':')).encode()).hexdigest() for i,e in old_entities.items()}
    if old_sha!=approved_page['old_parsed_entities'] or any(e['type']=='event' for e in old_entities.values()):raise ValueError('old_entity_preimage_mismatch')
    for i,e in old_entities.items():
        replacement=new_entities.get(i)
        if replacement is not None:
            if any(fingerprint(replacement[k])!=fingerprint(e[k]) for k in ('type','parent_id','page_ref')):raise ValueError('old_entity_anchor_or_relation_changed')
            if e['type']=='period':
                if any(e['value'].get(k)!=replacement['value'].get(k) for k in ('year','month')):raise ValueError('old_period_changed')
            elif fingerprint(e['anchor'])!=fingerprint(replacement['anchor']) or fingerprint(e['value'])!=fingerprint(replacement['value']):raise ValueError('old_entity_value_or_anchor_changed')
        new_entities[i]=deepcopy(e)
    events=[e for e in new_entities.values() if e['type']=='event']
    if len(events)!=len(approved_page['candidate_operations']):raise ValueError('candidate_event_count_mismatch')
    new['entities']=list(new_entities.values())
    old_gaps={g['gap_id']:g for g in old['gaps']};new_gaps={g['gap_id']:g for g in new['gaps']}
    # Preserve the exact old gap and its integration target; a different reason
    # may remain as a new gap with separate identity, not silently replace it.
    ot=old['integration_context'].get('targets',{});nt=new['integration_context'].setdefault('targets',{})
    for g in old_gaps.values():
        target=g.get('integration_target')
        if target and target in ot:
            if target in nt and fingerprint(nt[target])!=fingerprint(ot[target]):raise ValueError('old_gap_target_changed')
            nt[target]=deepcopy(ot[target])
    new_gaps.update(deepcopy(old_gaps));new['gaps']=list(new_gaps.values())
    validate_document({'document_id':approved_page['ref'].rsplit('#p',1)[0],'pages':[new]})
    if {i:sha256(json.dumps(new_entities[i],ensure_ascii=False,separators=(',',':')).encode()).hexdigest() for i in old_entities}!=old_sha:raise ValueError('old_entity_preservation_failed')
    if any(fingerprint(new_gaps[i])!=fingerprint(v) for i,v in old_gaps.items()):raise ValueError('old_gap_preservation_failed')
    return new



def visual_candidate_approved(visual, candidate):
    """Independent exact physical verdict is necessary; machine agreement alone isn't."""
    return (visual.get('verdict')=='VISUAL_EXACT_MISSING'
            and visual.get('visual_text')==candidate['direction']+candidate['time']
            and visual.get('candidate_date')==candidate['date']
            and visual.get('candidate_time')==candidate['time']
            and visual.get('candidate_direction')==candidate['direction'])
